package archive

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/qubic/go-data-publisher/status-service/domain"
	"github.com/qubic/go-data-publisher/status-service/elastic"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeTickClient struct {
	highest domain.HighestTick
	err     error
}

func (f *fakeTickClient) GetHighestTick(context.Context) (domain.HighestTick, error) {
	return f.highest, f.err
}

type fakeSearchClient struct {
	firstTicks map[uint32]uint32
	intervals  []*domain.TickInterval
	tickData   map[uint32]*elastic.TickData
	err        error
}

func (f *fakeSearchClient) GetTickIntervals(_ context.Context, beforeEpoch uint32) ([]*domain.TickInterval, error) {
	var result []*domain.TickInterval
	for _, interval := range f.intervals {
		if interval.Epoch < beforeEpoch {
			result = append(result, interval)
		}
	}
	return result, f.err
}

func (f *fakeSearchClient) GetFirstTickOfEpoch(_ context.Context, epoch uint32) (uint32, error) {
	tick, ok := f.firstTicks[epoch]
	if !ok {
		return 0, elastic.ErrNoComputors
	}
	return tick, nil
}

func (f *fakeSearchClient) GetTickData(_ context.Context, tickNumber uint32) (*elastic.TickData, error) {
	return f.tickData[tickNumber], f.err
}

type clock struct{ time time.Time }

func (c *clock) advance(d time.Duration) { c.time = c.time.Add(d) }

func setup() (*Source, *fakeTickClient, *fakeSearchClient, *clock) {
	tickClient := &fakeTickClient{highest: domain.HighestTick{Epoch: 101, TickNumber: 2010}}
	searchClient := &fakeSearchClient{
		firstTicks: map[uint32]uint32{101: 2000},
		intervals: []*domain.TickInterval{
			{Epoch: 99, From: 1, To: 500},
			{Epoch: 100, From: 1000, To: 1200},
			{Epoch: 100, From: 1300, To: 1500},
		},
		tickData: map[uint32]*elastic.TickData{},
	}
	c := &clock{time: time.Unix(1000, 0)}
	source := NewSource(tickClient, searchClient, Config{EmptyTickDistance: 5, EmptyTickDelay: 2 * time.Second})
	source.now = func() time.Time { return c.time }
	return source, tickClient, searchClient, c
}

func TestSource_GetStatus(t *testing.T) {
	source, tickClient, _, _ := setup()

	status, err := source.GetStatus(context.Background())
	require.NoError(t, err)
	assert.Equal(t, &domain.Status{
		Epoch: 101, Tick: 2010, InitialTick: 2000,
		TickIntervals: []*domain.TickInterval{
			{Epoch: 100, From: 1000, To: 1200},
			{Epoch: 100, From: 1300, To: 1500},
			{Epoch: 101, From: 2000, To: 2010},
		},
	}, status)

	tickClient.highest.TickNumber = 2011
	status, err = source.GetStatus(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 2011, int(status.Tick))
	assert.Equal(t, 2011, int(status.TickIntervals[2].To))
}

func TestSource_GetStatus_givenErrors_thenError(t *testing.T) {
	source, tickClient, searchClient, _ := setup()

	tickClient.err = errors.New("redis down")
	_, err := source.GetStatus(context.Background())
	require.ErrorContains(t, err, "redis down")
	tickClient.err = nil

	searchClient.firstTicks[101] = 2011 // higher than highest tick
	_, err = source.GetStatus(context.Background())
	require.ErrorContains(t, err, "invalid first tick")

	delete(searchClient.firstTicks, 101)
	_, err = source.GetStatus(context.Background())
	require.ErrorIs(t, err, elastic.ErrNoComputors)

	searchClient.firstTicks[101] = 2000
	_, err = source.GetStatus(context.Background())
	require.NoError(t, err)
}

func TestSource_GetStatus_givenNewEpoch_thenWaitForPreviousIntervals(t *testing.T) {
	source, tickClient, searchClient, c := setup()
	_, err := source.GetStatus(context.Background())
	require.NoError(t, err)

	tickClient.highest = domain.HighestTick{Epoch: 102, TickNumber: 3003}
	searchClient.firstTicks[102] = 3000
	_, err = source.GetStatus(context.Background())
	require.ErrorContains(t, err, "not available yet")

	c.advance(15 * time.Second)
	searchClient.intervals = append(searchClient.intervals, &domain.TickInterval{Epoch: 101, From: 2000, To: 2050})
	status, err := source.GetStatus(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []*domain.TickInterval{
		{Epoch: 101, From: 2000, To: 2050},
		{Epoch: 102, From: 3000, To: 3003},
	}, status.TickIntervals)
}

func TestSource_GetStatus_givenMissingPreviousIntervals_thenContinueAfterTimeout(t *testing.T) {
	source, _, searchClient, c := setup()
	searchClient.intervals = searchClient.intervals[:1]

	_, err := source.GetStatus(context.Background())
	require.Error(t, err)

	c.advance(previousEpochTimeout)
	status, err := source.GetStatus(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []*domain.TickInterval{{Epoch: 101, From: 2000, To: 2010}}, status.TickIntervals)
}

func TestSource_GetTickData_givenData_thenReturnImmediately(t *testing.T) {
	source, _, searchClient, _ := setup()
	searchClient.tickData[2010] = &elastic.TickData{
		Epoch: 101, TickNumber: 2010, TransactionHashes: []string{"a", "b"}, Signature: "sig",
	}
	tickData, err := source.GetTickData(context.Background(), 2010)
	require.NoError(t, err)
	assert.Equal(t, &domain.TickData{
		Epoch: 101, TickNumber: 2010, TransactionIds: []string{"a", "b"}, Signature: "sig",
	}, tickData)
}

func TestSource_GetTickData_givenNoData_thenEmptyOnlyIfSettled(t *testing.T) {
	source, tickClient, _, c := setup()
	ctx := context.Background()
	getStatus := func() {
		_, err := source.GetStatus(ctx)
		require.NoError(t, err)
	}

	getStatus() // highest is 2010, but not old enough
	_, err := source.GetTickData(ctx, 2005)
	require.ErrorIs(t, err, domain.ErrTickNotReady)

	c.advance(time.Second)
	tickClient.highest.TickNumber = 2011
	getStatus()
	c.advance(time.Second) // 2010 is two seconds old, 2011 only one
	getStatus()

	tickData, err := source.GetTickData(ctx, 2005)
	require.NoError(t, err)
	assert.Nil(t, tickData)
	_, err = source.GetTickData(ctx, 2006) // could still arrive out of order
	require.ErrorIs(t, err, domain.ErrTickNotReady)

	c.advance(time.Second)
	getStatus()
	tickData, err = source.GetTickData(ctx, 2006)
	require.NoError(t, err)
	assert.Nil(t, tickData)
}

func TestSource_GetTickData_givenElasticError_thenNotEmpty(t *testing.T) {
	source, _, searchClient, c := setup()
	_, err := source.GetStatus(context.Background())
	require.NoError(t, err)
	c.advance(time.Minute)
	_, err = source.GetStatus(context.Background())
	require.NoError(t, err)

	searchClient.err = errors.New("elastic down")
	_, err = source.GetTickData(context.Background(), 2001)
	require.ErrorContains(t, err, "elastic down")
	require.NotErrorIs(t, err, domain.ErrTickNotReady)
}
