package sync

import (
	"context"
	"encoding/base64"
	"fmt"
	"testing"

	"github.com/qubic/go-data-publisher/status-service/domain"
	"github.com/qubic/go-data-publisher/status-service/elastic"
	"github.com/qubic/go-data-publisher/status-service/metrics"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type FakeElasticClient struct {
	faultyTickNumber       uint32
	emptyTickNumber        uint32
	faultyDetailTickNumber uint32
}

func (f *FakeElasticClient) GetTickIntervals(_ context.Context, _ uint32) ([]*domain.TickInterval, error) {
	panic("implement me")
}

func (f *FakeElasticClient) GetTickData(_ context.Context, tickNumber uint32) (*elastic.TickData, error) {
	if tickNumber == f.emptyTickNumber {
		return nil, nil
	}

	signature := base64.StdEncoding.EncodeToString([]byte("signature"))
	if tickNumber == f.faultyTickNumber {
		signature = base64.StdEncoding.EncodeToString([]byte("faulty"))
	}

	hashes := []string{
		"hash-1",
		"hash-2",
		"hash-3",
		"hash-4",
		"hash-5",
	}

	timeLock := "aGVsbG8K"
	if tickNumber == f.faultyDetailTickNumber {
		timeLock = "faulty-time-lock"
	}

	return &elastic.TickData{
		ComputorIndex:     123,
		Epoch:             42,
		Timestamp:         123456789,
		TimeLock:          timeLock,
		TickNumber:        tickNumber,
		Signature:         signature,
		ContractFees:      []int64{},
		TransactionHashes: hashes,
	}, nil

}

func (f *FakeElasticClient) GetMinimalTickData(_ context.Context, tickNumber uint32) (*elastic.TickData, error) {
	if tickNumber == f.emptyTickNumber {
		return nil, nil
	}

	signature := base64.StdEncoding.EncodeToString([]byte("signature"))
	if tickNumber == f.faultyTickNumber {
		signature = base64.StdEncoding.EncodeToString([]byte("faulty"))
	}

	return &elastic.TickData{
		Epoch:      42,
		TickNumber: tickNumber,
		Signature:  signature,
	}, nil

}

func (f *FakeElasticClient) GetTransactionHashes(_ context.Context, tickNumber uint32) ([]string, error) {
	if tickNumber == f.emptyTickNumber {
		return []string{}, nil
	}
	hashes := []string{
		"hash-1",
		"hash-2",
		"hash-3",
		"hash-4",
		"hash-5",
	}
	if tickNumber == f.faultyTickNumber {
		hashes = append(hashes, "hash-only-in-elastic")
	}
	return hashes, nil
}

type FakeArchiveClient struct {
	faultyTickNumber uint32
	emptyTickNumber  uint32
}

func (f *FakeArchiveClient) GetTickData(_ context.Context, tickNumber uint32) (*domain.TickData, error) {
	if tickNumber == f.emptyTickNumber {
		return nil, nil
	}
	hashes := []string{
		"hash-1",
		"hash-2",
		"hash-3",
		"hash-4",
		"hash-5",
	}

	signature := base64.StdEncoding.EncodeToString([]byte("signature"))
	if tickNumber == f.faultyTickNumber {
		hashes = append(hashes, "hash-only-in-archiver")
		signature = base64.StdEncoding.EncodeToString([]byte("faulty"))
	}

	timeLock, err := base64.StdEncoding.DecodeString("aGVsbG8K")
	if err != nil {
		return nil, err
	}

	return &domain.TickData{
		ComputorIndex:  123,
		Epoch:          42,
		TickNumber:     tickNumber,
		TransactionIds: hashes,
		Signature:      signature,
		Timestamp:      123456789,
		TimeLock:       timeLock,
		ContractFees:   []int64{},
	}, nil
}

func (f *FakeArchiveClient) GetStatus(_ context.Context) (*domain.Status, error) {
	status := &domain.Status{
		Epoch:       123,
		Tick:        12345,
		InitialTick: 10000,
		TickIntervals: []*domain.TickInterval{
			{
				Epoch: 100,
				From:  1,
				To:    1000,
			},
			{
				Epoch: 123,
				From:  10000,
				To:    123456,
			},
		},
	}
	return status, nil
}

type FakeDataStore struct {
	tick        uint32
	epoch       uint32
	skippedTick uint32
	status      *domain.Status
	initialTick uint32
}

func (f *FakeDataStore) GetCurrentIntervalInitialTick() (uint32, error) {
	return f.initialTick, nil
}

func (f *FakeDataStore) SetCurrentIntervalInitialTick(tickNumber uint32) error {
	f.initialTick = tickNumber
	return nil
}

func (f *FakeDataStore) SetSourceStatus(status *domain.Status) error {
	f.status = status
	return nil
}

func (f *FakeDataStore) AddSkippedErroneousTick(tick uint32) error {
	f.skippedTick = tick
	return nil
}

func (f *FakeDataStore) SetLastProcessedTick(tick uint32) error {
	f.tick = tick
	return nil
}

func (f *FakeDataStore) GetLastProcessedTick() (tick uint32, err error) {
	return f.tick, nil
}

func (f *FakeDataStore) SetProcessingEpoch(epoch uint32) error {
	f.epoch = epoch
	return nil
}

var m = metrics.NewMetrics("test")

func TestProcessor_SyncAll(t *testing.T) {
	archiveClient := &FakeArchiveClient{}
	elasticClient := &FakeElasticClient{}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTransactions:   true,
		SyncTickData:       true,
		VerifyFullTickData: true,
	})

	err := processor.sync()
	require.NoError(t, err)
	assert.Equal(t, 1000, int(dataStore.tick))
	assert.Equal(t, 100, int(dataStore.epoch))
	assert.Equal(t, 1, int(dataStore.initialTick))

	err = processor.sync()
	require.NoError(t, err)
	assert.Equal(t, 12345, int(dataStore.tick))
	assert.Equal(t, 123, int(dataStore.epoch))
	assert.Equal(t, 10000, int(dataStore.initialTick))
}

func TestProcessor_SyncAll_GivenEmptyDoNotCrash(t *testing.T) {
	archiveClient := &FakeArchiveClient{
		emptyTickNumber: 666,
	}
	elasticClient := &FakeElasticClient{
		emptyTickNumber: 666,
	}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTransactions:   true,
		SyncTickData:       true,
		VerifyFullTickData: true,
	})

	err := processor.sync()
	assert.NoError(t, err)
	assert.Equal(t, 1000, int(dataStore.tick))
}

func TestProcessor_SyncTransactions_GivenMissingHashInElastic_ThenError(t *testing.T) {
	archiveClient := &FakeArchiveClient{
		faultyTickNumber: 1000, // has extra hash
	}
	elasticClient := &FakeElasticClient{}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTransactions: true,
	})

	err := processor.sync()
	assert.Error(t, err)
	assert.Equal(t, 999, int(dataStore.tick))
}

func TestProcessor_SyncTransactions_GivenMissingHashInArchiver_ThenError(t *testing.T) {
	archiveClient := &FakeArchiveClient{}
	elasticClient := &FakeElasticClient{
		faultyTickNumber: 666, // has extra hash
	}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTransactions: true,
	})

	err := processor.sync()
	assert.Error(t, err)
	assert.Equal(t, 665, int(dataStore.tick))
}

func TestProcessor_SyncTransactions_GivenEmptyInElastic_ThenError(t *testing.T) {
	archiveClient := &FakeArchiveClient{}
	elasticClient := &FakeElasticClient{
		emptyTickNumber: 666,
	}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTransactions: true,
	})

	err := processor.sync()
	assert.Error(t, err)
	assert.Equal(t, 665, int(dataStore.tick))
}

func TestProcessor_SyncTransactions_GivenEmptyInArchiver_ThenError(t *testing.T) {
	archiveClient := &FakeArchiveClient{
		emptyTickNumber: 666,
	}
	elasticClient := &FakeElasticClient{}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTransactions: true,
	})

	err := processor.sync()
	assert.Error(t, err)
	assert.Equal(t, 665, int(dataStore.tick))
}

func TestProcessor_SyncTickData_GivenEmptyInElastic_ThenError(t *testing.T) {
	archiveClient := &FakeArchiveClient{}
	elasticClient := &FakeElasticClient{
		emptyTickNumber: 666,
	}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTickData: true,
	})

	err := processor.sync()
	assert.Error(t, err)
	assert.Equal(t, 665, int(dataStore.tick))
}

func TestProcessor_SyncTickData_GivenEmptyInArchiver_ThenError(t *testing.T) {
	archiveClient := &FakeArchiveClient{
		emptyTickNumber: 666,
	}
	elasticClient := &FakeElasticClient{}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTickData: true,
	})

	err := processor.sync()
	assert.Error(t, err)
	assert.Equal(t, 665, int(dataStore.tick))
}

func TestProcessor_SyncTickData_GivenOtherDataInElastic_ThenError(t *testing.T) {
	archiveClient := &FakeArchiveClient{}
	elasticClient := &FakeElasticClient{
		faultyTickNumber: 1000, // has extra hash
	}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTickData:       true,
		VerifyFullTickData: true,
	})

	err := processor.sync()
	assert.Error(t, err)
	assert.Equal(t, 999, int(dataStore.tick))
}

func TestProcessor_SyncTickData_GivenNoDetailCheckWithWrongDataInElastic_ThenNoError(t *testing.T) {
	archiveClient := &FakeArchiveClient{}
	elasticClient := &FakeElasticClient{
		faultyDetailTickNumber: 1000, // has extra hash
	}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTickData:       true,
		VerifyFullTickData: false,
	})

	err := processor.sync()
	assert.NoError(t, err)
	assert.Equal(t, 1000, int(dataStore.tick))
}

func TestProcessor_SyncTickData_GivenDetailCheckWithWrongDataInElastic_ThenError(t *testing.T) {
	archiveClient := &FakeArchiveClient{}
	elasticClient := &FakeElasticClient{
		faultyDetailTickNumber: 1000, // has extra hash
	}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTickData:       true,
		VerifyFullTickData: true,
	})

	err := processor.sync()
	assert.Error(t, err)
	assert.Equal(t, 999, int(dataStore.tick))
}

func TestProcessor_SyncTickData_GivenOtherDataInArchiver_ThenError(t *testing.T) {
	archiveClient := &FakeArchiveClient{
		faultyTickNumber: 1000, // has extra hash
	}
	elasticClient := &FakeElasticClient{}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTickData:       true,
		VerifyFullTickData: true,
	})

	err := processor.sync()
	assert.Error(t, err)
	assert.Equal(t, 999, int(dataStore.tick))
}

func TestProcessor_SyncAll_GivenSkipErroneousTicks_ThenStoreAndContinue(t *testing.T) {
	archiveClient := &FakeArchiveClient{
		faultyTickNumber: 10101, // has extra hash
	}
	elasticClient := &FakeElasticClient{
		faultyTickNumber: 666, // has extra hash
	}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTickData:       true,
		SyncTransactions:   true,
		SkipTicks:          true,
		VerifyFullTickData: true,
	})

	err := processor.sync()
	assert.NoError(t, err)
	assert.Equal(t, 1000, int(dataStore.tick))
	assert.Equal(t, 666, int(dataStore.skippedTick))

	err = processor.sync()
	assert.NoError(t, err)
	assert.Equal(t, 12345, int(dataStore.tick))
	assert.Equal(t, 10101, int(dataStore.skippedTick))
}

func TestProcessor_SyncTransactions_GivenSkipErroneousTicks_ThenStoreAndContinue(t *testing.T) {
	archiveClient := &FakeArchiveClient{
		faultyTickNumber: 10101, // has extra hash
	}
	elasticClient := &FakeElasticClient{
		faultyTickNumber: 666, // has extra hash
	}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTickData:       false,
		SyncTransactions:   true,
		SkipTicks:          true,
		VerifyFullTickData: true,
	})

	err := processor.sync()
	assert.NoError(t, err)
	assert.Equal(t, 1000, int(dataStore.tick))
	assert.Equal(t, 666, int(dataStore.skippedTick))

	err = processor.sync()
	assert.NoError(t, err)
	assert.Equal(t, 12345, int(dataStore.tick))
	assert.Equal(t, 10101, int(dataStore.skippedTick))
}

func TestProcessor_SyncTickData_GivenSkipErroneousTicks_ThenStoreAndContinue(t *testing.T) {
	archiveClient := &FakeArchiveClient{
		faultyTickNumber: 10101, // has extra hash
	}
	elasticClient := &FakeElasticClient{
		faultyTickNumber: 666, // has extra hash
	}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTickData:       true,
		SyncTransactions:   false,
		SkipTicks:          true,
		VerifyFullTickData: true,
	})

	err := processor.sync()
	assert.NoError(t, err)
	assert.Equal(t, 1000, int(dataStore.tick))
	assert.Equal(t, 666, int(dataStore.skippedTick))

	err = processor.sync()
	assert.NoError(t, err)
	assert.Equal(t, 12345, int(dataStore.tick))
	assert.Equal(t, 10101, int(dataStore.skippedTick))
}

func TestProcessor_SyncAll_GivenMultipleWorkers(t *testing.T) {
	archiveClient := &FakeArchiveClient{}
	elasticClient := &FakeElasticClient{}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTransactions: true,
		SyncTickData:     true,
		NumMaxWorkers:    10,
	})

	err := processor.sync()
	require.NoError(t, err)
	assert.Equal(t, 1000, int(dataStore.tick))

	err = processor.sync()
	require.NoError(t, err)
	assert.Equal(t, 12345, int(dataStore.tick))
}

func TestProcessor_SyncTickData_GivenErrorWithMultipleWorkersSkipErroneousTicks_ThenStoreAndContinue(t *testing.T) {
	archiveClient := &FakeArchiveClient{
		faultyTickNumber: 10101, // has extra hash
	}
	elasticClient := &FakeElasticClient{
		faultyTickNumber: 666, // has extra hash
	}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTransactions: true,
		SkipTicks:        true,
		NumMaxWorkers:    5,
	})

	err := processor.sync()
	assert.NoError(t, err)
	assert.Equal(t, 1000, int(dataStore.tick))
	assert.Equal(t, 666, int(dataStore.skippedTick))

	err = processor.sync()
	assert.NoError(t, err)
	assert.Equal(t, 12345, int(dataStore.tick))
	assert.Equal(t, 10101, int(dataStore.skippedTick))
}

func TestProcessor_SyncAll_GivenErrorWithMultipleWorkers_ThenLastProcessedTickIsPreviousBatch(t *testing.T) {
	archiveClient := &FakeArchiveClient{}
	elasticClient := &FakeElasticClient{
		faultyTickNumber: 666,
	}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTickData:  true,
		NumMaxWorkers: 10,
	})

	err := processor.sync()
	assert.Error(t, err)
	assert.Equal(t, 660, int(dataStore.tick)) // last batch is from 661-670

	err = processor.sync()
	assert.Error(t, err)
	assert.Equal(t, 660, int(dataStore.tick)) // last batch is from 661-670
}

func TestProcessor_Sync_GivenNewEpoch_ThenSetStatus(t *testing.T) {
	archiveClient := &FakeArchiveClient{}
	elasticClient := &FakeElasticClient{}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, elasticClient, dataStore, m, Config{
		SyncTickData:  true,
		NumMaxWorkers: 1,
	})

	domainStatus, err := archiveClient.GetStatus(nil)
	require.NoError(t, err)

	err = processor.sync()
	require.NoError(t, err)
	assert.Equal(t, 1000, int(dataStore.tick))

	lastEpochStatus := &domain.Status{
		Epoch:         123,
		Tick:          12345,
		InitialTick:   10000,
		TickIntervals: domainStatus.TickIntervals[1:], // only last epoch is stored
	}

	assert.Equal(t, lastEpochStatus, dataStore.status) // status stored
}

type notReadyArchiveClient struct {
	FakeArchiveClient
	notReadyTick uint32
	status       *domain.Status
	statusErr    error
}

func (f *notReadyArchiveClient) GetStatus(ctx context.Context) (*domain.Status, error) {
	if f.status != nil || f.statusErr != nil {
		return f.status, f.statusErr
	}
	return f.FakeArchiveClient.GetStatus(ctx)
}

func (f *notReadyArchiveClient) GetTickData(ctx context.Context, tickNumber uint32) (*domain.TickData, error) {
	if tickNumber == f.notReadyTick {
		return nil, fmt.Errorf("tick [%d]: %w", tickNumber, domain.ErrTickNotReady)
	}
	return f.FakeArchiveClient.GetTickData(ctx, tickNumber)
}

func TestProcessor_Sync_GivenTickNotReady_ThenWaitWithoutError(t *testing.T) {
	archiveClient := &notReadyArchiveClient{notReadyTick: 500}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, &FakeElasticClient{}, dataStore, m, Config{SyncTransactions: true})

	require.NoError(t, processor.sync())
	assert.Equal(t, 499, int(dataStore.tick))

	archiveClient.notReadyTick = 0
	require.NoError(t, processor.sync())
	assert.Equal(t, 1000, int(dataStore.tick))
}

func TestProcessor_Sync_GivenStartAtLatest_ThenSkipHistory(t *testing.T) {
	archiveClient := &notReadyArchiveClient{notReadyTick: 11345} // 1000 ticks before the latest tick
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, &FakeElasticClient{}, dataStore, m, Config{
		SyncTransactions: true,
		StartAtLatest:    true,
	})

	require.NoError(t, processor.sync())
	assert.Zero(t, dataStore.tick)
	assert.Equal(t, 11345, int(processor.startTick))

	archiveClient.notReadyTick = 0
	require.NoError(t, processor.sync())
	assert.Equal(t, 12345, int(dataStore.tick))
	assert.Equal(t, 123, int(dataStore.epoch))
	assert.Equal(t, 10000, int(dataStore.initialTick))
}

func TestProcessor_Sync_GivenStartAtLatestAndLastProcessedTick_ThenContinue(t *testing.T) {
	dataStore := &FakeDataStore{tick: 900}
	processor := NewTickProcessor(&FakeArchiveClient{}, &FakeElasticClient{}, dataStore, m, Config{
		SyncTransactions: true,
		StartAtLatest:    true,
	})
	require.NoError(t, processor.sync())
	assert.Equal(t, 1000, int(dataStore.tick))
}

func TestProcessor_Sync_GivenStartAtLatestInNewEpoch_ThenStartAtInitialTick(t *testing.T) {
	archiveClient := &notReadyArchiveClient{status: &domain.Status{
		Epoch: 101, Tick: 2010, InitialTick: 2000,
		TickIntervals: []*domain.TickInterval{{Epoch: 100, From: 1000, To: 1500}, {Epoch: 101, From: 2000, To: 2010}},
	}}
	dataStore := &FakeDataStore{}
	processor := NewTickProcessor(archiveClient, &FakeElasticClient{}, dataStore, m, Config{SyncTransactions: true, StartAtLatest: true})
	require.NoError(t, processor.sync())
	assert.Equal(t, 2000, int(processor.startTick))
	assert.Equal(t, 2010, int(dataStore.tick))
}

func TestProcessor_Sync_GivenSourceBehind_ThenDoNotMoveStatusBackwards(t *testing.T) {
	stored := &domain.Status{Epoch: 101, Tick: 2010}
	dataStore := &FakeDataStore{tick: 2010, status: stored}
	archiveClient := &notReadyArchiveClient{status: &domain.Status{
		Epoch: 100, Tick: 1400, InitialTick: 1000, TickIntervals: []*domain.TickInterval{{Epoch: 100, From: 1000, To: 1400}},
	}}
	processor := NewTickProcessor(archiveClient, &FakeElasticClient{}, dataStore, m, Config{SyncTransactions: true})
	require.NoError(t, processor.sync())
	assert.Same(t, stored, dataStore.status)
	assert.Equal(t, 2010, int(dataStore.tick))
}

func TestProcessor_Sync_GivenSourceNotReady_ThenWaitWithoutError(t *testing.T) {
	archiveClient := &notReadyArchiveClient{statusErr: fmt.Errorf("new epoch: %w", domain.ErrTickNotReady)}
	dataStore := &FakeDataStore{tick: 1}
	processor := NewTickProcessor(archiveClient, &FakeElasticClient{}, dataStore, m, Config{SyncTransactions: true})
	require.NoError(t, processor.sync())
	assert.Nil(t, dataStore.status)
}

func TestProcessor_Sync_ThenStoreCurrentAndPreviousEpoch(t *testing.T) {
	intervals := []*domain.TickInterval{{Epoch: 99, From: 1, To: 10}, {Epoch: 100, From: 20, To: 30}, {Epoch: 101, From: 40, To: 50}}
	archiveClient := &notReadyArchiveClient{status: &domain.Status{Epoch: 101, Tick: 50, InitialTick: 40, TickIntervals: intervals}}
	dataStore := &FakeDataStore{tick: 45}
	processor := NewTickProcessor(archiveClient, &FakeElasticClient{}, dataStore, m, Config{SyncTransactions: true})
	require.NoError(t, processor.sync())
	assert.Equal(t, intervals[1:], dataStore.status.TickIntervals)
}
