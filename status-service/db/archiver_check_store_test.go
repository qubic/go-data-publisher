package db

import (
	"testing"

	"github.com/qubic/go-data-publisher/status-service/domain"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestArchiverCheckStore(t *testing.T) {
	store, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer store.Close()
	require.NoError(t, store.SetLastProcessedTick(1000))
	require.NoError(t, store.SetProcessingEpoch(100))

	check, err := NewArchiverCheckStore(store)
	require.NoError(t, err)
	tick, err := check.GetLastProcessedTick()
	require.NoError(t, err)
	assert.Equal(t, 1000, int(tick)) // continues where the status is

	// does not touch the served status
	require.NoError(t, check.SetLastProcessedTick(1001))
	require.NoError(t, check.SetProcessingEpoch(101))
	require.NoError(t, check.SetCurrentIntervalInitialTick(1001))
	require.NoError(t, check.SetSourceStatus(&domain.Status{Epoch: 101}))
	require.NoError(t, check.AddSkippedErroneousTick(1001))
	skipped, err := store.GetSkippedTicks()
	require.NoError(t, err)
	assert.Empty(t, skipped)
	tick, err = store.GetLastProcessedTick()
	require.NoError(t, err)
	assert.Equal(t, 1000, int(tick))
	epoch, err := store.GetProcessingEpoch()
	require.NoError(t, err)
	assert.Equal(t, 100, int(epoch))
	_, err = store.GetSourceStatus()
	require.Error(t, err)

	// keeps its own progress
	require.NoError(t, store.SetLastProcessedTick(2000))
	check, err = NewArchiverCheckStore(store)
	require.NoError(t, err)
	tick, err = check.GetLastProcessedTick()
	require.NoError(t, err)
	assert.Equal(t, 1001, int(tick))
}

func TestArchiverCheckStore_givenEmptyStore_thenStartAtZero(t *testing.T) {
	store, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer store.Close()

	check, err := NewArchiverCheckStore(store)
	require.NoError(t, err)
	tick, err := check.GetLastProcessedTick()
	require.NoError(t, err)
	assert.Zero(t, tick)
}
