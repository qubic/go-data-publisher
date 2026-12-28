package db

import (
	"errors"
	"fmt"

	"github.com/qubic/go-data-publisher/status-service/domain"
)

const archiverCheckLastProcessedTickKey = "aclpt"

// ArchiverCheckStore keeps the progress of the archiver check separate from the status that is served to clients.
type ArchiverCheckStore struct {
	store *PebbleStore
}

// NewArchiverCheckStore continues at the last processed tick, if the check runs for the first time.
func NewArchiverCheckStore(store *PebbleStore) (*ArchiverCheckStore, error) {
	_, err := store.getUint32(archiverCheckLastProcessedTickKey)
	if errors.Is(err, ErrNotFound) {
		tick, err := store.GetLastProcessedTick()
		if err != nil && !errors.Is(err, ErrNotFound) {
			return nil, fmt.Errorf("getting last processed tick: %w", err)
		}
		err = store.setUint32(archiverCheckLastProcessedTickKey, tick)
		if err != nil {
			return nil, fmt.Errorf("initializing archiver check: %w", err)
		}
	} else if err != nil {
		return nil, fmt.Errorf("getting last checked tick: %w", err)
	}
	return &ArchiverCheckStore{store: store}, nil
}

func (s *ArchiverCheckStore) GetLastProcessedTick() (uint32, error) {
	return s.store.getUint32(archiverCheckLastProcessedTickKey)
}

func (s *ArchiverCheckStore) SetLastProcessedTick(tick uint32) error {
	return s.store.setUint32(archiverCheckLastProcessedTickKey, tick)
}

func (s *ArchiverCheckStore) AddSkippedErroneousTick(tick uint32) error {
	return s.store.AddSkippedErroneousTick(tick)
}

// The following values are part of the served status and must not be changed by the check.

func (s *ArchiverCheckStore) SetProcessingEpoch(uint32) error            { return nil }
func (s *ArchiverCheckStore) SetCurrentIntervalInitialTick(uint32) error { return nil }
func (s *ArchiverCheckStore) SetSourceStatus(*domain.Status) error       { return nil }
