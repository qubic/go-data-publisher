// Package archive provides the status of the archived data without needing an archiver.
package archive

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"sync"
	"time"

	"github.com/qubic/go-data-publisher/status-service/domain"
	"github.com/qubic/go-data-publisher/status-service/elastic"
)

// Maximum time to wait for missing data of a new epoch until it is treated as a problem. The publishers need some seconds.
const epochChangeTimeout = 5 * time.Minute

// Intervals of previous epochs can still change shortly after an epoch change.
const intervalsRefreshInterval = time.Minute

type HighestTickClient interface {
	GetHighestTick(ctx context.Context) (domain.HighestTick, error)
}

type SearchClient interface {
	GetTickIntervals(ctx context.Context, beforeEpoch uint32) ([]*domain.TickInterval, error)
	GetFirstTickOfEpoch(ctx context.Context, epoch uint32) (uint32, error)
	GetTickData(ctx context.Context, tickNumber uint32) (*elastic.TickData, error)
}

type Config struct {
	// EmptyTickDistance is the number of ticks the archive needs to be ahead before a tick without tick data counts as
	// empty. Must not be smaller than the number of workers of any tick data publisher, because publishers send up to
	// that many ticks in random order. This relies on publishers not leaving out ticks.
	EmptyTickDistance uint32
	// EmptyTickDelay is the time to wait before relying on missing data. Needs to be larger than the elastic refresh interval.
	EmptyTickDelay time.Duration
}

type observedTick struct {
	tick uint32
	at   time.Time
}

// Source derives the archive status from the highest ingested tick (redis) and the archived data (elastic). It can be
// used in place of an archiver client.
type Source struct {
	tickClient   HighestTickClient
	searchClient SearchClient
	config       Config
	now          func() time.Time

	// only used by GetStatus
	known             *domain.Status // last known status. nil on first start
	epoch             uint32
	epochFirstTick    uint32
	previous          []*domain.TickInterval // intervals of all previous epochs
	previousUpdatedAt time.Time
	waitingForEpoch   uint32
	waitingStartedAt  time.Time

	mutex    sync.Mutex // ticks are processed in parallel
	settled  uint32     // everything up to this tick is searchable
	observed []observedTick
}

// NewSource takes the last stored status, if there is one, to be able to continue with an epoch change after a restart.
func NewSource(tickClient HighestTickClient, searchClient SearchClient, lastStatus *domain.Status, config Config) *Source {
	return &Source{
		known:        lastStatus,
		tickClient:   tickClient,
		searchClient: searchClient,
		config:       config,
		now:          time.Now,
	}
}

// GetStatus returns the tick intervals of the current and all previous epochs. It returns domain.ErrTickNotReady, if the
// data of a new epoch is not complete yet.
func (s *Source) GetStatus(ctx context.Context) (*domain.Status, error) {
	highest, err := s.tickClient.GetHighestTick(ctx)
	if err != nil {
		return nil, fmt.Errorf("getting highest tick: %w", err)
	}
	s.observe(highest.TickNumber)

	if highest.Epoch != s.epoch {
		err = s.loadEpoch(ctx, highest)
		if err != nil {
			return nil, fmt.Errorf("loading epoch [%d]: %w", highest.Epoch, err)
		}
	} else if s.now().Sub(s.previousUpdatedAt) >= intervalsRefreshInterval {
		s.refreshPreviousEpochs(ctx)
	}

	intervals := make([]*domain.TickInterval, 0, len(s.previous)+1)
	intervals = append(intervals, s.previous...)
	intervals = append(intervals, &domain.TickInterval{
		Epoch: s.epoch,
		From:  s.epochFirstTick,
		To:    highest.TickNumber,
	})
	status := &domain.Status{
		Epoch:         s.epoch,
		Tick:          highest.TickNumber,
		InitialTick:   s.epochFirstTick,
		TickIntervals: intervals,
	}
	if s.known == nil || status.Tick >= s.known.Tick { // ignore outdated redis data
		s.known = status
	}
	return status, nil
}

// GetTickData returns nil, if the tick is empty and domain.ErrTickNotReady, if it is not clear yet that the tick is empty.
func (s *Source) GetTickData(ctx context.Context, tickNumber uint32) (*domain.TickData, error) {
	// needs to be evaluated before querying. Otherwise, the data could arrive in between.
	canBeEmpty := s.isSettled(tickNumber)

	tickData, err := s.searchClient.GetTickData(ctx, tickNumber)
	if err != nil {
		return nil, fmt.Errorf("getting tick data from elastic: %w", err)
	}
	if tickData == nil {
		if !canBeEmpty {
			return nil, fmt.Errorf("no tick data for tick [%d]: %w", tickNumber, domain.ErrTickNotReady)
		}
		return nil, nil
	}
	return &domain.TickData{
		ComputorIndex:  tickData.ComputorIndex,
		Epoch:          tickData.Epoch,
		TickNumber:     tickData.TickNumber,
		Timestamp:      tickData.Timestamp,
		TransactionIds: tickData.TransactionHashes,
		ContractFees:   tickData.ContractFees,
		Signature:      tickData.Signature,
	}, nil
}

func (s *Source) loadEpoch(ctx context.Context, highest domain.HighestTick) error {
	if s.waitingForEpoch != highest.Epoch {
		s.waitingForEpoch = highest.Epoch
		s.waitingStartedAt = s.now()
	}
	canWait := s.now().Sub(s.waitingStartedAt) < epochChangeTimeout

	// The first ticks of an epoch are typically empty. That's why we cannot use the first tick data here. But the first
	// computor list of an epoch is always stored with the initial tick.
	firstTick, err := s.searchClient.GetFirstTickOfEpoch(ctx, highest.Epoch)
	if errors.Is(err, elastic.ErrNoComputors) && canWait {
		return fmt.Errorf("waiting for first tick: %w", domain.ErrTickNotReady)
	}
	if err != nil {
		return fmt.Errorf("getting first tick: %w", err)
	}
	if firstTick == 0 || firstTick > highest.TickNumber {
		return fmt.Errorf("invalid first tick [%d] for highest tick [%d]", firstTick, highest.TickNumber)
	}

	intervals, err := s.searchClient.GetTickIntervals(ctx, highest.Epoch)
	if err != nil {
		return fmt.Errorf("getting tick intervals from elastic: %w", err)
	}
	if s.isPreviousEpochIncomplete(highest.Epoch, intervals) {
		if canWait {
			return fmt.Errorf("waiting for final intervals of previous epoch: %w", domain.ErrTickNotReady)
		}
		log.Printf("[WARN] final tick intervals of epoch [%d] are missing. Continuing without.", highest.Epoch-1)
	}

	log.Printf("Switched to epoch [%d] with first tick [%d].", highest.Epoch, firstTick)
	s.epoch = highest.Epoch
	s.epochFirstTick = firstTick
	s.setPrevious(intervals)
	return nil
}

// isPreviousEpochIncomplete checks, if the stored intervals contain everything we know about the previous epoch. We only
// need to wait, if the previous epoch was not finished yet. Otherwise, its last ticks would not get processed.
func (s *Source) isPreviousEpochIncomplete(epoch uint32, intervals []*domain.TickInterval) bool {
	if s.known == nil || s.known.Epoch >= epoch {
		return false
	}
	var lastTick uint32
	for _, interval := range intervals {
		if interval.Epoch == epoch-1 {
			lastTick = max(lastTick, interval.To)
		}
	}
	if s.known.Epoch == epoch-1 {
		return lastTick < s.known.Tick
	}
	return lastTick == 0
}

func (s *Source) refreshPreviousEpochs(ctx context.Context) {
	intervals, err := s.searchClient.GetTickIntervals(ctx, s.epoch)
	if err != nil { // not critical. we keep the old ones
		log.Printf("[WARN] refreshing tick intervals: %v", err)
		return
	}
	s.setPrevious(intervals)
}

// setPrevious falls back to the last known intervals, if the previous epoch is not stored in elastic. Without them its
// ticks would look like they were skipped by the network.
func (s *Source) setPrevious(intervals []*domain.TickInterval) {
	s.previousUpdatedAt = s.now()
	previousEpoch := s.epoch - 1
	isPrevious := func(i *domain.TickInterval) bool { return i.Epoch == previousEpoch }
	if s.known != nil && !slices.ContainsFunc(intervals, isPrevious) {
		for _, interval := range s.known.TickIntervals {
			if isPrevious(interval) {
				intervals = append(intervals, interval)
			}
		}
	}
	s.previous = intervals
}

func (s *Source) observe(tick uint32) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	now := s.now()
	if len(s.observed) == 0 || tick > s.observed[len(s.observed)-1].tick {
		s.observed = append(s.observed, observedTick{tick: tick, at: now})
	}
	// keep the last entry to be able to detect changes
	for len(s.observed) > 0 && now.Sub(s.observed[0].at) >= s.config.EmptyTickDelay {
		s.settled = max(s.settled, s.observed[0].tick)
		if len(s.observed) == 1 {
			break
		}
		s.observed = s.observed[1:]
	}
}

func (s *Source) isSettled(tick uint32) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return uint64(tick)+uint64(s.config.EmptyTickDistance) <= uint64(s.settled)
}
