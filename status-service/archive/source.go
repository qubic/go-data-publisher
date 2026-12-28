// Package archive provides the status of the archived data without needing an archiver.
package archive

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/qubic/go-data-publisher/status-service/domain"
	"github.com/qubic/go-data-publisher/status-service/elastic"
)

// maximum time to wait for the final tick intervals of the previous epoch, before starting with the new epoch
const previousEpochTimeout = 5 * time.Minute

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
	// that many ticks in random order.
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
	epoch            uint32
	epochFirstTick   uint32
	previous         []*domain.TickInterval // intervals of the previous epoch
	waitingForEpoch  uint32
	waitingStartedAt time.Time

	mutex    sync.Mutex // ticks are processed in parallel
	settled  uint32     // everything up to this tick is searchable
	observed []observedTick
}

func NewSource(tickClient HighestTickClient, searchClient SearchClient, config Config) *Source {
	return &Source{
		tickClient:   tickClient,
		searchClient: searchClient,
		config:       config,
		now:          time.Now,
	}
}

// GetStatus returns the tick intervals of the current and the previous epoch.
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
	}

	intervals := make([]*domain.TickInterval, 0, len(s.previous)+1)
	intervals = append(intervals, s.previous...)
	intervals = append(intervals, &domain.TickInterval{
		Epoch: s.epoch,
		From:  s.epochFirstTick,
		To:    highest.TickNumber,
	})
	return &domain.Status{
		Epoch:         s.epoch,
		Tick:          highest.TickNumber,
		InitialTick:   s.epochFirstTick,
		TickIntervals: intervals,
	}, nil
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
	// The first ticks of an epoch are typically empty. That's why we cannot use the first tick data here. But the first
	// computor list of an epoch is always stored with the initial tick.
	firstTick, err := s.searchClient.GetFirstTickOfEpoch(ctx, highest.Epoch)
	if err != nil {
		return fmt.Errorf("getting first tick: %w", err)
	}
	if firstTick == 0 || firstTick > highest.TickNumber {
		return fmt.Errorf("invalid first tick [%d] for highest tick [%d]", firstTick, highest.TickNumber)
	}

	previous, err := s.loadPreviousEpoch(ctx, highest.Epoch)
	if err != nil {
		return fmt.Errorf("getting intervals of previous epoch: %w", err)
	}

	log.Printf("Switched to epoch [%d] with first tick [%d].", highest.Epoch, firstTick)
	s.epoch = highest.Epoch
	s.epochFirstTick = firstTick
	s.previous = previous
	return nil
}

// loadPreviousEpoch waits until the previous epoch is complete, so that its last ticks get processed, too, and so that
// clients can always query it.
func (s *Source) loadPreviousEpoch(ctx context.Context, epoch uint32) ([]*domain.TickInterval, error) {
	if s.waitingForEpoch != epoch {
		s.waitingForEpoch = epoch
		s.waitingStartedAt = s.now()
	}

	intervals, err := s.searchClient.GetTickIntervals(ctx, epoch)
	if err != nil {
		return nil, fmt.Errorf("getting tick intervals from elastic: %w", err)
	}
	var previous []*domain.TickInterval
	for _, interval := range intervals {
		if interval.Epoch == epoch-1 {
			previous = append(previous, interval)
		}
	}
	if len(previous) == 0 {
		if s.now().Sub(s.waitingStartedAt) < previousEpochTimeout {
			return nil, errors.New("not available yet")
		}
		log.Printf("[WARN] no tick intervals for epoch [%d]. Continuing without.", epoch-1)
	}
	return previous, nil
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
