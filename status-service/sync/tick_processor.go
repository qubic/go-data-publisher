package sync

import (
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log"
	"slices"
	"time"

	"github.com/qubic/go-data-publisher/status-service/domain"
	"github.com/qubic/go-data-publisher/status-service/elastic"
	"github.com/qubic/go-data-publisher/status-service/util"
	"golang.org/x/sync/errgroup"
)

type ArchiveClient interface {
	GetStatus(ctx context.Context) (*domain.Status, error)
	GetTickData(ctx context.Context, tickNumber uint32) (*domain.TickData, error)
}

type SearchClient interface {
	GetTickIntervals(ctx context.Context, beforeEpoch uint32) ([]*domain.TickInterval, error)
	GetTransactionHashes(ctx context.Context, tickNumber uint32) ([]string, error)
	GetTickData(_ context.Context, tickNumber uint32) (*elastic.TickData, error)
	GetMinimalTickData(_ context.Context, tickNumber uint32) (*elastic.TickData, error)
}

type DataStore interface {
	GetLastProcessedTick() (tick uint32, err error)
	SetLastProcessedTick(tick uint32) error
	SetProcessingEpoch(epoch uint32) error
	SetCurrentIntervalInitialTick(tickNumber uint32) error
	SetSourceStatus(status *domain.Status) error
	AddSkippedErroneousTick(tick uint32) error
}

// Without last processed tick we start some ticks before the latest one, because the data of the latest ticks (especially
// transactions) might not be complete yet.
const startDistance = 1000

type Metrics interface {
	SetSourceTick(epoch uint32, tick uint32)
	SetProcessedTransactionsTick(epoch uint32, tick uint32)
	SetError(count uint)
}

type TickProcessor struct {
	name               string
	archiveClient      ArchiveClient
	searchClient       SearchClient
	dataStore          DataStore
	processingMetrics  Metrics
	startAtLatest      bool
	startTick          uint32 // only set, if there is no last processed tick
	syncTransactions   bool
	syncTickData       bool
	skipErroneousTicks bool
	verifyFullTickData bool
	maxWorkers         int
	elasticQueryDelay  time.Duration // time to delay checking elastic
	errorsCount        uint
}

type Config struct {
	Name               string // used for logging
	StartAtLatest      bool   // start close to the latest tick, if there is no last processed tick
	SyncTransactions   bool
	SyncTickData       bool
	SkipTicks          bool
	VerifyFullTickData bool
	NumMaxWorkers      int
	ElasticQueryDelay  time.Duration
}

func NewTickProcessor(archiveClient ArchiveClient, elasticClient SearchClient, dataStore DataStore, m Metrics, config Config) *TickProcessor {
	processor := TickProcessor{
		name:               cmp.Or(config.Name, "status"),
		startAtLatest:      config.StartAtLatest,
		archiveClient:      archiveClient,
		searchClient:       elasticClient,
		dataStore:          dataStore,
		processingMetrics:  m,
		syncTransactions:   config.SyncTransactions,
		syncTickData:       config.SyncTickData,
		skipErroneousTicks: config.SkipTicks,
		verifyFullTickData: config.VerifyFullTickData,
		maxWorkers:         max(1, config.NumMaxWorkers), // one worker minimum
		elasticQueryDelay:  config.ElasticQueryDelay,
	}
	return &processor
}

func (p *TickProcessor) Synchronize() {
	ticker := time.Tick(1 * time.Second)
	for range ticker {
		err := p.sync()
		if err == nil {
			p.resetErrorCount()
		} else {
			p.incrementErrorCount()
			log.Printf("[%s] Check failed: %v", p.name, err)
		}
	}
}

func (p *TickProcessor) sync() error {
	ctx := context.Background()
	status, err := p.archiveClient.GetStatus(ctx)
	if errors.Is(err, domain.ErrTickNotReady) { // expected. try again later
		log.Printf("[%s] Waiting: %v", p.name, err)
		return nil
	}
	if err != nil {
		return fmt.Errorf("getting source status: %w", err)
	}
	p.processingMetrics.SetSourceTick(status.Epoch, status.Tick)

	tick, err := p.dataStore.GetLastProcessedTick()
	if err != nil {
		return fmt.Errorf("get last processed tick: %w", err)
	}
	if status.Tick < tick {
		// Can happen after switching the source or if the source lost data. The served status must not go backwards.
		log.Printf("[%s] Waiting: source tick [%d] is behind last processed tick [%d].", p.name, status.Tick, tick)
		return nil
	}

	err = p.dataStore.SetSourceStatus(removeOldEpochs(status)) // store for rpc clients
	if err != nil {
		return fmt.Errorf("storing status: %w", err)
	}

	// wait a bit to allow latest tick to sync
	time.Sleep(p.elasticQueryDelay)

	if tick == 0 && p.startAtLatest && status.Tick > 0 {
		if p.startTick == 0 { // keep until it is processed. Otherwise, we could chase the latest tick forever.
			p.startTick = max(status.InitialTick, status.Tick-min(status.Tick, startDistance), 1)
			log.Printf("[%s] No last processed tick. Starting at tick [%d].", p.name, p.startTick)
		}
		tick = p.startTick - 1
	}

	initial, start, end, epoch, err := calculateNextTickRange(tick, status.TickIntervals)
	if err != nil {
		return fmt.Errorf("calculating tick range: %w", err)
	}
	end = min(status.Tick, end) // don't exceed lastest tick

	if start <= end && start > 0 && end > 0 && epoch > 0 {
		if start == end {
			log.Printf("[%s] Processing tick [%d].", p.name, start)
		} else {
			log.Printf("[%s] Processing ticks from [%d] to [%d] for epoch [%d].", p.name, start, end, epoch)
		}

		// if start == end then process one tick
		err = p.processTickRange(ctx, epoch, start, end, initial)
		if errors.Is(err, domain.ErrTickNotReady) { // expected. try again later
			log.Printf("[%s] Waiting: %v", p.name, err)
			return nil
		}
		if err != nil {
			return fmt.Errorf("processing tick range: %w", err)
		}
	}

	return nil
}

// removeOldEpochs keeps the previous epoch because it could be missing in elastic for some time after an epoch change.
func removeOldEpochs(status *domain.Status) *domain.Status {
	var latestEpochs = make([]*domain.TickInterval, 0)
	for _, interval := range status.TickIntervals {
		if interval.Epoch+1 >= status.Epoch {
			latestEpochs = append(latestEpochs, interval)
		}
	}
	return &domain.Status{
		Epoch:         status.Epoch,
		Tick:          status.Tick,
		InitialTick:   status.InitialTick,
		TickIntervals: latestEpochs,
	}
}

func (p *TickProcessor) processTickRange(ctx context.Context, epoch, from, to, initial uint32) error {

	// work more in parallel, if tick range is larger
	numWorkers := min((int(to-from)/10)+1, p.maxWorkers)
	nextTicks := make([]uint32, 0, numWorkers)

	for tick := from; tick <= to; tick++ {
		nextTicks = append(nextTicks, tick)

		// if we have an error then process only one tick
		if p.errorsCount > 0 || len(nextTicks) == numWorkers || tick == to {

			err := p.processTicks(ctx, nextTicks)
			if err != nil {
				return fmt.Errorf("processing ticks %v: %w", nextTicks, err)
			}
			nextTicks = nil // reset

			// update stats
			err = p.dataStore.SetLastProcessedTick(tick)
			if err != nil {
				return fmt.Errorf("storing last processed tick [%d]: %w", tick, err)
			}
			err = p.dataStore.SetProcessingEpoch(epoch)
			if err != nil {
				return fmt.Errorf("setting last processed epoch [%d]: %v", epoch, err)
			}
			err = p.dataStore.SetCurrentIntervalInitialTick(initial)
			if err != nil {
				return fmt.Errorf("storing initial tick [%d]: %w", initial, err)
			}
			p.processingMetrics.SetProcessedTransactionsTick(epoch, tick)
		}
	}

	return nil
}

func (p *TickProcessor) processTicks(ctx context.Context, ticks []uint32) error {
	var errorGroup errgroup.Group
	for _, tick := range ticks {
		errorGroup.Go(func() error {
			// log.Printf("Processing tick [%d]", tick)
			return p.processTick(ctx, tick)
		})
	}
	return errorGroup.Wait()
}

// processTick errors in case of mismatch only, if skipping ticks is disabled
func (p *TickProcessor) processTick(ctx context.Context, tick uint32) error {
	// query archiver for transactions
	tickData, err := p.archiveClient.GetTickData(ctx, tick)
	if err != nil {
		return fmt.Errorf("getting source tick data: %w", err)
	}

	// we have some invalid empty ticks in epoch 154. We can safely ignore them.
	if tickData != nil && tickData.Epoch == 65535 && tick > 22175000 && tick < 22187500 {
		log.Printf("Correcting invalid empty tick data for tick [%d] to allow further processing.", tick)
		tickData = nil
	}

	if p.syncTickData {
		match, err := p.verifyTickData(ctx, tick, tickData)
		if err != nil {
			return fmt.Errorf("verifying tick data: %w", err)
		}
		if !match {
			return p.handleTickMismatch(tick)
		}
	}

	if p.syncTransactions {
		match, err := p.verifyTickTransactions(ctx, tick, tickData)
		if err != nil {
			return fmt.Errorf("verifying transactions: %w", err)
		}
		if !match {
			return p.handleTickMismatch(tick)
		}
	}
	return nil
}

func (p *TickProcessor) handleTickMismatch(tick uint32) error {
	if p.skipErroneousTicks {
		log.Printf("[WARN] [%s] skipping tick [%d].", p.name, tick)
		err := p.dataStore.AddSkippedErroneousTick(tick)
		if err != nil {
			return fmt.Errorf("trying to store skipped tick: %w", err)
		}
		return nil
	} else {
		return errors.New("tick data mismatch") // error, if we do not skip faulty ticks
	}
}

func (p *TickProcessor) verifyTickData(ctx context.Context, tick uint32, archiveTd *domain.TickData) (bool, error) {

	var match bool
	var err error
	var elasticTd *elastic.TickData
	if p.verifyFullTickData {
		elasticTd, err = p.searchClient.GetTickData(ctx, tick)
		if err != nil {
			return false, fmt.Errorf("getting full elastic tick data: %w", err)
		}
		match, err = p.matchFullTickData(elasticTd, archiveTd)
	} else {
		elasticTd, err = p.searchClient.GetMinimalTickData(ctx, tick)
		if err != nil {
			return false, fmt.Errorf("getting minimal elastic tick data: %w", err)
		}
		match, err = p.matchMinimalTickData(elasticTd, archiveTd)
	}
	if err != nil {
		return false, fmt.Errorf("matching tick data: %w", err)
	}

	if !match {
		if elasticTd == nil { // typical case
			log.Printf("[%s] Tick data mismatch for tick [%d]. Missing in Elastic.", p.name, tick)
		} else if archiveTd == nil { // typical case
			log.Printf("[%s] Tick data mismatch for tick [%d]. Missing in Archiver.", p.name, tick)
		} else { // complicated data mismatch
			log.Printf("[%s] Tick data mismatch for tick [%d]. Elastic: [%v]. Archiver: [%v]",
				p.name, tick, elasticDebugString(elasticTd), archiveDebugString(archiveTd))
		}
	}

	return match, nil
}

func (p *TickProcessor) matchMinimalTickData(elasticTd *elastic.TickData, archiveTd *domain.TickData) (bool, error) {
	match := archiveTd == nil && elasticTd == nil
	if archiveTd != nil && elasticTd != nil {
		match = elasticTd.Epoch == archiveTd.Epoch &&
			elasticTd.TickNumber == archiveTd.TickNumber &&
			elasticTd.Signature == archiveTd.Signature
	}
	return match, nil
}

func (p *TickProcessor) matchFullTickData(elasticTd *elastic.TickData, archiveTd *domain.TickData) (bool, error) {
	match := archiveTd == nil && elasticTd == nil
	if archiveTd != nil && elasticTd != nil {
		match = elasticTd.ComputorIndex == archiveTd.ComputorIndex &&
			elasticTd.Epoch == archiveTd.Epoch &&
			elasticTd.TickNumber == archiveTd.TickNumber &&
			elasticTd.Timestamp == archiveTd.Timestamp &&
			elasticTd.TimeLock == base64.StdEncoding.EncodeToString(archiveTd.TimeLock) &&
			slices.Compare(elasticTd.TransactionHashes, archiveTd.TransactionIds) == 0 &&
			slices.Compare(elasticTd.ContractFees, archiveTd.ContractFees) == 0 &&
			elasticTd.Signature == archiveTd.Signature
	}
	return match, nil
}

func (p *TickProcessor) verifyTickTransactions(ctx context.Context, tick uint32, tickData *domain.TickData) (bool, error) {
	// query elastic for transactions
	elasticTransactions, err := p.searchClient.GetTransactionHashes(ctx, tick)
	if err != nil {
		return false, fmt.Errorf("get elastic transactions: %w", err)
	}

	archiverTransactions := tickData.GetTransactionIds() // tick data and transaction ids can be nil
	difference := util.Difference(util.ToSet(archiverTransactions), util.ToSet(elasticTransactions))
	if len(difference) > 0 { // transactions do not match
		if p.skipErroneousTicks { // verbose log only if we skip ticks
			log.Printf("[%s] Transaction mismatch for tick [%d].", p.name, tick)
			log.Printf("Source: %v", tickData)
			log.Printf("Elastic: %v", elasticTransactions)
		} else {
			log.Printf("[%s] Transaction mismatch for tick [%d]. Count: source [%d], elastic [%d].",
				p.name, tick, len(archiverTransactions), len(elasticTransactions))
		}
		return false, nil // return mismatch
	}

	return true, nil
}

func calculateNextTickRange(lastProcessedTick uint32, intervals []*domain.TickInterval) (initial uint32, start uint32, end uint32, epoch uint32, err error) {
	if len(intervals) == 0 {
		return 0, 0, 0, 0, errors.New("invalid argument: missing tick intervals")
	}

	for _, interval := range intervals {
		if interval.To > lastProcessedTick {
			// found correct interval
			startTick := max(interval.From, lastProcessedTick+1)
			return interval.From, startTick, interval.To, interval.Epoch, nil
		}
	}

	// no delta found do not sync
	return 0, 0, 0, 0, nil
}

func elasticDebugString(td *elastic.TickData) string {
	return fmt.Sprintf("tick %d, epoch %d, signature %s", td.TickNumber, td.Epoch, td.Signature)
}

func archiveDebugString(td *domain.TickData) string {
	return fmt.Sprintf("tick %d, epoch %d, signature %s", td.TickNumber, td.Epoch, td.Signature)
}

func (p *TickProcessor) incrementErrorCount() {
	p.errorsCount++
	p.processingMetrics.SetError(p.errorsCount)
}

func (p *TickProcessor) resetErrorCount() {
	p.errorsCount = 0
	p.processingMetrics.SetError(0)
}
