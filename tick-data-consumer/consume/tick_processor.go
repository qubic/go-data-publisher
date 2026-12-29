package consume

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/qubic/tick-data-consumer/domain"
	"github.com/qubic/tick-data-consumer/elastic"
	"github.com/qubic/tick-data-consumer/metrics"
)

type KafkaClient interface {
	PollMessages(ctx context.Context) ([]*domain.TickData, error)
	Commit(ctx context.Context) error
	AllowRebalance()
}

type ElasticClient interface {
	BulkIndex(ctx context.Context, data []*elastic.EsDocument) error
}

// TickStore receives the highest tick that is available in elastic.
type TickStore interface {
	UpdateHighestTick(ctx context.Context, epoch, tickNumber uint32) error
}

type TickProcessor struct {
	kafkaClient    KafkaClient
	elasticClient  ElasticClient
	tickStore      TickStore // optional
	consumeMetrics *metrics.Metrics
}

func NewTickProcessor(kafkaClient KafkaClient, elasticClient ElasticClient, tickStore TickStore, metrics *metrics.Metrics) *TickProcessor {
	return &TickProcessor{
		kafkaClient:    kafkaClient,
		elasticClient:  elasticClient,
		tickStore:      tickStore,
		consumeMetrics: metrics,
	}
}

func (p *TickProcessor) Consume() error {
	for {
		count, err := p.consumeBatch(context.Background())
		if err != nil {
			// if there is an error consuming we abort. We need to fix the error before trying again.
			log.Printf("Error consuming batch: %v", err)
			return fmt.Errorf("consuming batch: %w", err)
		} else {
			p.consumeMetrics.AddProcessedTicks(count)
			log.Printf("Processed [%d] ticks.", count)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (p *TickProcessor) consumeBatch(ctx context.Context) (int, error) {
	// get messages
	defer p.kafkaClient.AllowRebalance()
	tickDataList, err := p.kafkaClient.PollMessages(ctx)
	if err != nil {
		return 0, fmt.Errorf("poll messages: %w", err)
	}

	// send to elastic
	err = p.sendToElastic(ctx, tickDataList)
	if err != nil {
		return 0, err
	}

	// commit
	err = p.kafkaClient.Commit(ctx)
	if err != nil {
		return 0, fmt.Errorf("committing batch: %w", err)
	}

	p.publishHighestTick(ctx, tickDataList)
	return len(tickDataList), nil
}

// publishHighestTick only logs errors because ingestion must not depend on redis. The next batch contains a higher
// tick and repairs a missed update.
func (p *TickProcessor) publishHighestTick(ctx context.Context, tickDataList []*domain.TickData) {
	if p.tickStore == nil || len(tickDataList) == 0 {
		return
	}
	highest := tickDataList[0]
	for _, tickData := range tickDataList {
		if tickData.TickNumber > highest.TickNumber {
			highest = tickData
		}
	}
	err := p.tickStore.UpdateHighestTick(ctx, highest.Epoch, highest.TickNumber)
	if err != nil {
		p.consumeMetrics.IncTickStoreErrors()
		log.Printf("[ERROR] publishing highest tick: %v", err)
	}
}

func (p *TickProcessor) sendToElastic(ctx context.Context, tickDataList []*domain.TickData) error {
	var documents []*elastic.EsDocument
	for _, tickData := range tickDataList {
		if tickData == nil || tickData.Epoch == 0 || tickData.Epoch == 65535 || tickData.TickNumber == 0 {
			return errors.New("tick data is empty")
		}
		document, err := convertToDocument(tickData)
		if err != nil {
			return err
		}
		documents = append(documents, document)
	}
	err := p.elasticClient.BulkIndex(ctx, documents)
	if err != nil {
		return fmt.Errorf("elastic indexing: %w", err)
	}
	return nil
}

func convertToDocument(tickData *domain.TickData) (*elastic.EsDocument, error) {
	val, err := json.Marshal(tickData)
	if err != nil {
		return nil, fmt.Errorf("unmarshalling tick data %+v: %w", tickData, err)
	}
	document := &elastic.EsDocument{
		Id:      strconv.Itoa(int(tickData.TickNumber)), // we use the tick number as unique id
		Payload: val,
	}
	return document, nil
}
