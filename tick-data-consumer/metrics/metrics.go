package metrics

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	processedTickGauge    prometheus.Gauge
	processedMessageCount prometheus.Counter
	processedTicksCount   prometheus.Counter
	processingEpochGauge  prometheus.Gauge
	tickStoreErrorCount   prometheus.Counter
}

func NewMetrics(namespace string) *Metrics {
	m := Metrics{
		// metrics for epoch, tick, message processing
		processedTickGauge: promauto.NewGauge(prometheus.GaugeOpts{
			Name: fmt.Sprintf("%s_processed_tick", namespace),
			Help: "The latest fully processed tick",
		}),
		processingEpochGauge: promauto.NewGauge(prometheus.GaugeOpts{
			Name: fmt.Sprintf("%s_processed_epoch", namespace),
			Help: "The current processing epoch",
		}),
		processedTicksCount: promauto.NewCounter(prometheus.CounterOpts{
			Name: fmt.Sprintf("%s_processed_tick_count", namespace),
			Help: "The total number of processed ticks",
		}),
		processedMessageCount: promauto.NewCounter(prometheus.CounterOpts{
			Name: fmt.Sprintf("%s_processed_message_count", namespace),
			Help: "The total number of processed message records",
		}),
		tickStoreErrorCount: promauto.NewCounter(prometheus.CounterOpts{
			Name: fmt.Sprintf("%s_tick_store_error_count", namespace),
			Help: "The total number of failed updates of the highest tick in redis",
		}),
	}
	return &m
}

func (metrics *Metrics) SetProcessedTick(epoch uint32, tick uint32) {
	metrics.processingEpochGauge.Set(float64(epoch))
	metrics.processedTickGauge.Set(float64(tick))
}

func (metrics *Metrics) AddProcessedTicks(count int) {
	metrics.processedTicksCount.Add(float64(count))
}

func (metrics *Metrics) IncProcessedMessages() {
	metrics.processedMessageCount.Inc()
}

func (metrics *Metrics) IncTickStoreErrors() {
	metrics.tickStoreErrorCount.Inc()
}
