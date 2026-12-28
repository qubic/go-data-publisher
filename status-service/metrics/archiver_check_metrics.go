package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// ArchiverCheckMetrics are used, if the archiver is only compared to the archive and doesn't provide the status.
type ArchiverCheckMetrics struct {
	archiverTickGauge prometheus.Gauge
	checkedTickGauge  prometheus.Gauge
	errorsGauge       prometheus.Gauge
}

func NewArchiverCheckMetrics(namespace string) *ArchiverCheckMetrics {
	gauge := func(name, help string) prometheus.Gauge {
		return promauto.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: "archiver_check",
			Name:      name,
			Help:      help,
		})
	}
	return &ArchiverCheckMetrics{
		archiverTickGauge: gauge("archiver_tick", "The latest known archiver tick"),
		checkedTickGauge:  gauge("last_checked_tick", "The latest tick where archiver and elastic match"),
		errorsGauge:       gauge("errors_gauge", "Number of subsequent errors. Resets after a successful check"),
	}
}

func (m *ArchiverCheckMetrics) SetSourceTick(_ uint32, tick uint32) {
	m.archiverTickGauge.Set(float64(tick))
}

func (m *ArchiverCheckMetrics) SetProcessedTransactionsTick(_ uint32, tick uint32) {
	m.checkedTickGauge.Set(float64(tick))
}

func (m *ArchiverCheckMetrics) SetError(count uint) {
	m.errorsGauge.Set(float64(count))
}
