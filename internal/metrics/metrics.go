package metrics

import (
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Collector struct {
	events    atomic.Uint64
	anomalies atomic.Uint64

	EventsTotal    prometheus.Counter
	AnomaliesTotal prometheus.Counter
	AnomalyRate    prometheus.Gauge
	WindowSize     prometheus.Gauge
	RollingAvgRPS  prometheus.Gauge
	RequestLatency *prometheus.HistogramVec
}

func New(reg prometheus.Registerer) *Collector {
	f := promauto.With(reg)
	c := &Collector{
		EventsTotal: f.NewCounter(prometheus.CounterOpts{
			Name: "iot_events_total",
			Help: "Total number of ingested events",
		}),
		AnomaliesTotal: f.NewCounter(prometheus.CounterOpts{
			Name: "iot_anomalies_total",
			Help: "Total number of detected anomalies",
		}),
		AnomalyRate: f.NewGauge(prometheus.GaugeOpts{
			Name: "iot_anomaly_rate",
			Help: "Share of anomalies among processed events",
		}),
		WindowSize: f.NewGauge(prometheus.GaugeOpts{
			Name: "iot_window_size",
			Help: "Current rolling window fill",
		}),
		RollingAvgRPS: f.NewGauge(prometheus.GaugeOpts{
			Name: "iot_rolling_avg_rps",
			Help: "Rolling average of rps over the window",
		}),
		RequestLatency: f.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "iot_request_duration_seconds",
			Help:    "HTTP request latency",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2},
		}, []string{"route"}),
	}
	return c
}

func (c *Collector) OnEvent(windowFill int, rollingAvg float64) {
	n := c.events.Add(1)
	c.EventsTotal.Inc()
	c.WindowSize.Set(float64(windowFill))
	c.RollingAvgRPS.Set(rollingAvg)
	a := c.anomalies.Load()
	if a > 0 {
		c.AnomalyRate.Set(float64(a) / float64(n))
	}
}

func (c *Collector) OnAnomaly() {
	c.anomalies.Add(1)
	c.AnomaliesTotal.Inc()
}

func (c *Collector) Observe(route string, seconds float64) {
	c.RequestLatency.WithLabelValues(route).Observe(seconds)
}
