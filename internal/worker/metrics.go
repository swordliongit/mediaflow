package worker

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type Metrics struct {
	InFlight prometheus.Gauge
	Duration *prometheus.HistogramVec
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		InFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "mediaflow_worker_jobs_in_flight",
			Help: "Jobs currently being rendered by this worker.",
		}),
		Duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "mediaflow_worker_job_duration_seconds",
			Help:    "Time spent on one attempt, by outcome.",
			Buckets: prometheus.ExponentialBuckets(0.05, 2, 14), // 50 ms ... ~7 min
		}, []string{"outcome"}),
	}
	if reg != nil {
		reg.MustRegister(m.InFlight, m.Duration)
	}
	return m
}

func (m *Metrics) observe(outcome string, d time.Duration) {
	m.Duration.WithLabelValues(outcome).Observe(d.Seconds())
}
