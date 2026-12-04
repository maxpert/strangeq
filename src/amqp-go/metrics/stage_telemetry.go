package metrics

import (
	"encoding/json"
	"net/http"

	"github.com/maxpert/amqp-go/internal/stagetrace"
	"github.com/prometheus/client_golang/prometheus"
)

// serveStages answers /debug/stages with stagetrace's report; ?reset=1 clears
// the histograms after taking it.
func serveStages(w http.ResponseWriter, r *http.Request) {
	report := stagetrace.Snapshot()
	if r.URL.Query().Get("reset") == "1" {
		stagetrace.Reset()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(report)
}

// stageTelemetry exposes stagetrace's per-gap distributions. Series are
// bounded by the paths' fixed stage chains.
type stageTelemetry struct {
	gap, share, traces *prometheus.Desc
}

// RegisterStageTelemetry registers the amqp_stage_* families on reg.
func RegisterStageTelemetry(reg prometheus.Registerer) {
	reg.MustRegister(&stageTelemetry{
		gap: prometheus.NewDesc("amqp_stage_gap_seconds",
			"Time sampled messages spent between consecutive pipeline stages, by statistic",
			[]string{labelPath, labelFrom, labelTo, "stat"}, nil),
		share: prometheus.NewDesc("amqp_stage_gap_share",
			"A gap's share of the path's summed end-to-end time", []string{labelPath, labelFrom, labelTo}, nil),
		traces: prometheus.NewDesc("amqp_stage_traces",
			"Sampled messages since the last reset, by whether they reached every required stage",
			[]string{labelPath, labelState}, nil),
	})
}

func (c *stageTelemetry) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.gap
	ch <- c.share
	ch <- c.traces
}

func (c *stageTelemetry) Collect(ch chan<- prometheus.Metric) {
	paths := stagetrace.Snapshot().Paths
	for i := range paths {
		p := &paths[i]
		ch <- prometheus.MustNewConstMetric(c.traces, prometheus.GaugeValue, float64(p.Traces), p.Path, "recorded")
		ch <- prometheus.MustNewConstMetric(c.traces, prometheus.GaugeValue, float64(p.Incomplete), p.Path, "incomplete")
		if p.Traces == 0 {
			continue
		}
		// The path's own end-to-end distribution goes out as one more gap, first stage to last.
		p.Gaps = append(p.Gaps, stagetrace.Gap{From: p.Gaps[0].From, To: p.Gaps[len(p.Gaps)-1].To, Share: 1, Dist: p.EndToEnd})
		for _, g := range p.Gaps {
			for _, stat := range [...]struct {
				name  string
				value float64
			}{{"p50", g.P50}, {"p90", g.P90}, {"p99", g.P99}, {"max", g.Max}, {"mean", g.Mean}} {
				ch <- prometheus.MustNewConstMetric(c.gap, prometheus.GaugeValue, stat.value/1e6, p.Path, g.From, g.To, stat.name)
			}
			ch <- prometheus.MustNewConstMetric(c.share, prometheus.GaugeValue, g.Share, p.Path, g.From, g.To)
		}
	}
}
