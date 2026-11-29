package web

import (
	"testing"
)

// TestUI_MetricsManagement5xxTile (BUG 1): amqp_management_requests_total is
// labelled with the literal status classes "2".."5" (metrics/management.go
// statusClassLabel = strconv.Itoa). The mgmt_5xx tile selects status_class="5",
// so a present 5-class series must render its number with a bad severity, never
// a permanent em-dash, and the 2-class series must not bleed into it.
func TestUI_MetricsManagement5xxTile(t *testing.T) {
	stub := newStub()
	stub.set(func(s *stubAPI) {
		s.metricsText = metricFixture(
			"# HELP amqp_management_requests_total Management requests",
			"# TYPE amqp_management_requests_total counter",
			`amqp_management_requests_total{endpoint="/api/overview",method="GET",status_class="2"} 40`,
			`amqp_management_requests_total{endpoint="/api/overview",method="GET",status_class="5"} 4`,
		)
	})
	srv := appServer(t, stub)
	ctx, cancel := newTab(t)
	defer cancel()

	openMetrics(t, ctx, srv.URL, true, "")

	if got := tileText(t, ctx, "mgmt_5xx"); got != "4" {
		t.Fatalf("mgmt_5xx tile = %q, want 4 (a present status_class=\"5\" series)", got)
	}
	if got := tileSeverity(t, ctx, "mgmt_5xx"); got != "bad" {
		t.Fatalf("mgmt_5xx severity = %q, want bad", got)
	}
	// The tile must reflect only the 5xx class; an absent family stays unknown.
	if got := tileText(t, ctx, "mgmt_rate_limited"); got != "\u2014" {
		t.Fatalf("absent mgmt_rate_limited tile = %q, want an em-dash", got)
	}
	if got := evalStr(t, ctx, `document.getElementById('metrics-tile-mgmt_5xx').title`); got != "" {
		t.Fatalf("present mgmt_5xx tile title = %q, want empty", got)
	}
}

// TestUI_MetricsClusterVitalsSection checks that the "Cluster / Raft Journal"
// vitals row is hidden when cluster metrics are absent (standalone mode) and
// renders live tiles and severities when amqp_cluster_* metrics are present.
func TestUI_MetricsClusterVitalsSection(t *testing.T) {
	// Standalone fixture: no amqp_cluster_* families -> cluster section hidden.
	standaloneStub := newStub()
	standaloneSrv := appServer(t, standaloneStub)
	ctx1, cancel1 := newTab(t)
	defer cancel1()

	openMetrics(t, ctx1, standaloneSrv.URL, true, "")
	if !evalBool(t, ctx1, `document.querySelector('.card-group[data-vitals-group="Cluster / Raft Journal"]').hidden`) {
		t.Fatal("Cluster / Raft Journal vitals section should be hidden when amqp_cluster_* metrics are absent")
	}

	// Cluster fixture: amqp_cluster_* families present -> section visible and evaluated.
	clusterStub := newStub()
	clusterStub.set(func(s *stubAPI) {
		s.metricsText = metricFixture(
			"# HELP amqp_cluster_raft_groups_led Data shards this node currently leads",
			"# TYPE amqp_cluster_raft_groups_led gauge",
			"amqp_cluster_raft_groups_led 4",
			"# HELP amqp_cluster_journal_frames_total Frames written",
			"# TYPE amqp_cluster_journal_frames_total counter",
			"amqp_cluster_journal_frames_total 100",
			"# HELP amqp_cluster_journal_busy_refusals_total Busy refusals",
			"# TYPE amqp_cluster_journal_busy_refusals_total counter",
			"amqp_cluster_journal_busy_refusals_total 2",
			"# HELP amqp_cluster_journal_punch_failures_total Punch failures",
			"# TYPE amqp_cluster_journal_punch_failures_total counter",
			"amqp_cluster_journal_punch_failures_total 1",
			"# HELP amqp_cluster_journal_retention_bytes Retention bytes",
			"# TYPE amqp_cluster_journal_retention_bytes gauge",
			`amqp_cluster_journal_retention_bytes{holder="active"} 1024`,
			`amqp_cluster_journal_retention_bytes{holder="sealed"} 2048`,
			"# HELP amqp_cluster_delivery_total Deliveries by source",
			"# TYPE amqp_cluster_delivery_total counter",
			`amqp_cluster_delivery_total{source="hot"} 17`,
			"# HELP amqp_cluster_dict_batches_total Header dict batches",
			"# TYPE amqp_cluster_dict_batches_total counter",
			"amqp_cluster_dict_batches_total 9",
		)
	})
	clusterSrv := appServer(t, clusterStub)
	ctx2, cancel2 := newTab(t)
	defer cancel2()

	const clock = `window.__SQ_CONFIG__ = { nowMs: (function(){var t=0;return function(){t+=2000;return t;};})() };`
	openMetrics(t, ctx2, clusterSrv.URL, true, clock)

	if evalBool(t, ctx2, `document.querySelector('.card-group[data-vitals-group="Cluster / Raft Journal"]').hidden`) {
		t.Fatal("Cluster / Raft Journal vitals section stayed hidden when amqp_cluster_* metrics were present")
	}
	if got := tileText(t, ctx2, "cluster_groups_led"); got != "4" {
		t.Fatalf("cluster_groups_led = %q, want 4", got)
	}
	if got := tileText(t, ctx2, "cluster_journal_retention"); got != "3.0 KiB" {
		t.Fatalf("cluster_journal_retention = %q, want 3.0 KiB", got)
	}
	if got := tileText(t, ctx2, "cluster_delivery_hot"); got != "17" {
		t.Fatalf("cluster_delivery_hot = %q, want 17", got)
	}
	if got := tileText(t, ctx2, "cluster_dict_batches"); got != "9" {
		t.Fatalf("cluster_dict_batches = %q, want 9", got)
	}
	if got := tileSeverity(t, ctx2, "cluster_busy_refusals"); got != "warn" {
		t.Fatalf("cluster_busy_refusals severity = %q, want warn", got)
	}
	if got := tileSeverity(t, ctx2, "cluster_punch_failures"); got != "bad" {
		t.Fatalf("cluster_punch_failures severity = %q, want bad", got)
	}
	if got := evalStr(t, ctx2, `document.querySelector('.metric-family[data-family="amqp_cluster_raft_groups_led"]').dataset.group`); got != "Cluster \u2014 Raft journal" {
		t.Fatalf("cluster family group = %q, want Cluster \u2014 Raft journal", got)
	}

	// Second scrape drives the rate() tile.
	clusterStub.set(func(s *stubAPI) {
		s.metricsText = metricFixture(
			"# HELP amqp_cluster_raft_groups_led Data shards this node currently leads",
			"# TYPE amqp_cluster_raft_groups_led gauge",
			"amqp_cluster_raft_groups_led 4",
			"# HELP amqp_cluster_journal_frames_total Frames written",
			"# TYPE amqp_cluster_journal_frames_total counter",
			"amqp_cluster_journal_frames_total 160",
		)
	})
	mustRun(t, ctx2, refreshAwait(`(async function(){ await window.SQ.refreshNow(); return 'ok'; })()`))
	if got := tileText(t, ctx2, "cluster_journal_frames_rate"); got != "30.00/s" {
		t.Fatalf("cluster_journal_frames_rate = %q, want 30.00/s", got)
	}
}
