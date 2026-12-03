package main

import (
	"strings"
	"testing"
)

const ceilingRun = `pkg: example/amqp-server
BenchmarkDeadLetterCopyRatio-12    	1	28837672250 ns/op	83243 by-ref-moves/op	0 capacity-holds/op	0.9 copy-%
BenchmarkDeadLetterCopyRatio-12    	1	28837672250 ns/op	83243 by-ref-moves/op	0 capacity-holds/op	1.3 copy-%
BenchmarkSessionWindowConsumeSyncs/leader-12	1	4484360958 ns/op	0.0317 n1-syncs/msg	0.0317 syncs/msg
`

// TestCeilingFailsAMeanAboveIt: copy-% averages 1.1 over two samples, so a
// ceiling of 1 fails it even though one sample is under.
func TestCeilingFailsAMeanAboveIt(t *testing.T) {
	limits := ceilings{"copy-%": 1, "syncs/msg": 1.0 / 16}
	matched := map[string]bool{}
	got := checkCeilings("pkg", []byte(ceilingRun), limits, matched)
	if len(got) != 1 || got[0].name != "DeadLetterCopyRatio-12" || !strings.Contains(got[0].reason, "copy-% mean 1.1") {
		t.Fatalf("got %+v, want one copy-%% failure at mean 1.1", got)
	}
	if !matched["copy-%"] || !matched["syncs/msg"] {
		t.Errorf("matched %v, want both units", matched)
	}
}

// TestCeilingPassesAMeanAtIt: the cap is inclusive.
func TestCeilingPassesAMeanAtIt(t *testing.T) {
	limits := ceilings{"copy-%": 1.1, "syncs/msg": 0.0317}
	if got := checkCeilings("pkg", []byte(ceilingRun), limits, map[string]bool{}); len(got) != 0 {
		t.Fatalf("got %+v, want none", got)
	}
}

// TestCeilingNoBenchmarkReportedIt: a ceiling whose unit no benchmark reports
// fails, so a renamed metric cannot leave its target enforced nowhere.
func TestCeilingNoBenchmarkReportedIt(t *testing.T) {
	limits := ceilings{"copy-%": 1, "renamed/msg": 1}
	matched := map[string]bool{}
	checkCeilings("pkg", []byte(ceilingRun), limits, matched)
	got := unmatchedCeilings(limits, matched)
	if len(got) != 1 || got[0].name != "renamed/msg" {
		t.Fatalf("got %+v, want renamed/msg unmatched", got)
	}
}

func TestParseCeilings(t *testing.T) {
	got, err := parseCeilings("copy-%=1,syncs/msg=0.0625")
	if err != nil || len(got) != 2 || got["copy-%"] != 1 || got["syncs/msg"] != 0.0625 {
		t.Fatalf("got %v, %v", got, err)
	}
	for _, bad := range []string{"copy-%", "=1", "copy-%=x"} {
		if _, err := parseCeilings(bad); err == nil {
			t.Errorf("parseCeilings(%q) accepted a malformed ceiling", bad)
		}
	}
}
