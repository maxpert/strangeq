package main

import (
	"testing"
	"time"
)

func TestDeliveryTrackerUsesExactPublisherSequences(t *testing.T) {
	tracker := newDeliveryTracker(2)
	tracker.observe(0, 1, time.Millisecond, true)
	tracker.observe(0, 1, 2*time.Millisecond, true) // duplicate cannot mask a missing ID
	tracker.observe(0, 3, 3*time.Millisecond, true) // first arrival skips sequence 2
	tracker.observe(1, 1, 4*time.Millisecond, false)
	tracker.setExpected([]uint64{3, 2})

	stats := tracker.snapshot()
	if stats.received != 4 || stats.unique != 3 || stats.missing != 2 || stats.duplicates != 1 || stats.reordered != 1 {
		t.Fatalf("unexpected partial stats: %+v", stats)
	}
	select {
	case <-tracker.done:
		t.Fatal("tracker completed while exact sequence IDs were missing")
	default:
	}

	if tracker.observe(0, 2, 5*time.Millisecond, true) {
		t.Fatal("completed before publisher 1 sequence 2")
	}
	if !tracker.observe(1, 2, 6*time.Millisecond, false) {
		t.Fatal("did not complete after every expected sequence arrived")
	}
	stats = tracker.snapshot()
	if stats.missing != 0 || stats.duplicates != 1 || stats.reordered != 1 {
		t.Fatalf("unexpected final stats: %+v", stats)
	}
	if stats.inWindow != 3 || stats.p99 != 5*time.Millisecond {
		t.Fatalf("window stats: count=%d p99=%s, want 3 and 5ms", stats.inWindow, stats.p99)
	}
}

func TestSetExpectedCompletesAlreadyDeliveredWork(t *testing.T) {
	tracker := newDeliveryTracker(1)
	tracker.observe(0, 1, time.Millisecond, false)
	tracker.setExpected([]uint64{1})
	select {
	case <-tracker.done:
	default:
		t.Fatal("expected completion when target is set after delivery")
	}
}
