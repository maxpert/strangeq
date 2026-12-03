package server

import (
	"context"
	"fmt"
	"testing"
)

// The PublishLimiter hot paths: an immediate grant, a queued waiter granted
// by a release, and a mid-queue cancel in a held-full ring.

func BenchmarkLimiter_ReserveImmediate(b *testing.B) {
	l := NewPublishLimiter(1 << 20)
	defer l.Close()
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		tok, err := l.Reserve(ctx, "c", 1024)
		if err != nil {
			b.Fatal(err)
		}
		tok.Abort()
	}
}

func BenchmarkLimiter_QueuedGrant(b *testing.B) {
	l := NewPublishLimiter(1024)
	defer l.Close()
	held, ok := l.TryReserve("held", 1024)
	if !ok {
		b.Fatal("no initial grant")
	}
	b.ReportAllocs()
	for b.Loop() {
		_, wait, err := l.Begin("c", 1024)
		if err != nil || wait == nil {
			b.Fatal("Begin did not queue", err)
		}
		held.Abort() // grants the waiter under l.mu
		g := <-wait.C()
		if g.err != nil {
			b.Fatal(g.err)
		}
		held = g.tok
	}
	held.Abort()
}

func BenchmarkLimiter_CancelMidQueue(b *testing.B) {
	const depth = 64
	l := NewPublishLimiter(1024)
	defer l.Close()
	held, ok := l.TryReserve("held", 1024)
	if !ok {
		b.Fatal("no initial grant")
	}
	defer held.Abort()
	names := make([]string, depth)
	queue := make([]*LeaseWait, 0, depth)
	for i := range names {
		names[i] = fmt.Sprintf("c%d", i)
		_, wait, err := l.Begin(names[i], 1024)
		if err != nil || wait == nil {
			b.Fatal("Begin did not queue", err)
		}
		queue = append(queue, wait)
	}
	b.ReportAllocs()
	for b.Loop() {
		mid := len(queue) / 2
		name := queue[mid].w.connID
		queue[mid].Cancel()
		queue = append(queue[:mid], queue[mid+1:]...)
		_, wait, err := l.Begin(name, 1024)
		if err != nil || wait == nil {
			b.Fatal("Begin did not queue", err)
		}
		queue = append(queue, wait)
	}
}
