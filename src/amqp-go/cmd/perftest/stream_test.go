package main

import (
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

// A stream consumer must use manual acks and a prefetch (RabbitMQ refuses
// both otherwise), cannot dead-letter, and -prefill must replay from first.
func TestValidateStream(t *testing.T) {
	ok := benchConfig{producers: 1, consumers: 1, prefetch: 100, multiAck: 1, queues: 1, durable: true, queueType: "stream"}
	cases := []struct {
		name string
		mod  func(*benchConfig)
		bad  bool
	}{
		{"stream defaults", func(*benchConfig) {}, false},
		{"stream offset first", func(c *benchConfig) { c.streamOffset = "first" }, false},
		{"stream offset last", func(c *benchConfig) { c.streamOffset = "last" }, false},
		{"stream offset next", func(c *benchConfig) { c.streamOffset = "next" }, false},
		{"stream offset integer", func(c *benchConfig) { c.streamOffset = "42" }, false},
		{"stream offset interval", func(c *benchConfig) { c.streamOffset = "1h" }, false},
		{"stream offset garbage", func(c *benchConfig) { c.streamOffset = "soon" }, true},
		{"stream offset negative", func(c *benchConfig) { c.streamOffset = "-1" }, true},
		{"stream offset zero", func(c *benchConfig) { c.streamOffset = "0" }, false},
		{"stream interval zero", func(c *benchConfig) { c.streamOffset = "0h" }, true},
		{"stream interval trailing junk", func(c *benchConfig) { c.streamOffset = "1hx" }, true},
		{"stream interval unknown unit", func(c *benchConfig) { c.streamOffset = "1d" }, true},
		{"stream interval every unit", func(c *benchConfig) { c.streamOffset = "2Y" }, false},
		{"offset without stream", func(c *benchConfig) { c.queueType = "classic"; c.streamOffset = "first" }, true},
		{"stream autoack", func(c *benchConfig) { c.autoAck = true }, true},
		{"stream unlimited prefetch", func(c *benchConfig) { c.prefetch = 0 }, true},
		{"stream dlx", func(c *benchConfig) { c.dlx = true; c.confirm = true }, true},
		{"stream non-durable", func(c *benchConfig) { c.durable = false }, true},
		{"stream prefill from first", func(c *benchConfig) { c.prefill = 10; c.streamOffset = "first" }, false},
		{"stream prefill from next", func(c *benchConfig) { c.prefill = 10; c.streamOffset = "next" }, true},
		{"stream prefill default offset", func(c *benchConfig) { c.prefill = 10 }, true},
		{"stream consumers not a multiple of queues", func(c *benchConfig) { c.queues = 2; c.producers = 2; c.consumers = 3 }, true},
		{"stream consumers a multiple of queues", func(c *benchConfig) { c.queues = 2; c.producers = 2; c.consumers = 4 }, false},
	}
	for _, tc := range cases {
		c := ok
		tc.mod(&c)
		if err := c.validate(); (err != nil) != tc.bad {
			t.Errorf("%s: validate() = %v, want error=%v", tc.name, err, tc.bad)
		}
	}
}

// Every stream consumer reads every message of its stream, so the drain target
// counts one copy per consumer of the queue, on top of fanout.
func TestStreamCopies(t *testing.T) {
	cases := []struct {
		cfg  benchConfig
		want int64
	}{
		{benchConfig{queue: "q", queues: 1, consumers: 1}, 1},
		{benchConfig{queue: "q", queues: 1, consumers: 4}, 1},
		{benchConfig{queue: "q", queues: 1, consumers: 4, queueType: "stream"}, 4},
		{benchConfig{queue: "q", queues: 2, consumers: 4, queueType: "stream"}, 2},
		{benchConfig{queue: "q", queues: 2, consumers: 4, queueType: "stream", fanout: true}, 4},
		{benchConfig{queue: "q", queues: 3, consumers: 3, fanout: true}, 3},
	}
	for i, tc := range cases {
		if got := tc.cfg.plan().copies(); got != tc.want {
			t.Errorf("case %d: copies() = %d, want %d", i, got, tc.want)
		}
	}
}

// The consume arguments carry x-stream-offset with RabbitMQ's types: the
// specs and intervals as strings, an absolute offset as a long.
func TestStreamConsumeArgs(t *testing.T) {
	cases := []struct {
		cfg  benchConfig
		want amqp.Table
	}{
		{benchConfig{}, nil},
		{benchConfig{queueType: "stream"}, nil},
		{benchConfig{queueType: "stream", streamOffset: "first"}, amqp.Table{"x-stream-offset": "first"}},
		{benchConfig{queueType: "stream", streamOffset: "1h"}, amqp.Table{"x-stream-offset": "1h"}},
		{benchConfig{queueType: "stream", streamOffset: "42"}, amqp.Table{"x-stream-offset": int64(42)}},
	}
	for i, tc := range cases {
		got := tc.cfg.plan().consumeArgs()
		if len(got) != len(tc.want) {
			t.Fatalf("case %d: consumeArgs() = %#v, want %#v", i, got, tc.want)
		}
		for k, v := range tc.want {
			if got[k] != v {
				t.Errorf("case %d: %s = %#v (%T), want %#v (%T)", i, k, got[k], got[k], v, v)
			}
		}
	}
}

func TestStreamFlagsParse(t *testing.T) {
	if code := run([]string{"-url", deadURL, "-queue-type", "stream", "-autoack"}); code != 2 {
		t.Errorf("stream with -autoack: exit %d, want 2", code)
	}
	if code := run([]string{"-url", deadURL, "-stream-offset", "first"}); code != 2 {
		t.Errorf("-stream-offset without stream: exit %d, want 2", code)
	}
}
