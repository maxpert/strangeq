package clusterqueue

import (
	"testing"
	"time"
)

// BenchmarkHotPayloadPerMessage is the hot cache's per-message work: with room
// in the budget, admit one certified 64 KiB command and drop it (insert), and
// copy one cached 64 KiB body into a delivery frame (hit); with the node full
// of bodies that are not idle, admit one that is refused (refuse).
func BenchmarkHotPayloadPerMessage(b *testing.B) {
	const prefix = 16
	data := make([]byte, prefix+hotBodyBytes)
	b.Run("insert", func(b *testing.B) {
		cache := NewShardedHotPayloadCache(NodeHotPayloadBytes).ForShard(1)
		b.ReportAllocs()
		for b.Loop() {
			var body journalBody
			command := hotCommand{data: data, charge: len(data)}
			cache.admit(&body, prefix, data[prefix:], &command)
			cache.remove(&body)
		}
	})
	b.Run("hit", func(b *testing.B) {
		cache := NewShardedHotPayloadCache(NodeHotPayloadBytes).ForShard(1)
		body := journalBody{size: hotBodyBytes}
		command := hotCommand{data: data, charge: len(data)}
		cache.admit(&body, prefix, data[prefix:], &command)
		dst := make([]byte, hotBodyBytes)
		b.SetBytes(hotBodyBytes)
		b.ReportAllocs()
		for b.Loop() {
			if !cache.copyBody(&body, dst) {
				b.Fatal("cold")
			}
		}
	})
	b.Run("refuse", func(b *testing.B) {
		cache := NewShardedHotPayloadCache(NodeHotPayloadBytes).ForShard(1)
		bodies := make([]journalBody, NodeHotPayloadBytes/len(data))
		for i := range bodies {
			command := hotCommand{data: data, charge: len(data)}
			cache.admit(&bodies[i], prefix, data[prefix:], &command)
		}
		// The real clock, but no idle epoch ever starts: nothing is evicted.
		cache.epochStart = time.Now().Add(time.Hour)
		b.ReportAllocs()
		for b.Loop() {
			var body journalBody
			command := hotCommand{data: data, charge: len(data)}
			cache.admit(&body, prefix, data[prefix:], &command)
			if body.hotPayload != nil {
				b.Fatal("admitted")
			}
		}
	})
}
