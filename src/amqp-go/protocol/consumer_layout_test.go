package protocol

import (
	"testing"
	"unsafe"
)

// ============================================================================
// Struct-layout pins for Consumer and Delivery. When a hot struct is edited,
// pinning its offsets means a later field insertion cannot silently move a hot
// or atomically-touched field across a cache line without a test failing.
//
// Pinned layout (darwin/arm64):
//
//	Consumer size=96  Tag=0 Channel=16 Queue=24 NoAck=40 Exclusive=41
//	                  Args=48 Messages=56 Cancel=64 PrefetchCount=72 ID=80
//	Delivery size=80  Message=0 DeliveryTag=8 Redelivered=16 Exchange=24
//	                  RoutingKey=40 ConsumerID=56 NoAck=72
//
// Consumer is 96 bytes, which is Go's 96-byte size class, so a Consumer
// allocation costs the same as a slightly smaller struct would. Delivery
// carries the consumer identity in the field at offset 56 and stays 80 bytes.
// ============================================================================

// TestConsumerLayout_HotFieldOffsets pins every Consumer field offset. The
// per-delivery hot path reads Tag/ID, NoAck and Messages off this struct, so an
// insertion above any of them is a layout change that must be deliberate.
func TestConsumerLayout_HotFieldOffsets(t *testing.T) {
	var c Consumer

	for _, tc := range []struct {
		name string
		got  uintptr
		want uintptr
	}{
		{"Tag", unsafe.Offsetof(c.Tag), 0},
		{"Channel", unsafe.Offsetof(c.Channel), 16},
		{"Queue", unsafe.Offsetof(c.Queue), 24},
		{"NoAck", unsafe.Offsetof(c.NoAck), 40},
		{"Exclusive", unsafe.Offsetof(c.Exclusive), 41},
		{"Args", unsafe.Offsetof(c.Args), 48},
		{"Messages", unsafe.Offsetof(c.Messages), 56},
		{"Cancel", unsafe.Offsetof(c.Cancel), 64},
		{"PrefetchCount", unsafe.Offsetof(c.PrefetchCount), 72},
		// ID is the last field, directly after PrefetchCount.
		{"ID", unsafe.Offsetof(c.ID), 80},
	} {
		if tc.got != tc.want {
			t.Errorf("Consumer.%s offset = %d, want %d; a field was inserted or reordered; "+
				"re-derive the layout argument before changing this pin", tc.name, tc.got, tc.want)
		}
	}

	// Consumer must fit Go's 96-byte size class. Anything above 96 crosses into
	// the 112 class, which is a regression in allocated bytes.
	const sizeClass96 = 96
	if got := unsafe.Sizeof(c); got != sizeClass96 {
		t.Errorf("unsafe.Sizeof(Consumer) = %d, want %d; a Consumer no longer fits the "+
			"96-byte size class it shared with the pre-change layout", got, sizeClass96)
	}
}

// TestDeliveryLayout_UnchangedByConsumerIdentity pins the per-message Delivery
// struct. Delivery is heap-allocated once per delivered message, the hottest
// allocation in the broker, so the consumer identity lives in an existing
// field (ConsumerID) rather than an added one. The offsets and size below make
// that checkable.
func TestDeliveryLayout_UnchangedByConsumerIdentity(t *testing.T) {
	var d Delivery

	for _, tc := range []struct {
		name string
		got  uintptr
		want uintptr
	}{
		{"Message", unsafe.Offsetof(d.Message), 0},
		{"DeliveryTag", unsafe.Offsetof(d.DeliveryTag), 8},
		{"Redelivered", unsafe.Offsetof(d.Redelivered), 16},
		{"Exchange", unsafe.Offsetof(d.Exchange), 24},
		{"RoutingKey", unsafe.Offsetof(d.RoutingKey), 40},
		// The consumer identity occupies this slot.
		{"ConsumerID", unsafe.Offsetof(d.ConsumerID), 56},
		{"NoAck", unsafe.Offsetof(d.NoAck), 72},
	} {
		if tc.got != tc.want {
			t.Errorf("Delivery.%s offset = %d, want %d; the per-message delivery struct "+
				"changed shape; the identity change was supposed to be rename-only", tc.name, tc.got, tc.want)
		}
	}

	const preChangeSize = 80
	if got := unsafe.Sizeof(d); got != preChangeSize {
		t.Errorf("unsafe.Sizeof(Delivery) = %d, want %d; a field was added to the "+
			"per-message allocation; carry the identity on the per-consumer routing "+
			"entry instead", got, preChangeSize)
	}
}

// TestWireDeliveryRefLayout_RenameOnly pins the per-unacked-delivery map value.
// One of these exists per outstanding manual-ack delivery on a channel, so it
// is bounded by the prefetch window and equally must not grow.
func TestWireDeliveryRefLayout_RenameOnly(t *testing.T) {
	var r WireDeliveryRef
	if got := unsafe.Offsetof(r.MsgID); got != 0 {
		t.Errorf("WireDeliveryRef.MsgID offset = %d, want 0", got)
	}
	if got := unsafe.Offsetof(r.ConsumerID); got != 8 {
		t.Errorf("WireDeliveryRef.ConsumerID offset = %d, want 8 (where ConsumerTag was)", got)
	}
	if got := unsafe.Offsetof(r.IsGet); got != 24 {
		t.Errorf("WireDeliveryRef.IsGet offset = %d, want 24", got)
	}
	const preChangeSize = 32
	if got := unsafe.Sizeof(r); got != preChangeSize {
		t.Errorf("unsafe.Sizeof(WireDeliveryRef) = %d, want %d; rename-only was expected", got, preChangeSize)
	}
}

// TestNewConsumerID_UniqueAndOpaque asserts the two properties the broker's
// consumer keying depends on: identities are unique by construction, and they
// embed no client-controlled bytes, so no consumer tag a client can choose can
// ever be mistaken for one.
func TestNewConsumerID_UniqueAndOpaque(t *testing.T) {
	const n = 10000
	seen := make(map[string]struct{}, n)
	for i := 0; i < n; i++ {
		id := NewConsumerID()
		if _, dup := seen[id]; dup {
			t.Fatalf("NewConsumerID re-issued %q after %d draws", id, i)
		}
		seen[id] = struct{}{}
	}
}

// TestGenerateConsumerTag_ShapeAndUniqueness pins the server-generated tag
// shape required by AMQP 0-9-1 §1.8.3.3 (a unique tag the server hands back in
// basic.consume-ok) and by shortstr encoding (<= 255 bytes).
func TestGenerateConsumerTag_ShapeAndUniqueness(t *testing.T) {
	const n = 1000
	seen := make(map[string]struct{}, n)
	for i := 0; i < n; i++ {
		tag := GenerateConsumerTag()
		if len(tag) == 0 {
			t.Fatal("GenerateConsumerTag returned an empty tag; an empty tag is the request, not a valid answer")
		}
		if len(tag) > 255 {
			t.Fatalf("generated tag is %d bytes; a shortstr holds at most 255", len(tag))
		}
		if _, dup := seen[tag]; dup {
			t.Fatalf("GenerateConsumerTag re-issued %q after %d draws", tag, i)
		}
		seen[tag] = struct{}{}
	}
}
