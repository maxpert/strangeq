package mqtt

import (
	"bytes"
	"fmt"
	"reflect"
	"sync"
	"testing"
)

func TestRetainedStore_SetGetDeleteAndEmptyPayload(t *testing.T) {
	st := NewRetainedStore()

	st.Set("sensors/temp", RetainedMessage{Payload: []byte("21.5"), QoS: 1})
	msg, ok := st.Get("sensors/temp", 1000)
	if !ok || !bytes.Equal(msg.Payload, []byte("21.5")) || msg.QoS != 1 || msg.Topic != "sensors/temp" {
		t.Fatalf("Get(sensors/temp) = (%+v, %v), want 21.5/QoS1/true", msg, ok)
	}

	// Overwrite updates payload.
	st.Set("sensors/temp", RetainedMessage{Payload: []byte("22.0"), QoS: 2})
	msg, ok = st.Get("sensors/temp", 1000)
	if !ok || !bytes.Equal(msg.Payload, []byte("22.0")) || msg.QoS != 2 {
		t.Fatalf("Get after overwrite = (%+v, %v), want 22.0/QoS2", msg, ok)
	}

	// Empty payload deletes retained message per MQTT §3.3.1.3.
	st.Set("sensors/temp", RetainedMessage{Payload: nil, QoS: 0})
	if _, ok := st.Get("sensors/temp", 1000); ok {
		t.Fatal("expected empty payload Set to delete retained message")
	}
	if st.Len() != 0 {
		t.Fatalf("Len() = %d, want 0", st.Len())
	}

	// Explicit Delete.
	st.Set("a/b/c", RetainedMessage{Payload: []byte("x")})
	if !st.Delete("a/b/c") {
		t.Fatal("Delete(a/b/c) returned false")
	}
	if st.Delete("a/b/c") {
		t.Fatal("second Delete(a/b/c) returned true")
	}
}

func TestRetainedStore_WildcardMatchExpiryAndDollarIsolation(t *testing.T) {
	st := NewRetainedStore()

	const t0 int64 = 1_000_000_000
	st.Set("sensors/r1", RetainedMessage{Payload: []byte("parent"), TimestampUnixNS: t0})
	st.Set("sensors/r1/temp", RetainedMessage{Payload: []byte("20"), TimestampUnixNS: t0})
	st.Set("sensors/r2/temp", RetainedMessage{Payload: []byte("25"), TimestampUnixNS: t0, ExpiresAtUnixNS: t0 + 100})
	st.Set("sensors/r2/hum", RetainedMessage{Payload: []byte("50"), TimestampUnixNS: t0})
	st.Set("$SYS/broker/version", RetainedMessage{Payload: []byte("1.0"), TimestampUnixNS: t0})

	topics := func(msgs []RetainedMessage) []string {
		out := make([]string, len(msgs))
		for i, m := range msgs {
			out[i] = m.Topic
		}
		return out
	}

	// Before expiry: r2/temp is returned.
	gotPlus := topics(st.Match("sensors/+/temp", t0+50))
	if !reflect.DeepEqual(gotPlus, []string{"sensors/r1/temp", "sensors/r2/temp"}) {
		t.Fatalf("Match(sensors/+/temp) before expiry = %v", gotPlus)
	}

	// At/after expiry: r2/temp is filtered out.
	gotPlusExpired := topics(st.Match("sensors/+/temp", t0+100))
	if !reflect.DeepEqual(gotPlusExpired, []string{"sensors/r1/temp"}) {
		t.Fatalf("Match(sensors/+/temp) after expiry = %v", gotPlusExpired)
	}

	// '#' matches parent ("sensors/r1") and descendants ("sensors/r1/temp").
	gotParent := topics(st.Match("sensors/r1/#", t0))
	if !reflect.DeepEqual(gotParent, []string{"sensors/r1", "sensors/r1/temp"}) {
		t.Fatalf("Match(sensors/r1/#) = %v", gotParent)
	}

	// Root '#' must NOT match '$SYS/...' topics.
	gotHash := topics(st.Match("#", t0))
	wantHash := []string{"sensors/r1", "sensors/r1/temp", "sensors/r2/hum", "sensors/r2/temp"}
	if !reflect.DeepEqual(gotHash, wantHash) {
		t.Fatalf("Match(#) = %v, want %v", gotHash, wantHash)
	}

	// Explicit '$SYS/#' DOES match '$SYS/broker/version'.
	gotSys := topics(st.Match("$SYS/#", t0))
	if !reflect.DeepEqual(gotSys, []string{"$SYS/broker/version"}) {
		t.Fatalf("Match($SYS/#) = %v", gotSys)
	}

	// List returns all non-expired entries including $SYS.
	gotList := topics(st.List(t0 + 100))
	wantList := []string{"$SYS/broker/version", "sensors/r1", "sensors/r1/temp", "sensors/r2/hum"}
	if !reflect.DeepEqual(gotList, wantList) {
		t.Fatalf("List(t0+100) = %v, want %v", gotList, wantList)
	}
}

func TestRetainedStore_ConcurrentAccess(t *testing.T) {
	st := NewRetainedStore()
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				topic := fmt.Sprintf("ns/%d/item/%d", id, i%10)
				st.Set(topic, RetainedMessage{Payload: []byte("val"), QoS: 1})
				_ = st.Match(fmt.Sprintf("ns/%d/#", id), 100)
				_ = st.List(100)
				if i%3 == 0 {
					st.Set(topic, RetainedMessage{Payload: nil})
				}
			}
		}(g)
	}
	wg.Wait()
}
