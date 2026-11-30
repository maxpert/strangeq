package clustermqtt

import (
	"fmt"
	"testing"
)

func BenchmarkClaimSession(b *testing.B) {
	m := NewMachine(nil)
	cmds := make([][]byte, 256)
	for i := range cmds {
		raw, err := EncodeCommand(Command{
			Op: OpClaimSession,
			ClaimSession: &ClaimSessionCmd{
				ClientID:        fmt.Sprintf("bench-client-%04d", i),
				OwnerNodeID:     uint64(i%3 + 1),
				CleanSession:    false,
				SessionExpiryNS: 60_000_000_000,
				NowUnixNS:       int64(i + 1),
			},
		})
		if err != nil {
			b.Fatal(err)
		}
		cmds[i] = raw
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = m.Apply(cmds[i&255])
	}
}

func BenchmarkSetRetained(b *testing.B) {
	m := NewMachine(nil)
	payload := make([]byte, 128)
	cmds := make([][]byte, 256)
	for i := range cmds {
		raw, err := EncodeCommand(Command{
			Op: OpSetRetained,
			SetRetained: &SetRetainedCmd{
				Topic:     fmt.Sprintf("sensors/zone-%d/device-%d/temp", i%16, i),
				Payload:   payload,
				QoS:       1,
				NowUnixNS: int64(i + 1),
			},
		})
		if err != nil {
			b.Fatal(err)
		}
		cmds[i] = raw
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = m.Apply(cmds[i&255])
	}
}

func BenchmarkSnapshotRestore(b *testing.B) {
	m := NewMachine(nil)
	payload := make([]byte, 64)
	for i := 0; i < 500; i++ {
		cid := fmt.Sprintf("client-%04d", i)
		raw, err := EncodeCommand(Command{
			Op: OpClaimSession,
			ClaimSession: &ClaimSessionCmd{
				ClientID:        cid,
				OwnerNodeID:     uint64(i%3 + 1),
				CleanSession:    false,
				SessionExpiryNS: 60_000_000_000,
				NowUnixNS:       int64(i + 1),
			},
		})
		if err != nil {
			b.Fatal(err)
		}
		m.Apply(raw)

		subRaw, err := EncodeCommand(Command{
			Op: OpSetSubscription,
			SetSubscription: &SetSubscriptionCmd{
				ClientID:     cid,
				Epoch:        1,
				Subscription: SubscriptionRecord{Filter: fmt.Sprintf("devices/%04d/#", i), QoS: 1},
				NowUnixNS:    int64(i + 1),
			},
		})
		if err != nil {
			b.Fatal(err)
		}
		m.Apply(subRaw)

		retRaw, err := EncodeCommand(Command{
			Op: OpSetRetained,
			SetRetained: &SetRetainedCmd{
				Topic:     fmt.Sprintf("devices/%04d/state", i),
				Payload:   payload,
				QoS:       1,
				NowUnixNS: int64(i + 1),
			},
		})
		if err != nil {
			b.Fatal(err)
		}
		m.Apply(retRaw)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		snap, err := m.Snapshot()
		if err != nil {
			b.Fatal(err)
		}
		dst := NewMachine(nil)
		if err := dst.Restore(snap); err != nil {
			b.Fatal(err)
		}
	}
}
