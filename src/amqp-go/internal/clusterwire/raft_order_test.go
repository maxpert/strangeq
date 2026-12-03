package clusterwire

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
)

// An ordered lane's batches overlap on the wire. The server must hand them to
// the handler in sequence order, refuse what can no longer be in order, and
// start over on a new epoch.
func TestRaftOrderedAdmitsInSequence(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var seen []uint64
	cfg := Config{Listen: "127.0.0.1:0", ClusterID: testCluster, Token: token(7), AllowInsecure: true}
	server, err := NewServer(cfg, handlerFunc{raft: func(_ context.Context, _ uint64, batch []*raftpb.Message) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, batch[0].GetIndex())
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := server.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	address := server.Addr().String()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	send := func(ctx context.Context, lane, epoch, seq, mark uint64) error {
		msg := []*raftpb.Message{{Type: raftpb.MsgApp.Enum(), From: new(uint64(1)), To: new(uint64(2)), Index: new(mark)}}
		_, err := client.RaftOrdered(ctx, address, 1, msg, RaftSequence{Lane: lane, Epoch: epoch, Seq: seq})
		return err
	}
	refused := func(err error) bool {
		var status *HTTPStatusError
		return errors.As(err, &status) && status.StatusCode == http.StatusConflict
	}
	handled := func() []uint64 {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(seen)
	}

	if err := send(ctx, 9, 0, 0, 100); err != nil {
		t.Fatal(err)
	}
	// Batches 2 and 3 arrive before batch 1: both park until their turn.
	results := make(chan error, 2)
	for _, seq := range []uint64{2, 3} {
		go func() { results <- send(ctx, 9, 0, seq, 100+seq) }()
		for deadline := time.Now().Add(5 * time.Second); len(server.raftAdmission.slots) != int(seq)-1; {
			if time.Now().After(deadline) {
				t.Fatalf("batch %d never reached the server", seq)
			}
			time.Sleep(time.Millisecond)
		}
	}
	if got := handled(); !slices.Equal(got, []uint64{100}) {
		t.Fatalf("handler saw %v before batch 1 arrived", got)
	}
	if err := send(ctx, 9, 0, 1, 101); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if got := handled(); !slices.Equal(got, []uint64{100, 101, 102, 103}) {
		t.Fatalf("handler order %v, want send order", got)
	}

	if err := send(ctx, 9, 0, 1, 900); !refused(err) {
		t.Fatalf("a batch behind the lane: %v, want a 409", err)
	}
	if err := send(ctx, 77, 0, 3, 901); !refused(err) {
		t.Fatalf("a lane the server never opened, starting past 0: %v, want a 409", err)
	}
	// A batch whose predecessor never arrives waits only as long as its request.
	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	err = send(short, 9, 0, 6, 902)
	stop()
	if err == nil {
		t.Fatal("a batch ahead of a gap was admitted")
	}
	if err := send(ctx, 9, 1, 0, 200); err != nil {
		t.Fatalf("a new epoch must start the lane over: %v", err)
	}
	if err := send(ctx, 9, 0, 4, 903); !refused(err) {
		t.Fatalf("a batch of the epoch before: %v, want a 409", err)
	}
	if err := send(ctx, 9, 1, 1, 201); err != nil {
		t.Fatal(err)
	}
	if got := handled(); !slices.Equal(got, []uint64{100, 101, 102, 103, 200, 201}) {
		t.Fatalf("handler saw %v", got)
	}
}
