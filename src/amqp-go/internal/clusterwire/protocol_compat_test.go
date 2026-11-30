package clusterwire

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
)

type statusHandlerFunc struct {
	handlerFunc
	status func(context.Context) ([]byte, error)
}

func (h statusHandlerFunc) PeerStatus(ctx context.Context) ([]byte, error) {
	if h.status == nil {
		return []byte(`{"ok":true}`), nil
	}
	return h.status(ctx)
}

func TestProtocolCompatMixedVersionNNPlusOne(t *testing.T) {
	t.Parallel()
	const (
		verN     uint8 = 166
		verNPlus uint8 = 167
	)
	ctx := context.Background()

	// Peer A is un-upgraded: runs version N, accepts only [N, N].
	clientN, addrN := startPeer(t, Config{
		Listen:          "127.0.0.1:0",
		ClusterID:       testCluster,
		Token:           token(7),
		AllowInsecure:   true,
		ProtocolVersion: verN,
	}, statusHandlerFunc{
		handlerFunc: handlerFunc{
			command: func(_ context.Context, payload []byte) ([]byte, error) {
				return append([]byte("N:"), payload...), nil
			},
		},
		status: func(_ context.Context) ([]byte, error) {
			return []byte(`{"protocol":166}`), nil
		},
	})

	// Peer B is upgraded: runs version N+1, accepts [N, N+1].
	clientNPlus, addrNPlus := startPeer(t, Config{
		Listen:             "127.0.0.1:0",
		ClusterID:          testCluster,
		Token:              token(7),
		AllowInsecure:      true,
		ProtocolVersion:    verNPlus,
		MinProtocolVersion: verN,
		MaxProtocolVersion: verNPlus,
	}, statusHandlerFunc{
		handlerFunc: handlerFunc{
			command: func(_ context.Context, payload []byte) ([]byte, error) {
				return append([]byte("N+1:"), payload...), nil
			},
		},
		status: func(_ context.Context) ([]byte, error) {
			return []byte(`{"protocol":167}`), nil
		},
	})

	// Direction 1: un-upgraded N client -> upgraded N+1 server.
	out, err := clientN.Command(ctx, addrNPlus, []byte("ping"))
	if err != nil || string(out) != "N+1:ping" {
		t.Fatalf("N -> N+1 command: out=%q err=%v", out, err)
	}
	mem, err := clientN.Membership(ctx, addrNPlus, []byte("join"))
	if err != nil || string(mem) != "member: join" {
		t.Fatalf("N -> N+1 membership: out=%q err=%v", mem, err)
	}
	msg := &raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: new(uint64(1)), To: new(uint64(2))}
	if err := clientN.Raft(ctx, addrNPlus, 1, []*raftpb.Message{msg}); err != nil {
		t.Fatalf("N -> N+1 raft: %v", err)
	}
	st, err := clientN.Status(ctx, addrNPlus)
	if err != nil || string(st) != `{"protocol":167}` {
		t.Fatalf("N -> N+1 status: out=%q err=%v", st, err)
	}

	// Direction 2: upgraded N+1 client (accepting [N, N+1]) -> un-upgraded N server.
	out, err = clientNPlus.Command(ctx, addrN, []byte("pong"))
	if err != nil || string(out) != "N:pong" {
		t.Fatalf("N+1 -> N command: out=%q err=%v", out, err)
	}
	st, err = clientNPlus.Status(ctx, addrN)
	if err != nil || string(st) != `{"protocol":166}` {
		t.Fatalf("N+1 -> N status: out=%q err=%v", st, err)
	}
	// Verify the client cached version N for addrN and still speaks N+1 to addrNPlus.
	if got := clientNPlus.protocolFor(addrN); got != verN {
		t.Fatalf("cached protocol for N peer = %d, want %d", got, verN)
	}
	out, err = clientNPlus.Command(ctx, addrNPlus, []byte("self"))
	if err != nil || string(out) != "N+1:self" {
		t.Fatalf("N+1 -> N+1 command: out=%q err=%v", out, err)
	}
	if got := clientNPlus.protocolFor(addrNPlus); got != verNPlus {
		t.Fatalf("cached protocol for N+1 peer = %d, want %d", got, verNPlus)
	}
}

func TestProtocolCompatRejectsOutOfRangeVersions(t *testing.T) {
	t.Parallel()
	const (
		verNMinus2 uint8 = 164
		verN       uint8 = 166
		verNPlus   uint8 = 167
		verNPlus2  uint8 = 168
	)
	ctx := context.Background()
	reached := make(chan struct{}, 1)

	clientNPlus, addrNPlus := startPeer(t, Config{
		Listen:             "127.0.0.1:0",
		ClusterID:          testCluster,
		Token:              token(9),
		AllowInsecure:      true,
		ProtocolVersion:    verNPlus,
		MinProtocolVersion: verN,
		MaxProtocolVersion: verNPlus,
	}, handlerFunc{
		command: func(_ context.Context, payload []byte) ([]byte, error) {
			select {
			case reached <- struct{}{}:
			default:
			}
			return payload, nil
		},
	})

	for _, tc := range []struct {
		name    string
		version uint8
	}{
		{"N-2 below accepted range", verNMinus2},
		{"N+2 above accepted range", verNPlus2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peerClient, err := NewClient(Config{
				ClusterID:       testCluster,
				Token:           token(9),
				AllowInsecure:   true,
				ProtocolVersion: tc.version,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer peerClient.Close()
			if _, err := peerClient.Command(ctx, addrNPlus, []byte("blocked")); err == nil || !strings.Contains(err.Error(), "HTTP status 401") {
				t.Fatalf("version %d -> [N, N+1]: err=%v, want HTTP status 401", tc.version, err)
			}
		})
	}

	// Direction 2: N+1 client -> N-2 server must also fail with 401.
	_, addrNMinus2 := startPeer(t, Config{
		Listen:          "127.0.0.1:0",
		ClusterID:       testCluster,
		Token:           token(9),
		AllowInsecure:   true,
		ProtocolVersion: verNMinus2,
	}, handlerFunc{
		command: func(_ context.Context, payload []byte) ([]byte, error) {
			select {
			case reached <- struct{}{}:
			default:
			}
			return payload, nil
		},
	})
	if _, err := clientNPlus.Command(ctx, addrNMinus2, []byte("blocked")); err == nil || !strings.Contains(err.Error(), "HTTP status 401") {
		t.Fatalf("N+1 -> N-2: err=%v, want HTTP status 401", err)
	}

	select {
	case <-reached:
		t.Fatal("rejected protocol version reached handler")
	default:
	}
}

func TestProtocolCompatRejectsTamperedHeaderAndAcceptsHeaderlessLegacyPeer(t *testing.T) {
	t.Parallel()
	const (
		verN     uint8 = 166
		verNPlus uint8 = 167
	)
	_, addrNPlus := startPeer(t, Config{
		Listen:             "127.0.0.1:0",
		ClusterID:          testCluster,
		Token:              token(11),
		AllowInsecure:      true,
		ProtocolVersion:    verNPlus,
		MinProtocolVersion: verN,
		MaxProtocolVersion: verNPlus,
	}, handlerFunc{})

	clientN, err := NewClient(Config{
		ClusterID:       testCluster,
		Token:           token(11),
		AllowInsecure:   true,
		ProtocolVersion: verN,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer clientN.Close()

	body := []byte("compat")
	target := "http://" + addrNPlus + commandPath

	// 1. Legacy peer that omits X-Strangeq-Protocol header still authenticates.
	req, err := http.NewRequest(http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	auth, err := clientN.auth.signRequest(req, body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Del(headerProtocol)
	res, err := clientN.rpc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	replyBody, err := io.ReadAll(res.Body)
	res.Body.Close()
	if err != nil || res.StatusCode != http.StatusOK || !bytes.Equal(replyBody, body) {
		t.Fatalf("headerless N -> [N, N+1]: status=%d body=%q err=%v", res.StatusCode, replyBody, err)
	}
	if err := clientN.auth.verifyResponse(res.Header, commandPath, auth, replyBody); err != nil {
		t.Fatalf("verify response from N+1 server: %v", err)
	}

	// 2. Tampering X-Strangeq-Protocol from N to N+1 breaks MAC verification.
	tampered, err := http.NewRequest(http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientN.auth.signRequest(tampered, body); err != nil {
		t.Fatal(err)
	}
	tampered.Header.Set(headerProtocol, "167")
	res, err = clientN.rpc.Do(tampered)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("tampered protocol header status=%d, want 401", res.StatusCode)
	}
}

func TestProtocolCompatConfigValidationAndDefaultStrictness(t *testing.T) {
	t.Parallel()
	base := Config{
		Listen:        "127.0.0.1:0",
		ClusterID:     testCluster,
		Token:         token(13),
		AllowInsecure: true,
	}
	for _, tc := range []struct {
		name              string
		proto, minP, maxP uint8
		wantErrSubstr     string
	}{
		{"min > max", 166, 168, 166, "invalid peer protocol version interval"},
		{"proto below min", 165, 166, 167, "outside accepted interval"},
		{"proto above max", 168, 166, 167, "outside accepted interval"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			cfg.ProtocolVersion = tc.proto
			cfg.MinProtocolVersion = tc.minP
			cfg.MaxProtocolVersion = tc.maxP
			if _, err := NewClient(cfg); err == nil || !strings.Contains(err.Error(), tc.wantErrSubstr) {
				t.Fatalf("NewClient(%+v): err=%v, want substring %q", tc, err, tc.wantErrSubstr)
			}
			if _, err := NewServer(cfg, handlerFunc{}); err == nil || !strings.Contains(err.Error(), tc.wantErrSubstr) {
				t.Fatalf("NewServer(%+v): err=%v, want substring %q", tc, err, tc.wantErrSubstr)
			}
		})
	}

	// Default (unset Min/Max) remains strictly [ProtocolVersion, ProtocolVersion].
	strictCfg := base
	strictCfg.ProtocolVersion = 166
	_, addr := startPeer(t, strictCfg, handlerFunc{})
	other, err := NewClient(Config{
		ClusterID:       testCluster,
		Token:           token(13),
		AllowInsecure:   true,
		ProtocolVersion: 167,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, err := other.Command(context.Background(), addr, []byte("x")); err == nil || errors.Is(err, ErrUnsent) || !strings.Contains(err.Error(), "HTTP status 401") {
		t.Fatalf("default strict peer accepted mismatched version: err=%v", err)
	}
}

func TestNormalizeProtocolVersionBounds(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                  string
		current, minimum, max uint8
		wantMinimum, wantMax  uint8
		wantError             string
	}{
		{name: "strict defaults", current: 166, wantMinimum: 166, wantMax: 166},
		{name: "minimum only", current: 166, minimum: 165, wantMinimum: 165, wantMax: 166},
		{name: "maximum only", current: 166, max: 167, wantMinimum: 166, wantMax: 167},
		{name: "explicit range", current: 166, minimum: 165, max: 167, wantMinimum: 165, wantMax: 167},
		{name: "reversed", current: 166, minimum: 167, max: 166, wantError: "invalid peer protocol version interval"},
		{name: "excludes current", current: 166, minimum: 164, max: 165, wantError: "outside accepted interval"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			minimum, maximum, err := NormalizeProtocolVersionBounds(tc.current, tc.minimum, tc.max)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("NormalizeProtocolVersionBounds() error = %v, want substring %q", err, tc.wantError)
				}
				return
			}
			if err != nil || minimum != tc.wantMinimum || maximum != tc.wantMax {
				t.Fatalf("NormalizeProtocolVersionBounds() = (%d, %d, %v), want (%d, %d, nil)", minimum, maximum, err, tc.wantMinimum, tc.wantMax)
			}
		})
	}
}

func TestRaftEpochAuthenticationRejectsIO8CWithOverlappingNumber(t *testing.T) {
	cfg := Config{
		Listen: "127.0.0.1:0", ClusterID: testCluster, Token: token(7), AllowInsecure: true,
		ProtocolVersion: ProtocolVersionBase,
	}
	current, address := startPeer(t, cfg, statusHandlerFunc{})
	if _, err := current.Status(t.Context(), address); err != nil {
		t.Fatalf("current peer: %v", err)
	}

	prior, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(prior.Close)
	secret, err := base64.RawURLEncoding.DecodeString(cfg.Token)
	if err != nil {
		t.Fatal(err)
	}
	scope := hmac.New(sha256.New, secret)
	_, _ = scope.Write([]byte("StrangeQ peer protocol io8c"))
	_, _ = scope.Write([]byte{ProtocolVersionBase})
	prior.auth.keys[0] = scope.Sum(nil)

	if _, err := prior.Status(t.Context(), address); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("old authentication scope using the new protocol number: %v", err)
	}
}
