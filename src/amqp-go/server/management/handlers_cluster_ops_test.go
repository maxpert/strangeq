package management

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusteradmin"
)

type fakeClusterOpsObserver struct {
	status   clusteradmin.Status
	planFn   func(context.Context, cluster.PlanRequest) (cluster.PlanResponse, error)
	execFn   func(context.Context, cluster.ExecRequest) (cluster.OperationResult, error)
	planReqs []cluster.PlanRequest
	execReqs []cluster.ExecRequest
}

func (f *fakeClusterOpsObserver) Observe(context.Context) (clusteradmin.Status, error) {
	return f.status, nil
}

func (f *fakeClusterOpsObserver) PlanOperation(ctx context.Context, req cluster.PlanRequest) (cluster.PlanResponse, error) {
	f.planReqs = append(f.planReqs, req)
	return f.planFn(ctx, req)
}

func (f *fakeClusterOpsObserver) ExecuteOperation(ctx context.Context, req cluster.ExecRequest) (cluster.OperationResult, error) {
	f.execReqs = append(f.execReqs, req)
	return f.execFn(ctx, req)
}

func newClusterOpsTestEnv(t *testing.T, obs clusteradmin.Observer, admin bool) (*env, *captureSink) {
	t.Helper()
	cfg := baseEnvConfig(t, func(cfg *config.AMQPConfig) {
		cfg.Management.Authentication = config.ManagementAuthenticationBasic
		cfg.Management.Basic.Username = "admin"
		cfg.Management.Basic.PasswordHash = secretHash(t)
		cfg.Management.Basic.Admin = admin
	})
	e := newClusterTestEnv(t, Options{
		Config:  cfg,
		Cluster: obs,
	})
	// Wire the cluster ops handlers on the test server's router directly so
	// middleware (auth, CSRF, capability gate, audit) is exercised end-to-end.
	e.mgmt.router.add(http.MethodPost, "/api/strangeq/cluster/plans", e.mgmt.hClusterPlan)
	e.mgmt.router.add(http.MethodPost, "/api/strangeq/cluster/operations", e.mgmt.hClusterOperation)
	sink := &captureSink{}
	e.mgmt.auditSink = sink
	return e, sink
}

func TestClusterOpsPlanBlockersAndValidation(t *testing.T) {
	obs := &fakeClusterOpsObserver{
		status: clusteradmin.Status{ClusterID: "ops-test"},
		planFn: func(_ context.Context, req cluster.PlanRequest) (cluster.PlanResponse, error) {
			if req.NodeID == "2" {
				return cluster.PlanResponse{
					PlanID:     "plan-blocked00001",
					PlanDigest: "digest-blocked-2",
					Action:     req.Action,
					NodeID:     req.NodeID,
					Epoch:      7,
					Ready:      false,
					Blockers: []cluster.PlanBlocker{
						{Code: cluster.BlockerQuorumRequired, GroupID: "1", Detail: "quorum required"},
					},
					GeneratedAt: time.Now().UTC(),
				}, nil
			}
			return cluster.PlanResponse{
				PlanID:      "plan-ready000001",
				PlanDigest:  "digest-ready-1",
				Action:      req.Action,
				NodeID:      req.NodeID,
				Epoch:       7,
				Ready:       true,
				Blockers:    []cluster.PlanBlocker{},
				GeneratedAt: time.Now().UTC(),
			}, nil
		},
		execFn: func(context.Context, cluster.ExecRequest) (cluster.OperationResult, error) {
			return cluster.OperationResult{}, nil
		},
	}
	e, _ := newClusterOpsTestEnv(t, obs, true)

	// Blocked preflight plan returns 200 with ready=false and machine-readable blockers.
	rec := e.do(http.MethodPost, "/api/strangeq/cluster/plans",
		[]byte(`{"action":"drain_for_upgrade","node_id":"2"}`), basicAuthHeader())
	wantStatus(t, rec, http.StatusOK)
	var blocked cluster.PlanResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &blocked); err != nil {
		t.Fatal(err)
	}
	if blocked.Ready || len(blocked.Blockers) != 1 || blocked.Blockers[0].Code != cluster.BlockerQuorumRequired {
		t.Fatalf("unexpected blocked plan: %+v", blocked)
	}

	// Ready preflight plan returns 200 with ready=true and plan_digest.
	rec = e.do(http.MethodPost, "/api/strangeq/cluster/plans",
		[]byte(`{"action":"drain_for_upgrade","node_id":"1"}`), basicAuthHeader())
	wantStatus(t, rec, http.StatusOK)
	var ready cluster.PlanResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &ready); err != nil {
		t.Fatal(err)
	}
	if !ready.Ready || ready.PlanDigest != "digest-ready-1" || ready.PlanID != "plan-ready000001" {
		t.Fatalf("unexpected ready plan: %+v", ready)
	}

	// JSON and input validation rejections.
	for _, body := range []string{
		``,
		`{invalid`,
		`{"action":"drain_for_upgrade","node_id":"1","extra":true}`,
		`{"action":"unknown_action","node_id":"1"}`,
		`{"action":"drain_for_upgrade","node_id":"0"}`,
		`{"action":"drain_for_upgrade","node_id":"abc"}`,
	} {
		rec := e.do(http.MethodPost, "/api/strangeq/cluster/plans", []byte(body), basicAuthHeader())
		wantStatus(t, rec, http.StatusBadRequest)
	}
}

func TestClusterOpsExecuteDigestValidationDrainUndrainAndAudit(t *testing.T) {
	draining := map[string]bool{}
	obs := &fakeClusterOpsObserver{
		status: clusteradmin.Status{ClusterID: "ops-test"},
		planFn: func(_ context.Context, req cluster.PlanRequest) (cluster.PlanResponse, error) {
			return cluster.PlanResponse{
				PlanID:     "plan-1234567890ab",
				PlanDigest: fmt.Sprintf("digest-%s-%s", req.Action, req.NodeID),
				Action:     req.Action,
				NodeID:     req.NodeID,
				Ready:      true,
				Blockers:   []cluster.PlanBlocker{},
			}, nil
		},
		execFn: func(_ context.Context, req cluster.ExecRequest) (cluster.OperationResult, error) {
			wantDigest := fmt.Sprintf("digest-%s-%s", req.Action, req.NodeID)
			if req.PlanDigest != wantDigest {
				return cluster.OperationResult{}, cluster.ErrPlanDigestMismatch
			}
			switch req.Action {
			case cluster.ActionDrainForUpgrade:
				draining[req.NodeID] = true
				return cluster.OperationResult{
					Action:            req.Action,
					NodeID:            req.NodeID,
					PlanID:            req.PlanID,
					PlanDigest:        req.PlanDigest,
					Status:            "completed",
					Epoch:             8,
					SafeToRestart:     true,
					TransferredGroups: []string{"1", "2"},
					CompletedAt:       time.Now().UTC(),
				}, nil
			case cluster.ActionUndrain:
				delete(draining, req.NodeID)
				return cluster.OperationResult{
					Action:        req.Action,
					NodeID:        req.NodeID,
					PlanID:        req.PlanID,
					PlanDigest:    req.PlanDigest,
					Status:        "completed",
					Epoch:         9,
					SafeToRestart: false,
					CompletedAt:   time.Now().UTC(),
				}, nil
			case cluster.ActionBalanceLeaders:
				return cluster.OperationResult{
					Action:            req.Action,
					PlanID:            req.PlanID,
					PlanDigest:        req.PlanDigest,
					Status:            "completed",
					Epoch:             9,
					TransferredGroups: []string{"1"},
					CompletedAt:       time.Now().UTC(),
				}, nil
			default:
				return cluster.OperationResult{}, cluster.ErrInvalidOperation
			}
		},
	}
	e, sink := newClusterOpsTestEnv(t, obs, true)

	// Missing plan_digest is rejected with 400.
	wantStatus(t, e.do(http.MethodPost, "/api/strangeq/cluster/operations",
		[]byte(`{"action":"drain_for_upgrade","node_id":"1"}`), basicAuthHeader()), http.StatusBadRequest)

	// Mismatched plan_digest is rejected with 409 Conflict.
	wantStatus(t, e.do(http.MethodPost, "/api/strangeq/cluster/operations",
		[]byte(`{"action":"drain_for_upgrade","node_id":"1","plan_digest":"stale-digest"}`), basicAuthHeader()), http.StatusConflict)

	// Valid drain_for_upgrade succeeds with 200 and safe_to_restart=true.
	rec := e.do(http.MethodPost, "/api/strangeq/cluster/operations",
		[]byte(`{"action":"drain_for_upgrade","node_id":"1","plan_id":"plan-1234567890ab","plan_digest":"digest-drain_for_upgrade-1"}`),
		basicAuthHeader())
	wantStatus(t, rec, http.StatusOK)
	var drainRes cluster.OperationResult
	if err := json.Unmarshal(rec.Body.Bytes(), &drainRes); err != nil {
		t.Fatal(err)
	}
	if drainRes.Status != "completed" || !drainRes.SafeToRestart || !draining["1"] {
		t.Fatalf("unexpected drain result: %+v (draining=%v)", drainRes, draining)
	}

	// Valid undrain succeeds and clears draining state.
	rec = e.do(http.MethodPost, "/api/strangeq/cluster/operations",
		[]byte(`{"action":"undrain","node_id":"1","plan_digest":"digest-undrain-1"}`),
		basicAuthHeader())
	wantStatus(t, rec, http.StatusOK)
	if draining["1"] {
		t.Fatal("expected node 1 to be undrained")
	}

	// Valid balance_leaders requires no node_id.
	rec = e.do(http.MethodPost, "/api/strangeq/cluster/operations",
		[]byte(`{"action":"balance_leaders","plan_digest":"digest-balance_leaders-"}`),
		basicAuthHeader())
	wantStatus(t, rec, http.StatusOK)

	// Audit log recorded operations.
	if recs := sink.records(); len(recs) < 4 {
		t.Fatalf("expected audit events for cluster operations, got %d", len(recs))
	}
}

func TestClusterOpsAuthCapabilityAndUnsupportedObserver(t *testing.T) {
	obs := &fakeClusterOpsObserver{
		status: clusteradmin.Status{ClusterID: "ops-auth"},
		planFn: func(context.Context, cluster.PlanRequest) (cluster.PlanResponse, error) {
			return cluster.PlanResponse{Ready: true}, nil
		},
		execFn: func(context.Context, cluster.ExecRequest) (cluster.OperationResult, error) {
			return cluster.OperationResult{Status: "completed"}, nil
		},
	}

	// Unauthenticated request -> 401.
	eAdmin, _ := newClusterOpsTestEnv(t, obs, true)
	wantStatus(t, eAdmin.do(http.MethodPost, "/api/strangeq/cluster/plans",
		[]byte(`{"action":"balance_leaders"}`), nil), http.StatusUnauthorized)
	wantStatus(t, eAdmin.do(http.MethodPost, "/api/strangeq/cluster/operations",
		[]byte(`{"action":"balance_leaders","plan_digest":"d"}`), nil), http.StatusUnauthorized)

	// Non-admin Basic principal -> 403.
	eReadOnly, _ := newClusterOpsTestEnv(t, obs, false)
	wantStatus(t, eReadOnly.do(http.MethodPost, "/api/strangeq/cluster/plans",
		[]byte(`{"action":"balance_leaders"}`), basicAuthHeader()), http.StatusForbidden)
	wantStatus(t, eReadOnly.do(http.MethodPost, "/api/strangeq/cluster/operations",
		[]byte(`{"action":"balance_leaders","plan_digest":"d"}`), basicAuthHeader()), http.StatusForbidden)
	if len(obs.planReqs) != 0 || len(obs.execReqs) != 0 {
		t.Fatal("unauthorized requests must not reach ClusterOps")
	}

	// Cookie-authenticated admin without CSRF header -> 403.
	loginRec := eAdmin.do(http.MethodPost, "/api/strangeq/session",
		[]byte(`{"username":"admin","password":"secret"}`), nil)
	wantStatus(t, loginRec, http.StatusOK)
	var sessionCookie *http.Cookie
	for _, c := range loginRec.Result().Cookies() {
		if c.Name == sessionCookieName {
			sessionCookie = c
		}
	}
	if sessionCookie == nil {
		t.Fatal("missing session cookie")
	}
	wantStatus(t, eAdmin.do(http.MethodPost, "/api/strangeq/cluster/plans",
		[]byte(`{"action":"balance_leaders"}`), map[string]string{"Cookie": sessionCookie.String()}), http.StatusForbidden)

	// Plain Observer without ClusterOps -> 501 Not Implemented.
	plainObs := clusterObserverFunc(func(context.Context) (clusteradmin.Status, error) {
		return clusteradmin.Status{ClusterID: "plain"}, nil
	})
	ePlain, _ := newClusterOpsTestEnv(t, plainObs, true)
	wantStatus(t, ePlain.do(http.MethodPost, "/api/strangeq/cluster/plans",
		[]byte(`{"action":"balance_leaders"}`), basicAuthHeader()), http.StatusNotImplemented)
	wantStatus(t, ePlain.do(http.MethodPost, "/api/strangeq/cluster/operations",
		[]byte(`{"action":"balance_leaders","plan_digest":"d"}`), basicAuthHeader()), http.StatusNotImplemented)
}
