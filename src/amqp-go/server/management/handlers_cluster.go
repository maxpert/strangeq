package management

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusteradmin"
)

// ClusterOps is an optional interface implemented by cluster observers that
// support rolling-upgrade preflight planning and membership/drain operations.
type ClusterOps interface {
	PlanOperation(context.Context, cluster.PlanRequest) (cluster.PlanResponse, error)
	ExecuteOperation(context.Context, cluster.ExecRequest) (cluster.OperationResult, error)
}

func (s *Server) clusterOps() ClusterOps {
	if ops, ok := s.opts.Cluster.(ClusterOps); ok {
		return ops
	}
	return nil
}

func (s *Server) canManageClusterOps(p *Principal) bool {
	return p != nil && p.Authenticated && !p.Unauthenticated && p.Has(capManageUsers)
}

func (s *Server) canControlCluster(p *Principal) bool {
	return s.opts.ClusterControl != nil && p != nil && p.Authenticated && !p.Unauthenticated && p.Has(capManageUsers)
}

func (s *Server) hCluster(w http.ResponseWriter, r *http.Request) {
	observer := s.opts.Cluster
	if s.opts.ClusterView != nil && r.URL.Query().Get("view") != "local" {
		observer = s.opts.ClusterView
	}
	status, err := observer.Observe(r.Context())
	if err != nil {
		s.writeAPIError(w, r, clusterAPIError(err))
		return
	}
	status.CanControl = s.canControlCluster(principalFrom(r))
	s.writeJSON(w, r, http.StatusOK, status)
}

func (s *Server) hClusterNodeRunning(running bool) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.canControlCluster(principalFrom(r)) {
			s.sink.ManagementCapabilityDenied(capManageUsers)
			s.writeAPIError(w, r, errRefused("cluster node control requires an authenticated administrator"))
			return
		}
		ci := clientFrom(r)
		if !ci.Loopback || ci.BehindProxy {
			s.writeAPIError(w, r, errRefused("cluster node control requires a direct loopback client"))
			return
		}
		id := pathValue(endpointLabel(r), r.URL.EscapedPath(), "id")
		// The controller receives only bounded canonical positive decimal IDs,
		// never shell fragments, aliases, signed numbers, or overflowed IDs.
		if !canonicalClusterNodeID(id) {
			s.writeAPIError(w, r, errBad("node ID must be a canonical positive decimal integer"))
			return
		}
		action := "stop"
		if running {
			action = "start"
		}
		// Record the request through the audit gate before changing the process.
		// The middleware records the final HTTP outcome.
		if ae := s.auditDestructive(r, "cluster_node", id, action+"_requested", http.StatusAccepted); ae != nil {
			s.writeAPIError(w, r, ae)
			return
		}
		if err := s.opts.ClusterControl.SetRunning(r.Context(), id, running); err != nil {
			s.writeAPIError(w, r, clusterAPIError(err))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func canonicalClusterNodeID(id string) bool {
	if len(id) == 0 || len(id) > 20 || id[0] < '1' || id[0] > '9' {
		return false
	}
	for i := 1; i < len(id); i++ {
		if id[i] < '0' || id[i] > '9' {
			return false
		}
	}
	n, err := strconv.ParseUint(id, 10, 64)
	return err == nil && strconv.FormatUint(n, 10) == id
}

func decodeStrictClusterJSON(body []byte, dst any) error {
	if len(bytes.TrimSpace(body)) == 0 {
		return errors.New("request body is required")
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return errors.New("unexpected trailing JSON content")
	}
	return nil
}

// hClusterPlan handles POST /api/strangeq/cluster/plans.
func (s *Server) hClusterPlan(w http.ResponseWriter, r *http.Request) {
	if !s.canManageClusterOps(principalFrom(r)) {
		s.sink.ManagementCapabilityDenied(capManageUsers)
		s.writeAPIError(w, r, errRefused("cluster operations require an authenticated administrator"))
		return
	}
	ops := s.clusterOps()
	if ops == nil {
		s.writeAPIError(w, r, apiErr(http.StatusNotImplemented, errNotImplemented, "cluster operations are not supported by this cluster observer"))
		return
	}
	body, aerr := s.readBodyLimited(r, s.mcfg.Limits.MaxBodyBytes)
	if aerr != nil {
		s.writeAPIError(w, r, aerr)
		return
	}
	var req cluster.PlanRequest
	if err := decodeStrictClusterJSON(body, &req); err != nil {
		s.writeAPIError(w, r, errBad("invalid JSON body: "+err.Error()))
		return
	}
	if !cluster.ValidClusterAction(req.Action) {
		s.writeAPIError(w, r, errBad("unsupported cluster action "+strconv.Quote(req.Action)))
		return
	}
	if req.Action != cluster.ActionBalanceLeaders && !canonicalClusterNodeID(req.NodeID) {
		s.writeAPIError(w, r, errBad("node_id must be a canonical positive decimal integer"))
		return
	}
	plan, err := ops.PlanOperation(r.Context(), req)
	if err != nil {
		s.writeAPIError(w, r, clusterAPIError(err))
		return
	}
	s.writeJSON(w, r, http.StatusOK, plan)
}

// hClusterOperation handles POST /api/strangeq/cluster/operations.
func (s *Server) hClusterOperation(w http.ResponseWriter, r *http.Request) {
	if !s.canManageClusterOps(principalFrom(r)) {
		s.sink.ManagementCapabilityDenied(capManageUsers)
		s.writeAPIError(w, r, errRefused("cluster operations require an authenticated administrator"))
		return
	}
	ops := s.clusterOps()
	if ops == nil {
		s.writeAPIError(w, r, apiErr(http.StatusNotImplemented, errNotImplemented, "cluster operations are not supported by this cluster observer"))
		return
	}
	body, aerr := s.readBodyLimited(r, s.mcfg.Limits.MaxBodyBytes)
	if aerr != nil {
		s.writeAPIError(w, r, aerr)
		return
	}
	var req cluster.ExecRequest
	if err := decodeStrictClusterJSON(body, &req); err != nil {
		s.writeAPIError(w, r, errBad("invalid JSON body: "+err.Error()))
		return
	}
	if !cluster.ValidClusterAction(req.Action) {
		s.writeAPIError(w, r, errBad("unsupported cluster action "+strconv.Quote(req.Action)))
		return
	}
	if req.Action != cluster.ActionBalanceLeaders && !canonicalClusterNodeID(req.NodeID) {
		s.writeAPIError(w, r, errBad("node_id must be a canonical positive decimal integer"))
		return
	}
	if strings.TrimSpace(req.PlanDigest) == "" {
		s.writeAPIError(w, r, errBad("plan_digest is required"))
		return
	}
	target := req.NodeID
	if target == "" {
		target = "cluster"
	}
	if ae := s.auditDestructive(r, "cluster_operation", target, req.Action+"_requested", http.StatusAccepted); ae != nil {
		s.writeAPIError(w, r, ae)
		return
	}
	res, err := ops.ExecuteOperation(r.Context(), req)
	if err != nil {
		apiErr := clusterAPIError(err)
		s.auditMutation(r, "cluster_operation", target, req.Action, apiErr.status)
		s.writeAPIError(w, r, apiErr)
		return
	}
	s.auditMutation(r, "cluster_operation", target, req.Action, http.StatusOK)
	s.writeJSON(w, r, http.StatusOK, res)
}

func clusterAPIError(err error) *apiError {
	switch {
	case errors.Is(err, cluster.ErrInvalidOperation):
		return errBad(err.Error())
	case errors.Is(err, cluster.ErrPlanDigestMismatch):
		return apiErr(http.StatusConflict, errConflict, "cluster plan digest does not match current cluster state; re-plan and retry")
	case errors.Is(err, cluster.ErrPlanBlocked):
		return apiErr(http.StatusConflict, errConflict, err.Error())
	case errors.Is(err, clusteradmin.ErrNodeNotFound):
		return errNotFoundMsg("unknown cluster node")
	case errors.Is(err, clusteradmin.ErrUseAnotherBroker):
		return apiErr(http.StatusConflict, errConflict, "Open another broker’s management URL to stop the broker serving this panel.")
	case errors.Is(err, clusteradmin.ErrStopBlocked):
		return apiErr(http.StatusConflict, errConflict, "Restart any stopped broker and wait for the Raft groups to become ready before stopping a node.")
	case errors.Is(err, clusteradmin.ErrConflict):
		return apiErr(http.StatusConflict, errConflict, "cluster node state change conflicts with its current state")
	case errors.Is(err, clusteradmin.ErrUnavailable), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return apiErr(http.StatusServiceUnavailable, errUnavailable, "cluster inspection or control is unavailable", withHeader("Retry-After", "1"))
	default:
		return apiErr(http.StatusInternalServerError, errInternal, "cluster operation failed")
	}
}

func clusterControlAction(m *route) string {
	if m.method != http.MethodPost {
		return ""
	}
	switch m.pattern {
	case "/api/strangeq/cluster/nodes/{id}/start":
		return "start"
	case "/api/strangeq/cluster/nodes/{id}/stop":
		return "stop"
	default:
		return ""
	}
}
