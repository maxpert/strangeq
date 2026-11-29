package management

import (
	"crypto/subtle"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/server"
)

// apiKeyAuthenticator is the optional interface satisfied by authenticators
// that support bearer API key authentication (such as *auth.RaftAuthenticator).
type apiKeyAuthenticator interface {
	AuthenticateAPIKey(token string, nowUnixNS int64) (*interfaces.User, bool)
}

// clientInfo is the effective client of a request.
type clientInfo struct {
	SocketIP    string
	EffectiveIP string
	BehindProxy bool
	Loopback    bool
}

// resolveClient derives the effective client. Only when the socket peer is in
// management.trusted_proxies is the effective client taken from
// X-Forwarded-For (rightmost untrusted hop) or X-Real-IP.
func (s *Server) resolveClient(r *http.Request) clientInfo {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	host = strings.Trim(host, "[]")
	ci := clientInfo{SocketIP: host, EffectiveIP: host}

	if addr, err := netip.ParseAddr(host); err == nil && s.isTrustedProxy(addr) {
		ci.BehindProxy = true
		if eff := s.forwardedClient(r); eff != "" {
			ci.EffectiveIP = eff
		} else {
			// The peer is a trusted proxy that forwarded no client address.
			// Treating the socket peer as the client would let a loopback
			// proxy make every remote peer look loopback (and let a proxy
			// that relays attacker X-Forwarded-For spoof it). Fail closed:
			// the effective client stays unknown, so Loopback is false and
			// the host ACL refuses. See management.trusted_proxies.
			ci.EffectiveIP = ""
		}
	}
	if addr, err := netip.ParseAddr(ci.EffectiveIP); err == nil {
		ci.Loopback = addr.Unmap().IsLoopback()
	}
	return ci
}

func (s *Server) isTrustedProxy(addr netip.Addr) bool {
	addr = addr.Unmap()
	for _, p := range s.trustedProxies {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// forwardedClient walks X-Forwarded-For from the right and returns the first
// hop that is NOT a trusted proxy; the real client.
func (s *Server) forwardedClient(r *http.Request) string {
	xff := r.Header.Get("X-Forwarded-For")
	if xff == "" {
		if real := strings.TrimSpace(r.Header.Get("X-Real-IP")); real != "" {
			if ip, err := netip.ParseAddr(strings.Trim(real, "[]")); err == nil {
				return ip.Unmap().String()
			}
		}
		return ""
	}
	hops := strings.Split(xff, ",")
	for i := len(hops) - 1; i >= 0; i-- {
		h := strings.TrimSpace(hops[i])
		if h == "" {
			continue
		}
		ip, err := netip.ParseAddr(strings.Trim(h, "[]"))
		if err != nil {
			continue
		}
		if !s.isTrustedProxy(ip) {
			return ip.Unmap().String()
		}
	}
	return ""
}

// authMode returns the effective authentication mode ("" → inherit).
func (s *Server) authMode() string {
	m := s.mcfg.Authentication
	if m == "" {
		return "inherit"
	}
	return m
}

// authenticate resolves the request's principal from the session cookie,
// Bearer API key token, or Basic credentials. A missing or invalid credential
// is 401 with a reason that does not distinguish unknown-user from
// wrong-password.
func (s *Server) authenticate(r *http.Request) (*Principal, clientInfo, *apiError) {
	ci := s.resolveClient(r)

	// Session cookie first: it is the browser path and needs no password. The
	// per-principal client restrictions (loopback_only + host ACLs) apply to a
	// replayed cookie exactly as they do to a fresh Basic login:
	// the cookie authenticates the identity, not a network location.
	if p, ok := s.principalFromCookie(r, ci); ok {
		if ae := s.checkPrincipalClient(p, ci); ae != nil {
			return nil, ci, ae
		}
		return p, ci, nil
	}

	if tok, ok := bearerToken(r); ok {
		p, err := s.loginBearer(tok, ci)
		if err != nil {
			return nil, ci, err
		}
		if ae := s.checkPrincipalClient(p, ci); ae != nil {
			return nil, ci, ae
		}
		return p, ci, nil
	}

	if user, pass, ok := r.BasicAuth(); ok {
		p, err := s.login(r, user, pass, ci)
		if err != nil {
			return nil, ci, err
		}
		if ae := s.checkPrincipalClient(p, ci); ae != nil {
			return nil, ci, ae
		}
		return p, ci, nil
	}

	// No credential presented.
	if p := s.unauthenticatedPrincipal(r, ci); p != nil {
		if ae := s.checkPrincipalClient(p, ci); ae != nil {
			return nil, ci, ae
		}
		return p, ci, nil
	}
	return nil, ci, errUnauth("authentication required")
}

// bearerToken extracts the raw token from an `Authorization: Bearer <token>` header.
func bearerToken(r *http.Request) (string, bool) {
	auth := r.Header.Get("Authorization")
	if len(auth) < 7 || !strings.EqualFold(auth[:7], "Bearer ") {
		return "", false
	}
	return strings.TrimSpace(auth[7:]), true
}

// loginBearer authenticates a Bearer API key token via the optional
// apiKeyAuthenticator seam on Options.Authenticator. Returned principals have
// ViaCookie=false so service-to-service API clients bypass cookie CSRF, and
// User=nil so authorization is governed by the key's tag capabilities.
func (s *Server) loginBearer(token string, ci clientInfo) (*Principal, *apiError) {
	if s.authMode() != "inherit" {
		return nil, errUnauth("invalid credentials")
	}
	if s.authFailLimit.exhausted(authFailKey(ci)) {
		s.countLockout()
		s.sink.ManagementAuthFailure("locked_out")
		return nil, s.lockoutError(ci)
	}
	if token == "" || s.opts.Authenticator == nil {
		return nil, errUnauth("invalid credentials")
	}
	aka, ok := s.opts.Authenticator.(apiKeyAuthenticator)
	if !ok {
		return nil, errUnauth("invalid credentials")
	}
	user, valid := aka.AuthenticateAPIKey(token, time.Now().UnixNano())
	if !valid || user == nil {
		return nil, errUnauth("invalid credentials")
	}
	return &Principal{
		Name:          user.Username,
		Tags:          append([]string(nil), user.Tags...),
		Caps:          capabilitiesFor(user.Tags, "", nil),
		Authenticated: true,
	}, nil
}

// principalFromCookie resolves the SQ_SESSION cookie to a Principal. It returns
// a COPY of the session's principal: the session object is shared by every
// request on that session, so mutating it in place (ViaCookie/SessionID/
// Authenticated) would race concurrent cookie requests. Authenticated mirrors
// !Unauthenticated; the guest identity is NOT authenticated, even when it
// arrives via a cookie.
func (s *Server) principalFromCookie(r *http.Request, ci clientInfo) (*Principal, bool) {
	c, err := r.Cookie(sessionCookieName)
	if err != nil || c.Value == "" {
		return nil, false
	}
	sess, ok := s.sessions.get(c.Value)
	if !ok {
		return nil, false
	}
	cp := *sess.principal
	cp.ViaCookie = true
	cp.SessionID = sess.id
	cp.Authenticated = !cp.Unauthenticated
	return &cp, true
}

// unauthenticatedPrincipal returns the loopback-only guest identity when the
// configuration allows unauthenticated access, else nil.
func (s *Server) unauthenticatedPrincipal(r *http.Request, ci clientInfo) *Principal {
	mode := s.authMode()
	switch mode {
	case "none":
		// Validated loopback-only at startup; still require the effective
		// client to be loopback in case of a trusted-proxy rewrite.
		if !ci.Loopback {
			return nil
		}
		return guestPrincipal()
	case "inherit":
		if s.brokerAuthEnabled() {
			return nil
		}
		if !s.mcfg.AllowUnauthenticated || !ci.Loopback {
			return nil
		}
		return guestPrincipal()
	default: // basic
		return nil
	}
}

func guestPrincipal() *Principal {
	return &Principal{
		Name:            "guest",
		Caps:            readTopologyOnly(),
		Authenticated:   false,
		Unauthenticated: true,
	}
}

// login validates a username/password pair against the configured backend for
// the request's effective client.
func (s *Server) login(r *http.Request, username, password string, ci clientInfo) (*Principal, *apiError) {
	// A client already over its failed-login budget is refused before any
	// password work, so a lockout cannot be probed and a correct password
	// does not unlock it.
	if s.authFailLimit.exhausted(authFailKey(ci)) {
		s.countLockout()
		s.sink.ManagementAuthFailure("locked_out")
		return nil, s.lockoutError(ci)
	}
	mode := s.authMode()
	switch mode {
	case "basic":
		return s.loginBasic(username, password)
	case "none":
		// Basic credentials are not a thing in `none` mode; treat as
		// unauthenticated (still subject to the loopback rule).
		if p := s.unauthenticatedPrincipal(r, ci); p != nil {
			return p, nil
		}
		return nil, errUnauth("authentication required")
	default: // inherit
		return s.loginInherit(username, password, ci)
	}
}

func (s *Server) loginBasic(username, password string) (*Principal, *apiError) {
	m := s.mcfg.Basic
	if subtle.ConstantTimeCompare([]byte(username), []byte(m.Username)) != 1 ||
		!s.bcryptMatch(m.PasswordHash, password) {
		return nil, errUnauth("invalid credentials")
	}
	caps := readTopologyOnly()
	if m.Admin {
		caps = capsFromList(administratorCapabilities)
	}
	return &Principal{
		Name:          m.Username,
		Caps:          caps,
		Authenticated: true,
		// No broker *interfaces.User: the resource gate falls back to the
		// capability gate (an admin basic principal holds mutate_topology).
	}, nil
}

func (s *Server) loginInherit(username, password string, ci clientInfo) (*Principal, *apiError) {
	if s.opts.Authenticator == nil {
		return nil, errUnauth("authentication backend unavailable")
	}
	user, err := s.opts.Authenticator.Authenticate(username, password)
	if err != nil || user == nil {
		return nil, errUnauth("invalid credentials")
	}
	p := &Principal{
		Name:          user.Username,
		Tags:          append([]string(nil), user.Tags...),
		Caps:          capabilitiesFor(user.Tags, user.Username, s.adminUsers),
		User:          user,
		Authenticated: true,
	}
	if ae := s.checkPrincipalClient(p, ci); ae != nil {
		return nil, ae
	}
	return p, nil
}

// checkPrincipalClient applies the client restrictions attached to a
// principal: the guest identity is loopback-only, a broker user may
// carry loopback_only, and every principal is subject to the
// security.allowedhosts / blockedhosts ACL. Every path that admits
// a principal calls it: the Basic request path, the session cookie,
// the no-credential guest path, and the
// session-create endpoint, so a cookie minted on loopback cannot
// be replayed from a non-loopback client, and a blocked host is refused on the
// guest and session-create paths too. A built-in principal (p.User == nil)
// still enforces the guest loopback rule and the host ACL.
func (s *Server) checkPrincipalClient(p *Principal, ci clientInfo) *apiError {
	if p == nil {
		return nil
	}
	if p.Unauthenticated && !ci.Loopback {
		return errRefused("user is restricted to loopback connections")
	}
	if p.User != nil {
		p.User.RLock()
		loopbackOnly := p.User.LoopbackOnly
		p.User.RUnlock()
		if loopbackOnly && !ci.Loopback {
			return errRefused("user is restricted to loopback connections")
		}
	}
	return s.checkHostACL(ci)
}

// checkHostACL applies security.allowedhosts / blockedhosts to the effective
// client, exactly as the AMQP handshake does.
func (s *Server) checkHostACL(ci clientInfo) *apiError {
	addr, err := netip.ParseAddr(ci.EffectiveIP)
	if err != nil {
		return errRefused("client address not permitted")
	}
	if !s.blockedHosts.Empty() && s.blockedHosts.Contains(addr) {
		return errRefused("client address blocked by policy")
	}
	if !s.allowedHosts.Empty() && !s.allowedHosts.Contains(addr) {
		return errRefused("client address not in the allowed list")
	}
	return nil
}

// authFailKey is the failed-login budget key for a client: the address for
// IPv4 and the /64 prefix for IPv6, the same grouping the AMQP listener uses.
func authFailKey(ci clientInfo) string {
	if addr, err := netip.ParseAddr(ci.EffectiveIP); err == nil {
		return server.LimiterKey(addr)
	}
	return ci.EffectiveIP
}

// lockoutError is the 429 for a client over its failed-login budget, with
// Retry-After set to the whole seconds left in that client's window.
func (s *Server) lockoutError(ci clientInfo) *apiError {
	return apiErr(http.StatusTooManyRequests, errRateLimited, "too many failed authentication attempts",
		withHeader("Retry-After", strconv.Itoa(s.authFailLimit.retryAfterSeconds(authFailKey(ci)))))
}

// countLockout counts one failed-login lockout refusal in
// amqp_management_rate_limited_total.
func (s *Server) countLockout() {
	s.rateLimitedTotal.Add(1)
	s.sink.ManagementRateLimited()
}

// failureIsRateLimited records a failed authentication for the effective
// client and reports whether the caller is now over budget.
func (s *Server) failureIsRateLimited(ci clientInfo) bool {
	s.sink.ManagementAuthFailure("bad_credentials")
	if s.authFailLimit.allow(authFailKey(ci)) {
		return false
	}
	s.countLockout()
	return true
}

func (s *Server) brokerAuthEnabled() bool {
	return s.opts.Config != nil && s.opts.Config.Security.AuthenticationEnabled
}

// capabilityGate: every /api/* request needs at least
// read_topology. A principal with no tag holds nothing and is refused 403 on
// every request, reads included.
func (s *Server) capabilityGate(p *Principal) *apiError {
	if !p.Has(capReadTopology) {
		s.sink.ManagementCapabilityDenied(capReadTopology)
		return errRefused("principal holds no management capability (a management tag is required)")
	}
	return nil
}

// authorizationDisabledGate: when the broker's authorization
// layer is disabled, a non-loopback effective client is refused regardless of
// the bind address.
func (s *Server) authorizationDisabledGate(ci clientInfo) *apiError {
	if !s.authzEnabled() && !ci.Loopback {
		return errRefused("broker authorization is disabled; non-loopback management clients are refused")
	}
	return nil
}

func (s *Server) authzEnabled() bool {
	return s.opts.Config != nil && s.opts.Config.Security.AuthorizationEnabled
}

// resourceReadGate enforces the rule ("the read/list of an entity in `/` needs
// at least one entry for `/`"): a principal must
// hold a VHostPermissions entry for the requested vhost. This is a
// vhost-EXISTENCE check, deliberately NOT a match against the read regex; that
// regex governs AMQP reads, not the management read gate. Built-in principals
// (basic/none) carry a synthesized full permission for "/". This gate applies
// only to ENTITY routes (see isEntityReadRoute); health/whoami/overview and
// other non-entity endpoints are covered by the capability gate alone.
func (s *Server) resourceReadGate(p *Principal, vhost string) *apiError {
	if p.User == nil {
		return nil
	}
	p.User.RLock()
	defer p.User.RUnlock()
	for i := range p.User.VHostPermissions {
		if p.User.VHostPermissions[i].VHost == vhost {
			return nil
		}
	}
	return errRefused("access to vhost " + vhost + " refused for user " + p.Name)
}

// isEntityReadRoute reports whether the matched route addresses a broker ENTITY
// under a vhost, and therefore must pass resourceReadGate. The
// non-entity surface, health, whoami, overview, nodes, jobs, session, version,
// static UI, is governed by the capability gate alone.
//
// "permissions" belongs here because a permission record names a vhost, so
// listing it is a read of an entity in that vhost. "/api/users" is
// deliberately absent: user records are global, not vhost-scoped, and are
// governed by the manage_users capability alone.
func isEntityReadRoute(m *route) bool {
	if m == nil || len(m.segs) < 2 || m.segs[0] != "api" {
		return false
	}
	switch m.segs[1] {
	case "queues", "exchanges", "bindings", "consumers", "channels", "connections", "vhosts", "definitions", "permissions":
		return true
	}
	return false
}

// entityVHostGuard applies to an entity route that captures a
// {vhost}: only the decoded "/" (the broker's single vhost) is accepted, and
// any other value is 404 "unknown vhost". It runs BEFORE resourceReadGate so an
// unknown vhost is not masked by the 403 the resource gate returns for a
// principal without a permission on that vhost.
func entityVHostGuard(m *route, r *http.Request) *apiError {
	for _, seg := range m.segs {
		if seg == "{vhost}" {
			if requestVhost(r) != "/" {
				return errNotFoundMsg("unknown vhost")
			}
			return nil
		}
	}
	return nil
}

// requestVhost resolves the vhost a request targets: the decoded {vhost} path
// value when the matched route captures one, else the single default vhost
// "/". It is read before dispatch (endpointLabel carries the matched template)
// so every /api/* request can be checked against the principal's vhost
// permissions.
func requestVhost(r *http.Request) string {
	if v := pathValue(endpointLabel(r), r.URL.EscapedPath(), "vhost"); v != "" {
		return v
	}
	return "/"
}

// mutationGates enforces the two gates for a state-changing request: the
// capability gate (must hold read_topology at minimum) plus the
// resource gate below. It returns the first failing apiError.
func (s *Server) mutationGates(p *Principal, action interfaces.OperationAction, rtype interfaces.ResourceType, resource, vhost string) *apiError {
	if p.Unauthenticated {
		if !s.mcfg.AllowUnauthenticatedMutations {
			return errRefused("unauthenticated management mutations are disabled (management.allow_unauthenticated_mutations)")
		}
		return nil
	}
	if p.User != nil && s.opts.Authenticator != nil {
		if !p.Has(capMutate) && !p.Has(capManageUsers) && !p.Has(capCloseOthers) {
			s.sink.ManagementCapabilityDenied(capMutate)
			return errRefused("principal lacks the capability to mutate broker topology")
		}
		op := interfaces.Operation{Action: action, ResourceType: rtype, Resource: resource, VHost: vhost}
		if err := s.opts.Authenticator.Authorize(p.User, op); err != nil {
			return errRefused(mutationRefusal(action, rtype, resource))
		}
		return nil
	}
	// basic / non-broker-auth principals: capability based.
	if !p.Has(capMutate) {
		s.sink.ManagementCapabilityDenied(capMutate)
		return errRefused("principal lacks the capability to mutate broker topology")
	}
	return nil
}

// mutationRefusal names the action and the resource but never says whether the
// resource exists.
func mutationRefusal(action interfaces.OperationAction, rtype interfaces.ResourceType, resource string) string {
	return fmt.Sprintf("access refused for %s on %s %q", action, rtype, resource)
}

// requireCapability returns 403 unless p holds cap.
func (s *Server) requireCapability(p *Principal, cap string) *apiError {
	if !p.Has(cap) {
		s.sink.ManagementCapabilityDenied(cap)
		return errRefused("principal lacks the " + cap + " capability")
	}
	return nil
}

func capsFromList(list []string) map[string]bool {
	out := make(map[string]bool, len(list))
	for _, c := range list {
		out[c] = true
	}
	return out
}
