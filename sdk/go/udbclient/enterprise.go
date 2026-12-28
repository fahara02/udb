package udbclient

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	authnv1 "github.com/fahara02/udb/sdk/go/gen/udb/core/authn/services/v1"
	lockv1 "github.com/fahara02/udb/sdk/go/gen/udb/core/lock/services/v1"
	"google.golang.org/grpc"
)

// EnterpriseConfig drives ConnectEnterprise, the one-call production-path setup:
// dial data + auth targets, log in with username/password, verify the bearer,
// adopt the canonical tenant UUID, and carry that bearer on every subsequent
// call. Mirrors examples/ts_enterprise's flow in Go.
type EnterpriseConfig struct {
	Target     string // data-plane target, e.g. "127.0.0.1:50051" (required)
	AuthTarget string // control-plane target, e.g. "127.0.0.1:50061"; defaults to Target
	Username   string // required
	Password   string // required
	// TenantCode is the human tenant code hint used pre-login (e.g. "acme").
	// The verified canonical tenant UUID replaces it after login.
	TenantCode          string
	ProjectID           string
	Purpose             string
	Scopes              []string
	UserID              string
	TLS                 *tls.Config
	Deadline            time.Duration
	Retry               RetryConfig
	StrictServerVersion bool
	OnVersionWarning    func(error)
}

// EnterpriseSession bundles the authenticated Udb with the VERIFIED canonical
// tenant state and the bearer.
//
// Login and background refresh update the connection interceptors, so calls
// through the embedded Udb carry the current bearer. DataContext / NativeContext
// also resolve it on demand and check the session's poison state. Use
// CanonicalTenantID — never the human code — in tenant-scoped records/filters.
type EnterpriseSession struct {
	*Udb
	// CanonicalTenantID is the verified tenant UUID (use this in all filters).
	CanonicalTenantID string
	// CanonicalProjectID is the verified project from the principal.
	CanonicalProjectID string
	// Principal is the verified login principal (for inspection).
	Principal *authnv1.Principal
	// Tenant tracks the code -> canonical-UUID transition + the fail-fast guard.
	Tenant TenantState

	// tm resolves + refreshes the bearer for the session's whole lifetime, instead
	// of freezing the single initial access token (which expires and would drop a
	// long-running service). Composed from the login token in ConnectEnterprise.
	tm *TokenManager
	// mu guards the cached bearer + refresh state against concurrent access.
	mu     sync.Mutex
	bearer string // last-known "Bearer <access-token>", refreshed via tm
	// lastRefreshErr / poisoned are the background refresher's fail-closed state
	// (guarded by mu). poisoned is set only when the stored token is EXPIRED and
	// can no longer be refreshed, so DataContext/NativeContext refuse the call
	// locally instead of sending a dead credential.
	lastRefreshErr error
	poisoned       bool
	// refreshFailures counts consecutive failed background renewals (guarded by
	// mu); it drives the loop's jittered exponential backoff.
	refreshFailures int

	// stopRefresh stops the background bearer refresher; closed once by Close.
	stopRefresh chan struct{}
	stopOnce    sync.Once
	// wakeRefresh makes the background refresher renew now, when the broker
	// refused the bearer before its expiry (buffered, one pending wake).
	wakeRefresh chan struct{}
	// refreshDone observes the owned loop exiting, without altering Close's
	// existing nonblocking connection teardown or waiting on a caller's store.
	refreshDone <-chan struct{}

	// relogin logs in again with the credentials the session connected with.
	// A refresh token that was revoked (or a session the broker no longer has)
	// cannot be refreshed; without this the session kept a dead bearer until
	// the process restarted.
	relogin func(context.Context) (Token, error)
}

// Background bearer-refresher tuning.
const (
	bgRefreshMin     = 1 * time.Second  // floor between attempts (never busy-loop)
	bgRefreshIdle    = 5 * time.Minute  // cadence when the token carries no expiry
	bgRefreshRetry   = 5 * time.Second  // cadence after a store-load error
	bgRefreshTimeout = 30 * time.Second // per-attempt RefreshToken deadline
)

// ConnectEnterprise runs the full enterprise flow in one call and returns a
// session whose canonical tenant is verified and whose bearer is ready to attach
// via DataContext / NativeContext.
func ConnectEnterprise(ctx context.Context, cfg EnterpriseConfig) (*EnterpriseSession, error) {
	if cfg.Target == "" || cfg.Username == "" || cfg.Password == "" {
		return nil, fmt.Errorf("udb: ConnectEnterprise requires Target, Username, and Password")
	}
	if cfg.AuthTarget == "" {
		cfg.AuthTarget = cfg.Target
	}

	tenant := NewTenantState(cfg.TenantCode)
	hint := cfg.TenantCode
	if hint == "" {
		hint = "default"
	}

	u, err := NewUdb(ctx, Config{
		Target:              cfg.Target,
		AuthTarget:          cfg.AuthTarget,
		TenantID:            hint, // pre-login hint; replaced by the canonical UUID below
		ProjectID:           cfg.ProjectID,
		Purpose:             cfg.Purpose,
		Scopes:              cfg.Scopes,
		UserID:              cfg.UserID,
		TLS:                 cfg.TLS,
		Deadline:            cfg.Deadline,
		Retry:               cfg.Retry,
		StrictServerVersion: cfg.StrictServerVersion,
		OnVersionWarning:    cfg.OnVersionWarning,
	})
	if err != nil {
		return nil, err
	}

	adopted, err := loginWithRetry(ctx, renewalBackoffBase, func(ctx context.Context) (*AdoptedLogin, error) {
		return u.LoginAndAdoptTenant(ctx, &authnv1.LoginRequest{
			Username: cfg.Username,
			Password: cfg.Password,
			// UDB-GO-001: transmit the documented pre-login tenant/project selection so
			// the broker can resolve/verify the intended identity. The post-login source
			// of truth is unchanged — only the VERIFIED principal (adopted below) is ever
			// used for tenant/project scope, never these input hints.
			TenantHint:  cfg.TenantCode,
			ProjectHint: cfg.ProjectID,
		})
	})
	if err != nil {
		_ = u.Close()
		return nil, fmt.Errorf("udb: ConnectEnterprise login: %w", err)
	}
	principal := adopted.Principal
	if principal == nil {
		_ = u.Close()
		return nil, fmt.Errorf("udb: ConnectEnterprise: no principal returned")
	}
	if err := tenant.Adopt(principal.GetTenantId()); err != nil {
		_ = u.Close()
		return nil, fmt.Errorf("udb: ConnectEnterprise adopt tenant: %w", err)
	}

	// Seed a TokenManager with the token we just obtained so the session refreshes
	// its bearer for its whole lifetime — a long-running service must not lose UDB
	// access when the initial access token expires. Refresh (RefreshToken RPC) uses
	// the login response's refresh_token + session_id, carried on adopted.Token.
	store := &MemoryTokenStore{}
	if err := store.Save(ctx, adopted.Token); err != nil {
		_ = u.Close()
		return nil, fmt.Errorf("udb: ConnectEnterprise seed token: %w", err)
	}

	sess := &EnterpriseSession{
		Udb:                u,
		CanonicalTenantID:  principal.GetTenantId(),
		CanonicalProjectID: principal.GetProjectId(),
		Principal:          principal,
		Tenant:             tenant,
		tm:                 NewTokenManager(u.Auth, store),
		bearer:             "Bearer " + adopted.Token.AccessToken,
		stopRefresh:        make(chan struct{}),
		wakeRefresh:        make(chan struct{}, 1),
	}
	u.scopesChanged = func(changed *authnv1.Principal) {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		sess.Principal = changed
	}
	identity := u.Meta
	identity.Scopes = append([]string(nil), identity.Scopes...)
	principalBinding := principalCredentialBinding(principal)
	sess.relogin = func(ctx context.Context) (Token, error) {
		again, err := u.loginAndVerify(ctx, &authnv1.LoginRequest{
			Username:    cfg.Username,
			Password:    cfg.Password,
			TenantHint:  cfg.TenantCode,
			ProjectHint: cfg.ProjectID,
		})
		if err != nil {
			return Token{}, err
		}
		if err := principalBinding.validate(again.Principal); err != nil {
			return Token{}, &credentialBindingError{cause: err}
		}
		if err := u.validateRenewalPrincipal(again.Principal, identity); err != nil {
			return Token{}, &credentialBindingError{cause: fmt.Errorf("udb: re-login: %w", err)}
		}
		return again.Token, nil
	}
	sess.tm.recoveryOwner = u.credential
	sess.tm.recover = sess.relogin
	sess.tm.validate = func(ctx context.Context, tok *Token) error {
		who, err := u.Auth.AuthenticateBearer(u.recoveryContext(ctx, credentialAuthenticate), tok.AccessToken)
		if err != nil {
			return err
		}
		if err := principalBinding.validate(who.GetPrincipal()); err != nil {
			return &credentialBindingError{cause: err}
		}
		if err := u.validateRenewalPrincipal(who.GetPrincipal(), identity); err != nil {
			return &credentialBindingError{cause: err}
		}
		if expiry := who.GetExpiresAtUnix(); expiry > 0 {
			tok.ExpiresAt = time.Unix(expiry, 0)
		}
		return nil
	}
	sess.tm.publish = sess.publishBearer
	u.credential.provider.Store(&credentialProvider{
		resolve: sess.currentBearer,
		refusal: sess.credentialError,
		current: sess.Bearer,
		invalidate: func(bearer string) {
			// The broker refused this bearer before its local expiry (a
			// restarted broker that lost the session, a revoked session): the
			// next resolve renews it — refresh, else sign in again.
			// Until it is renewed the session refuses calls locally, and the
			// background refresher retries with backoff, so a credential the
			// broker no longer accepts never turns into a sign-in per call.
			sess.tm.markRejected(strings.TrimPrefix(bearer, "Bearer "))
			select {
			case sess.wakeRefresh <- struct{}{}:
			default:
			}
		},
	})
	// Refresh the bearer proactively in the background so no data-plane call pays
	// the RefreshToken round-trip, and so an unrefreshable (revoked/expired) token
	// fails closed locally. Stopped by Close.
	sess.startRefreshLoop()
	return sess, nil
}

// loginWithRetry makes up to renewalAttempts login attempts, waiting a
// jittered, doubling interval between them, and repeats only a transient
// failure (broker unreachable or restarting, overloaded, reply lost) — the same
// policy as the service-account key exchange. A refused credential is final.
func loginWithRetry(ctx context.Context, base time.Duration, login func(context.Context) (*AdoptedLogin, error)) (*AdoptedLogin, error) {
	var lastErr error
	for attempt := 0; attempt < renewalAttempts; attempt++ {
		if attempt > 0 {
			if sleepContext(ctx, jitteredBackoff(attempt, base, renewalBackoffCap)) != nil {
				return nil, lastErr
			}
		}
		adopted, err := login(ctx)
		if err == nil {
			return adopted, nil
		}
		lastErr = err
		if !transientRenewalError(ctx, err) {
			break
		}
	}
	return nil, lastErr
}

// DataContext carries verified metadata for DataBroker calls. The owned
// transport resolves the current credential at invocation. AsUser keeps its
// selected bearer while the owner's poison and cancellation checks still apply.
func (s *EnterpriseSession) DataContext(ctx context.Context) context.Context {
	if pctx, poisoned := s.poisonedContext(ctx); poisoned {
		return pctx
	}
	if _, delegated := ctx.Value(asUserContextKey{}).(asUserContext); delegated {
		return s.Udb.Data.Context(ctx)
	}
	return s.Udb.Data.Context(ctx)
}

// NativeContext carries verified metadata for native calls. The owned transport
// resolves the credential at invocation; AsUser retains its selected bearer.
func (s *EnterpriseSession) NativeContext(ctx context.Context) context.Context {
	if pctx, poisoned := s.poisonedContext(ctx); poisoned {
		return pctx
	}
	if _, delegated := ctx.Value(asUserContextKey{}).(asUserContext); delegated {
		return s.Udb.Auth.Context(ctx)
	}
	return s.Udb.Auth.Context(ctx)
}

// startRefreshLoop launches the background bearer refresher: it wakes shortly
// before the access token's expiry, refreshes it (sharing the TokenManager's
// single-flight RefreshToken RPC), and keeps the poison state current. A no-op
// when there is no TokenManager. Stopped by Close.
func (s *EnterpriseSession) startRefreshLoop() {
	if s.tm == nil {
		return
	}
	done := make(chan struct{})
	s.refreshDone = done
	go func() {
		defer close(done)
		for {
			timer := time.NewTimer(s.nextRefreshWait())
			select {
			case <-s.stopRefresh:
				timer.Stop()
				return
			case <-timer.C:
			case <-s.wakeRefresh:
				timer.Stop()
			}
			s.backgroundRefresh()
		}
	}()
}

// nextRefreshWait returns how long to sleep before the next refresh attempt: just
// before (expiry - RefreshSkew). Only an already-due attempt is floored so failed
// refreshes never busy-loop; a healthy short-lived token keeps its actual
// boundary. Tokens without expiry use a fixed idle cadence. After consecutive
// failed renewals the wait is at least a jittered exponential backoff (1s
// doubling to 60s), so a broker outage is not retried in lockstep every second.
func (s *EnterpriseSession) nextRefreshWait() time.Duration {
	s.mu.Lock()
	failures := s.refreshFailures
	s.mu.Unlock()
	d := s.scheduledRefreshWait()
	if failures > 0 {
		d = max(d, jitteredBackoff(failures, bgRefreshMin, renewalBackoffCap))
	}
	return d
}

func (s *EnterpriseSession) scheduledRefreshWait() time.Duration {
	tok, err := s.tm.store.Load(context.Background())
	if err != nil {
		return bgRefreshRetry
	}
	if s.tm.isRejected(tok) {
		return bgRefreshMin
	}
	if tok.ExpiresAt.IsZero() {
		return bgRefreshIdle
	}
	d := tok.ExpiresAt.Add(-tok.refreshSkew(s.tm.RefreshSkew)).Sub(s.tm.now())
	if d <= 0 {
		return bgRefreshMin
	}
	return d
}

// backgroundRefresh refreshes the bearer when stale and updates the fail-closed
// state: on success it caches the new bearer and clears any prior failure; on
// failure it records the error and poisons the session ONLY if the stored token
// is actually expired (a transient blip while the token is still valid must not
// fail closed).
func (s *EnterpriseSession) backgroundRefresh() {
	base := context.Background()
	if s.Udb != nil && s.Udb.credential != nil {
		base = s.Udb.credential.ctx
	}
	ctx, cancel := context.WithTimeout(base, bgRefreshTimeout)
	defer cancel()
	refErr := s.tm.RefreshIfNeeded(ctx)

	if refErr == nil {
		refErr = s.publishBearer(ctx)
	}
	s.mu.Lock()
	if refErr != nil {
		s.refreshFailures++
	} else {
		s.refreshFailures = 0
	}
	s.mu.Unlock()
	if refErr != nil {
		s.recordCredentialError(ctx, refErr)
	}
}

// poisonedContext returns an already-cancelled context whose cancel cause is the
// refresh failure when the session is poisoned, so the next RPC fails CLOSED
// locally (never sending a dead bearer) with a clear reason — retrievable via
// context.Cause(ctx) or RefreshErr. Otherwise it returns ctx unchanged.
func (s *EnterpriseSession) poisonedContext(ctx context.Context) (context.Context, bool) {
	s.mu.Lock()
	poisoned := s.poisoned
	cause := s.lastRefreshErr
	s.mu.Unlock()
	if !poisoned {
		return ctx, false
	}
	reason := fmt.Errorf("udb: bearer refresh failed, session not authorized: %w", sessionExpired(cause))
	pctx, cancel := context.WithCancelCause(ctx)
	cancel(reason)
	return pctx, true
}

// RefreshErr returns the most recent background bearer-refresh error, or nil if
// the last refresh succeeded. Useful for health checks and logging.
func (s *EnterpriseSession) RefreshErr() error {
	if s.exchangedSession() != nil {
		return s.Udb.CredentialErr()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastRefreshErr
}

// Close stops the background bearer refresher and closes the underlying
// connections. Safe to call more than once.
func (s *EnterpriseSession) Close() error {
	if s.stopRefresh != nil {
		s.stopOnce.Do(func() { close(s.stopRefresh) })
	}
	return s.Udb.Close()
}

// Bearer is the "Bearer <token>" credential, for callers that build their own
// metadata.
func (s *EnterpriseSession) Bearer() string {
	if exchanged := s.exchangedSession(); exchanged != nil {
		exchanged.mu.Lock()
		defer exchanged.mu.Unlock()
		return exchanged.bearer
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bearer
}

// currentBearer joins the owned renewal flight and publishes its verified store
// snapshot. A failed renewal returns an error without returning the old bearer.
func (s *EnterpriseSession) currentBearer(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", credentialRefusal(err)
	}
	if s.tm == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.bearer == "" {
			return "", fmt.Errorf("udb: session has no bearer")
		}
		return s.bearer, nil
	}
	_, err := s.tm.Token(ctx)
	if err != nil {
		s.recordCredentialError(ctx, err)
		return "", renewalRefusal(ctx, err)
	}
	if err := s.publishBearer(ctx); err != nil {
		s.recordCredentialError(ctx, err)
		return "", renewalRefusal(ctx, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bearer, nil
}

func (s *EnterpriseSession) publishBearer(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	// The store is reloaded under publication ownership; never install the
	// earlier snapshot obtained before waiting for a competing publisher.
	tok, err := s.tm.store.Load(ctx)
	if err != nil {
		return err
	}
	if !tok.Valid(s.tm.now(), 0) {
		return fmt.Errorf("udb: session bearer is empty or expired")
	}
	s.setBearerLocked("Bearer " + tok.AccessToken)
	s.lastRefreshErr, s.poisoned = nil, false
	return nil
}

func (s *EnterpriseSession) recordCredentialError(ctx context.Context, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastRefreshErr = err
	tok, loadErr := s.tm.store.Load(ctx)
	var binding *credentialBindingError
	s.poisoned = errors.As(err, &binding) || loadErr != nil || !tok.Valid(s.tm.now(), 0) || s.tm.isRejected(tok)
}

func (s *EnterpriseSession) credentialError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.poisoned {
		if s.lastRefreshErr == nil {
			return credentialRefusal(sessionExpired(fmt.Errorf("session is not authorized")))
		}
		return credentialRefusal(sessionExpired(s.lastRefreshErr))
	}
	return nil
}

// renewalRefusal is the error a call gets when its credential could not be
// renewed: the caller's own cancellation or deadline as-is, otherwise an
// Unauthenticated error that wraps ErrSessionExpired and the renewal failure.
func renewalRefusal(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return credentialRefusal(err)
	}
	return credentialRefusal(sessionExpired(err))
}

// setBearerLocked caches the refreshed bearer AND propagates it to the embedded
// project's generated client so every bearer consumer stays in lockstep: the
// data context (DataContext), the native context (NativeContext), Bearer(), and
// generated-client escape-hatch calls (s.Generated.InvokeUnary / NewServerStream
// / NewClientStream) all attach the SAME currently-valid access token. Without
// this propagation the generated client would keep the initial static bearer that
// LoginAndAdoptTenant installed and go Unauthenticated once it expired. The
// generated client's SetAuthorization swaps its options atomically, so it is safe
// to call while holding s.mu. Caller MUST hold s.mu.
func (s *EnterpriseSession) setBearerLocked(bearer string) {
	s.bearer = bearer
	if s.Udb != nil && s.Udb.Generated != nil {
		s.Udb.Generated.SetAuthorization(bearer)
	}
}

// ValidateTenant fails fast (naming both values) if recordTenantID differs from
// the verified canonical tenant — call it before a tenant-scoped write.
func (s *EnterpriseSession) ValidateTenant(recordTenantID string) error {
	return s.Tenant.ValidateTenantID(recordTenantID)
}

// NativeConn returns the session-OWNED, authenticated control-plane channel: the
// same *grpc.ClientConn ConnectEnterprise dialed to AuthTarget (or Target when the
// two coincide). It is the supported escape hatch for constructing a generated
// native-service client the typed facades do not yet cover — no redial, no second
// TLS lifecycle — e.g.
//
//	lock := lockv1.NewLockServiceClient(sess.NativeConn())
//	lock.AcquireLock(sess.NativeContext(ctx), &lockv1.AcquireLockRequest{ /* … */ })
//
// The connection is owned by the session: never Dial or Close it yourself — the
// session's Close tears it down. Its dial-time interceptors read the SAME
// GeneratedClient that tenant adoption (SetMeta) and the background bearer
// refresher (SetAuthorization) keep current, so a bare-context call still carries
// the canonical adopted identity and resolves the live bearer, including local
// refusal for a poisoned owner. NativeContext supplies explicit audit metadata.
// The return type mirrors
// GeneratedClient.Conn(): a grpc.ClientConnInterface is all any generated
// NewXxxClient constructor needs.
func (s *EnterpriseSession) NativeConn() grpc.ClientConnInterface {
	return s.Udb.authConn
}

// EnterpriseLockService is a typed LockService facade bound to the session-owned
// control-plane channel (NativeConn). Every call routes through NativeContext, so
// it carries the canonical adopted identity + the freshly-refreshed bearer and
// fails closed locally when the session is poisoned — the same guarantees the
// data/native contexts give. Reach the raw stub via .Raw for any RPC (GetLock/
// ListLocks or future additions) the helpers omit.
type EnterpriseLockService struct {
	Raw lockv1.LockServiceClient
	s   *EnterpriseSession
}

// LockService returns a typed distributed-lock facade on the session-owned
// authenticated control-plane channel. There is no caller-managed dial or close:
// the connection is owned by the session (NativeConn) and torn down by Close, and
// the adopted-identity metadata + bearer refresh are preserved on every call.
func (s *EnterpriseSession) LockService() *EnterpriseLockService {
	return &EnterpriseLockService{Raw: lockv1.NewLockServiceClient(s.NativeConn()), s: s}
}

// Acquire acquires a distributed lock, defaulting the request tenant to the
// verified canonical tenant UUID when the caller left it empty (never overriding
// an explicit value). Returns the monotone fencing token to present on Renew/Release.
func (l *EnterpriseLockService) Acquire(ctx context.Context, req *lockv1.AcquireLockRequest) (*lockv1.AcquireLockResponse, error) {
	if req.GetTenantId() == "" {
		req.TenantId = l.s.CanonicalTenantID
	}
	return l.Raw.AcquireLock(l.s.NativeContext(ctx), req)
}

// Renew extends the lease of a lock the caller holds; the presented fencing token
// must not be stale. Defaults the request tenant to the canonical UUID when empty.
func (l *EnterpriseLockService) Renew(ctx context.Context, req *lockv1.RenewLockRequest) (*lockv1.RenewLockResponse, error) {
	if req.GetTenantId() == "" {
		req.TenantId = l.s.CanonicalTenantID
	}
	return l.Raw.RenewLock(l.s.NativeContext(ctx), req)
}

// Release releases a lock the caller holds; the presented fencing token must not
// be stale. Defaults the request tenant to the canonical UUID when empty.
func (l *EnterpriseLockService) Release(ctx context.Context, req *lockv1.ReleaseLockRequest) (*lockv1.ReleaseLockResponse, error) {
	if req.GetTenantId() == "" {
		req.TenantId = l.s.CanonicalTenantID
	}
	return l.Raw.ReleaseLock(l.s.NativeContext(ctx), req)
}

// Get fetches a single lock by name within the caller's tenant (found=false on a
// miss, not an error). Defaults the request tenant to the canonical UUID when empty.
func (l *EnterpriseLockService) Get(ctx context.Context, req *lockv1.GetLockRequest) (*lockv1.GetLockResponse, error) {
	if req.GetTenantId() == "" {
		req.TenantId = l.s.CanonicalTenantID
	}
	return l.Raw.GetLock(l.s.NativeContext(ctx), req)
}

// List lists the caller tenant's locks (paginated). Defaults the request tenant to
// the canonical UUID when empty.
func (l *EnterpriseLockService) List(ctx context.Context, req *lockv1.ListLocksRequest) (*lockv1.ListLocksResponse, error) {
	if req.GetTenantId() == "" {
		req.TenantId = l.s.CanonicalTenantID
	}
	return l.Raw.ListLocks(l.s.NativeContext(ctx), req)
}
