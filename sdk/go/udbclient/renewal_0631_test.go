package udbclient

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	authnv1 "github.com/fahara02/udb/sdk/go/gen/udb/core/authn/services/v1"
	cachev1 "github.com/fahara02/udb/sdk/go/gen/udb/core/cache/services/v1"
	livequeryv1 "github.com/fahara02/udb/sdk/go/gen/udb/core/livequery/services/v1"
	entityv1 "github.com/fahara02/udb/sdk/go/gen/udb/entity/v1"
	eventsv1 "github.com/fahara02/udb/sdk/go/gen/udb/events/v1"
	servicesv1 "github.com/fahara02/udb/sdk/go/gen/udb/services/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

// revocableBroker accepts only the newest exchanged bearer, on unary calls and
// on streams, and serves a service account whose grant can change.
type revocableBroker struct {
	authnv1.UnimplementedAuthnServiceServer
	cachev1.UnimplementedCacheServiceServer
	livequeryv1.UnimplementedLiveQueryServiceServer

	mu        sync.Mutex
	exchanges int
	current   string
	scopes    []string
	requested [][]string
	sentScope []string
	since     []string
}

func (b *revocableBroker) principal() *authnv1.Principal {
	p := sessionTestPrincipal()
	p.Scopes = slices.Clone(b.scopes)
	return p
}

func (b *revocableBroker) Authenticate(_ context.Context, req *authnv1.AuthnRequest) (*authnv1.AuthnResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.requested = append(b.requested, slices.Clone(req.GetRequestedScopes()))
	for _, scope := range req.GetRequestedScopes() {
		if !slices.Contains(b.scopes, scope) {
			return nil, status.Error(codes.PermissionDenied, "requested API-key scope is not granted to this key")
		}
	}
	b.exchanges++
	b.current = fmt.Sprintf("tok-%d", b.exchanges)
	principal := b.principal()
	if len(req.GetRequestedScopes()) > 0 {
		principal.Scopes = slices.Clone(req.GetRequestedScopes())
	}
	return &authnv1.AuthnResponse{AccessToken: b.current, ExpiresAtUnix: time.Now().Add(time.Hour).Unix(), Principal: proto.Clone(principal).(*authnv1.Principal)}, nil
}

func (b *revocableBroker) check(ctx context.Context) error {
	md, _ := metadata.FromIncomingContext(ctx)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sentScope = md.Get("x-scopes")
	if strings.Join(md.Get("authorization"), ",") != "Bearer "+b.current {
		return status.Error(codes.Unauthenticated, "invalid credential")
	}
	return nil
}

func (b *revocableBroker) revoke() {
	b.mu.Lock()
	b.current = "revoked"
	b.mu.Unlock()
}

func (b *revocableBroker) Increment(ctx context.Context, _ *cachev1.IncrementRequest) (*cachev1.IncrementResponse, error) {
	if err := b.check(ctx); err != nil {
		return nil, err
	}
	return &cachev1.IncrementResponse{Value: 1}, nil
}

type revocableData struct {
	servicesv1.UnimplementedDataBrokerServer
	b *revocableBroker
}

func (d revocableData) PublishCDC(req *entityv1.CDCSubscriptionRequest, stream servicesv1.DataBroker_PublishCDCServer) error {
	b := d.b
	if err := b.check(stream.Context()); err != nil {
		return err
	}
	b.mu.Lock()
	b.since = append(b.since, req.GetSinceEventId())
	b.mu.Unlock()
	id := "e1"
	if req.GetSinceEventId() != "" {
		id = "e2"
	}
	payload := fmt.Sprintf(`{"envelope_version":%d,"event_type":"x","payload":{}}`, EventEnvelopeVersion)
	if err := stream.Send(&eventsv1.CDCEnvelope{EventId: id, Topic: "t", PayloadJson: payload}); err != nil {
		return err
	}
	if id == "e1" {
		b.revoke()
		return status.Error(codes.Unauthenticated, "the session is gone")
	}
	<-stream.Context().Done()
	return nil
}

func (b *revocableBroker) Subscribe(req *livequeryv1.SubscribeRequest, stream livequeryv1.LiveQueryService_SubscribeServer) error {
	if err := b.check(stream.Context()); err != nil {
		return err
	}
	b.mu.Lock()
	b.since = append(b.since, req.GetSinceEventId())
	b.mu.Unlock()
	id := "c1"
	if req.GetSinceEventId() != "" {
		id = "c2"
	}
	if err := stream.Send(&livequeryv1.SubscribeResponse{Payload: &livequeryv1.SubscribeResponse_Change{Change: &livequeryv1.LiveQueryChange{
		EventId: id, Op: livequeryv1.LiveQueryChangeOp_LIVE_QUERY_CHANGE_OP_INSERT, RowJson: `{}`,
	}}}); err != nil {
		return err
	}
	if id == "c1" {
		b.revoke()
		return status.Error(codes.Unauthenticated, "the session is gone")
	}
	<-stream.Context().Done()
	return nil
}

func connectRevocable(t *testing.T, ctx context.Context, b *revocableBroker, requested ...string) *Udb {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	authnv1.RegisterAuthnServiceServer(srv, b)
	cachev1.RegisterCacheServiceServer(srv, b)
	servicesv1.RegisterDataBrokerServer(srv, revocableData{b: b})
	livequeryv1.RegisterLiveQueryServiceServer(srv, b)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	u, err := Connect(ctx, Config{Target: lis.Addr().String(), Credentials: Credentials{APIKey: "svc-key"}, Scopes: requested, Deadline: 2 * time.Second})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = u.Close() })
	return u
}

func TestConsumeRenewsARefusedBearerAndKeepsItsPosition(t *testing.T) {
	b := &revocableBroker{scopes: []string{"data:read"}}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	u := connectRevocable(t, ctx, b)
	run, stop := context.WithCancel(ctx)
	defer stop()
	var seen []string
	err := Consume(run, u, "", "t", func(_ context.Context, e ConsumedEvent[*structpb.Struct]) error {
		seen = append(seen, e.ID)
		if e.ID == "e2" {
			stop()
		}
		return nil
	}, ConsumeOptions{Ephemeral: true, Backoff: 20 * time.Millisecond})
	if !slices.Equal(seen, []string{"e1", "e2"}) {
		t.Fatalf("delivered %v (err %v), want the consumer to renew and continue after e1", seen, err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !slices.Equal(b.since, []string{"", "e1"}) || b.exchanges != 2 {
		t.Fatalf("since=%v exchanges=%d", b.since, b.exchanges)
	}
}

func TestLiveQueryRenewsARefusedBearerAndResumes(t *testing.T) {
	b := &revocableBroker{scopes: []string{"data:read"}}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	u := connectRevocable(t, ctx, b)
	run, stop := context.WithCancel(ctx)
	defer stop()
	var seen []string
	err := LiveQuery(run, u, LiveQueryOptions{Backoff: 20 * time.Millisecond}, func(_ context.Context, e LiveQueryEvent[*structpb.Struct]) error {
		seen = append(seen, e.EventID)
		if e.EventID == "c2" {
			stop()
		}
		return nil
	})
	if !slices.Equal(seen, []string{"c1", "c2"}) {
		t.Fatalf("delivered %v (err %v), want the live query to renew and resume after c1", seen, err)
	}
}

// A removed or added scope is adopted by the running client; the renewal keeps
// asking for what the client was configured with, not for what it had before.
func TestServiceAccountAdoptsChangedScopes(t *testing.T) {
	for _, tc := range []struct {
		name          string
		before, after []string
		requested     []string
	}{
		{"scope removed", []string{"data:read", "data:write"}, []string{"data:read"}, nil},
		{"scope added", []string{"data:read"}, []string{"data:read", "data:write"}, nil},
		{"configured subset", []string{"data:read", "data:write"}, []string{"data:read"}, []string{"data:read"}},
		{"all scopes removed", []string{"data:read"}, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &revocableBroker{scopes: tc.before}
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			u := connectRevocable(t, ctx, b, tc.requested...)
			cache := cachev1.NewCacheServiceClient(u.authConn)
			data := u.Data

			b.mu.Lock()
			b.scopes = tc.after
			b.mu.Unlock()
			b.revoke()
			for i := range 2 {
				// Through a facade context built from the connection-time metadata.
				if _, err := cache.Increment(data.Context(ctx), &cachev1.IncrementRequest{Delta: 1}); err != nil {
					t.Fatalf("call %d after the grant changed: %v", i, err)
				}
			}
			b.mu.Lock()
			sent := strings.Join(b.sentScope, "|")
			b.mu.Unlock()
			if sent != strings.Join(tc.after, ",") {
				t.Fatalf("x-scopes = %q, want %v", sent, tc.after)
			}
			for name, got := range map[string][]string{
				"Meta": u.Meta.Scopes, "Scopes()": u.Scopes(), "Principal": u.Principal().GetScopes(), "Generated": u.Generated.Meta().Scopes,
			} {
				if !slices.Equal(got, tc.after) {
					t.Errorf("%s scopes = %v, want %v", name, got, tc.after)
				}
			}
			if err := u.CredentialErr(); err != nil {
				t.Fatalf("CredentialErr: %v", err)
			}
		})
	}
}

// The home bearer the broker no longer accepts is renewed and the exchange made
// once more.
func TestForTenantRenewsARefusedHomeBearer(t *testing.T) {
	b := &tenantExchangeBroker{ttl: time.Hour}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	home := connectExchangeHome(t, ctx, b)
	b.mu.Lock()
	b.homeBearer = "lost-by-the-broker"
	b.mu.Unlock()
	member, err := home.ForTenant(ctx, exchangeMemberTenant, "")
	if err != nil {
		t.Fatalf("ForTenant with a refused home bearer: %v", err)
	}
	defer member.Close()
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.exchangeMD) != 2 || b.exchanges != 1 {
		t.Fatalf("exchange attempts=%d minted=%d, want one refusal and one repeat", len(b.exchangeMD), b.exchanges)
	}
}

// A password session that lost its session signs in again, is granted a
// different scope set, and carries on with it.
func TestEnterpriseSessionAdoptsChangedScopesAfterRestart(t *testing.T) {
	b := newRestartBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	sess, err := ConnectEnterprise(ctx, EnterpriseConfig{Target: b.addr, Username: "gateway", Password: "secret", Deadline: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	cache := cachev1.NewCacheServiceClient(sess.NativeConn())
	b.stop()
	b.mu.Lock()
	b.principal.Scopes = []string{"data:write"}
	b.mu.Unlock()
	b.start()
	if err := incrementAfterRestart(ctx, cache, sess.NativeContext); err != nil {
		t.Fatalf("after restart with a changed grant: %v", err)
	}
	want := []string{"data:write"}
	sess.mu.Lock()
	principal := sess.Principal
	sess.mu.Unlock()
	if !slices.Equal(sess.Scopes(), want) || !slices.Equal(sess.Meta.Scopes, want) || !slices.Equal(principal.GetScopes(), want) {
		t.Fatalf("scopes=%v meta=%v principal=%v", sess.Scopes(), sess.Meta.Scopes, principal.GetScopes())
	}
}
