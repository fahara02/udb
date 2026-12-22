package udbclient

import (
	"context"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	authnv1 "github.com/fahara02/udb/sdk/go/gen/udb/core/authn/entity/v1"
	entityv1 "github.com/fahara02/udb/sdk/go/gen/udb/entity/v1"
	eventsv1 "github.com/fahara02/udb/sdk/go/gen/udb/events/v1"
	servicesv1 "github.com/fahara02/udb/sdk/go/gen/udb/services/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

// feedStream answers one connection: headers unless it was refused, then its
// envelopes, then its closing error.
type feedStream struct {
	grpc.ServerStreamingClient[eventsv1.CDCEnvelope]
	ctx    context.Context
	queue  []*eventsv1.CDCEnvelope
	closed error
}

func (s *feedStream) Header() (metadata.MD, error) {
	if len(s.queue) == 0 && s.closed != nil {
		return nil, nil // a trailers-only refusal
	}
	return metadata.MD{}, nil
}

func (s *feedStream) Recv() (*eventsv1.CDCEnvelope, error) {
	if len(s.queue) > 0 {
		next := s.queue[0]
		s.queue = s.queue[1:]
		return next, nil
	}
	if s.closed != nil {
		return nil, s.closed
	}
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

type feedBroker struct {
	servicesv1.DataBrokerClient
	connections []*feedStream
	requests    []*entityv1.CDCSubscriptionRequest
	bearers     []string
	settled     int
}

func (b *feedBroker) PublishCDC(ctx context.Context, req *entityv1.CDCSubscriptionRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[eventsv1.CDCEnvelope], error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	b.bearers = append(b.bearers, strings.Join(md.Get("authorization"), ","))
	b.requests = append(b.requests, req)
	next := b.connections[0]
	b.connections = b.connections[1:]
	next.ctx = ctx
	return next, nil
}

func (b *feedBroker) AckCdcEvents(context.Context, *entityv1.AckCdcEventsRequest, ...grpc.CallOption) (*entityv1.AckCdcEventsResponse, error) {
	b.settled++
	return &entityv1.AckCdcEventsResponse{}, nil
}

func (b *feedBroker) NackCdcEvents(context.Context, *entityv1.NackCdcEventsRequest, ...grpc.CallOption) (*entityv1.AckCdcEventsResponse, error) {
	b.settled++
	return &entityv1.AckCdcEventsResponse{}, nil
}

func TestEphemeralConsumerDrivesALiveFeedAcrossAReconnect(t *testing.T) {
	marker := progressMarker("m1", 10)
	broker := &feedBroker{connections: []*feedStream{
		{queue: append([]*eventsv1.CDCEnvelope{marker}, consumerFixture("a")...), closed: status.Error(codes.Unauthenticated, "expired")},
		{closed: status.Error(codes.Unavailable, "refused")},
		{queue: append([]*eventsv1.CDCEnvelope{progressMarker("m2", 20)}, consumerFixture("b")...)},
	}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var log []string
	tokens := 0
	err := Consume(ctx, &Udb{Data: &Client{Broker: broker}}, "", "topic",
		func(_ context.Context, event ConsumedEvent[*structpb.Struct]) error {
			log = append(log, "event "+event.ID)
			if event.ID == "b" {
				cancel()
			}
			return nil
		}, ConsumeOptions{
			Ephemeral: true, Backoff: time.Millisecond,
			OnConnected: func() { log = append(log, "connected") },
			OnCaughtUp:  func() { log = append(log, "caught up") },
			OnError:     func(error) { log = append(log, "down") },
			Token: func(context.Context) (string, error) {
				tokens++
				return "token-" + string(rune('0'+tokens)), nil
			},
		})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("consume: %v", err)
	}
	want := []string{"connected", "caught up", "event a", "down", "down", "connected", "caught up", "event b"}
	if !reflect.DeepEqual(log, want) {
		t.Fatalf("feed: got %v want %v", log, want)
	}
	if want := []string{"Bearer token-1", "Bearer token-2", "Bearer token-3"}; !reflect.DeepEqual(broker.bearers, want) {
		t.Fatalf("each connection asks for a fresh bearer: %v", broker.bearers)
	}
	for i, position := range []string{"", "a", "a"} {
		if req := broker.requests[i]; req.GetConsumerName() != "" || req.GetSinceEventId() != position {
			t.Fatalf("connection %d: name %q since %q", i, req.GetConsumerName(), req.GetSinceEventId())
		}
	}
	if broker.settled != 0 {
		t.Fatalf("an ephemeral consumer stores nothing, settled %d", broker.settled)
	}
}

func TestEphemeralConsumerStopsOnAPoisonEvent(t *testing.T) {
	broker := &feedBroker{connections: []*feedStream{{queue: consumerFixture("bad"), closed: io.EOF}}}
	err := Consume(context.Background(), &Udb{Data: &Client{Broker: broker}}, "feed", "topic",
		func(context.Context, ConsumedEvent[*structpb.Struct]) error { return errors.New("cannot apply") },
		ConsumeOptions{Ephemeral: true, MaxAttempts: 2, Backoff: time.Millisecond})
	if err == nil || !strings.Contains(err.Error(), "gave up on event bad") || broker.settled != 0 {
		t.Fatalf("err %v settled %d", err, broker.settled)
	}
	err = Consume(context.Background(), &Udb{Data: &Client{Broker: broker}}, "feed", "topic",
		func(context.Context, ConsumedEvent[*structpb.Struct]) error { return nil },
		ConsumeOptions{Ephemeral: true, FromEarliest: true})
	if err == nil {
		t.Fatal("Ephemeral with FromEarliest must be refused")
	}
}

func TestTypedConsumerNeverReadsABatchSummaryAsAnEmptyRow(t *testing.T) {
	batch := &eventsv1.CDCEnvelope{EventId: "b1", Topic: "users", PartitionKey: "load/000001",
		PayloadJson: `{"envelope_version":2,"operation":"bulk_upsert","payload":{"batch_id":"load/000001","row_count":3}}`}
	run := func(o ConsumeOptions) error {
		o.Backoff = time.Millisecond
		broker := &feedBroker{connections: []*feedStream{{queue: []*eventsv1.CDCEnvelope{batch}, closed: status.Error(codes.NotFound, "done")}}}
		return Consume(context.Background(), &Udb{Data: &Client{Broker: broker}}, "feed", "users",
			func(context.Context, ConsumedEvent[*authnv1.User]) error {
				t.Fatal("a batch summary reached the row handler")
				return nil
			}, o)
	}
	if err := run(ConsumeOptions{}); !errors.Is(err, errBulkBatch) {
		t.Fatalf("without OnBatch the consumer must stop: %v", err)
	}
	rows := 0.0
	err := run(ConsumeOptions{OnBatch: func(_ context.Context, b ConsumedEvent[*structpb.Struct]) error {
		rows = b.Payload.AsMap()["row_count"].(float64)
		return nil
	}})
	if status.Code(err) != codes.NotFound && !strings.Contains(err.Error(), "done") || rows != 3 {
		t.Fatalf("OnBatch: %v rows %v", err, rows)
	}
}
