package udbclient

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	entityv1 "github.com/fahara02/udb/sdk/go/gen/udb/entity/v1"
	eventsv1 "github.com/fahara02/udb/sdk/go/gen/udb/events/v1"
	servicesv1 "github.com/fahara02/udb/sdk/go/gen/udb/services/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/structpb"
)

// These cases are the ones the Python and TypeScript SDKs test.

const groupLease = "00000000-0000-4000-8000-00000000000a"

func groupEvent(position int64, slot int32, attempt uint32) *entityv1.ClaimedCdcEvent {
	return &entityv1.ClaimedCdcEvent{
		Slot:            slot,
		DeliveryAttempt: attempt,
		Event: &eventsv1.CDCEnvelope{
			EventId: fmt.Sprintf("event-%d", position), Topic: "fixture", JournalPosition: position,
			PayloadJson: fmt.Sprintf(`{"envelope_version":2,"event_type":"fixture.event","payload":{"n":%d}}`, position),
		},
	}
}

type claimStep struct {
	events []*entityv1.ClaimedCdcEvent
	err    error
}

// groupBroker answers claims from a script and records every call. A claim past
// the script stops the member.
type groupBroker struct {
	servicesv1.UnimplementedDataBrokerServer
	mu           sync.Mutex
	script       []claimStep
	settleScript []func() (*entityv1.SettleCdcEventsResponse, error)
	claims       []*entityv1.ClaimCdcEventsRequest
	settled      []*entityv1.SettleCdcEventsRequest
	bearers      []string
	stop         context.CancelFunc
}

func (b *groupBroker) ClaimCdcEvents(ctx context.Context, req *entityv1.ClaimCdcEventsRequest) (*entityv1.ClaimCdcEventsResponse, error) {
	if err := grpc.SendHeader(ctx, metadata.Pairs("x-udb-version", SDKVersion)); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.claims = append(b.claims, req)
	md, _ := metadata.FromIncomingContext(ctx)
	b.bearers = append(b.bearers, strings.Join(md.Get("authorization"), ","))
	if len(b.script) == 0 {
		b.stop()
		return &entityv1.ClaimCdcEventsResponse{}, nil
	}
	step := b.script[0]
	b.script = b.script[1:]
	if step.err != nil {
		return nil, step.err
	}
	return &entityv1.ClaimCdcEventsResponse{LeaseId: groupLease, Events: step.events, LeaseSeconds: 30}, nil
}

func (b *groupBroker) SettleCdcEvents(ctx context.Context, req *entityv1.SettleCdcEventsRequest) (*entityv1.SettleCdcEventsResponse, error) {
	if err := grpc.SendHeader(ctx, metadata.Pairs("x-udb-version", SDKVersion)); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.settled = append(b.settled, req)
	if len(b.settleScript) > 0 {
		step := b.settleScript[0]
		b.settleScript = b.settleScript[1:]
		return step()
	}
	return &entityv1.SettleCdcEventsResponse{LeaseHeld: !req.GetRelease()}, nil
}

func (b *groupBroker) acked() []int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	var positions []int64
	for _, request := range b.settled {
		positions = append(positions, request.GetAckedPositions()...)
	}
	return positions
}

type groupRun struct {
	mu     sync.Mutex
	seen   []int64
	errors []string
	err    error
}

// runGroup consumes until the script is used up, the handler calls stop, or the
// member gives up.
func runGroup(t *testing.T, broker *groupBroker, handle func(ctx context.Context, n int64, stop func()) error, o ConsumeGroupOptions) *groupRun {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	servicesv1.RegisterDataBrokerServer(server, broker)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	gen := NewGenerated(nil, Options{Retry: RetryConfig{MaxAttempts: 1}})
	conn, err := grpc.NewClient("passthrough:///consumer-group", append(gen.DialOptions(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	timeout, cancelTimeout := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelTimeout()
	ctx, stop := context.WithCancel(timeout)
	defer stop()
	broker.stop = stop
	run := &groupRun{}
	o.Member, o.Backoff = "m", time.Millisecond
	o.OnError = func(err error) {
		run.mu.Lock()
		defer run.mu.Unlock()
		run.errors = append(run.errors, err.Error())
	}
	run.err = ConsumeGroup(ctx, &Udb{Data: New(conn, Metadata{})}, "g", "fixture",
		func(ctx context.Context, event ConsumedEvent[*structpb.Struct]) error {
			n := int64(event.Payload.GetFields()["n"].GetNumberValue())
			run.seen = append(run.seen, n)
			return handle(ctx, n, stop)
		}, o)
	if timeout.Err() != nil {
		t.Fatal("the member did not stop")
	}
	return run
}

func ok(context.Context, int64, func()) error { return nil }

func (r *groupRun) reported(text string) bool {
	return strings.Contains(strings.Join(r.errors, "\n"), text)
}

func TestConsumeGroupAcknowledgesHandledEventsTogether(t *testing.T) {
	broker := &groupBroker{script: []claimStep{{events: []*entityv1.ClaimedCdcEvent{groupEvent(1, 0, 1), groupEvent(2, 1, 1), groupEvent(3, 0, 1)}}}}
	run := runGroup(t, broker, ok, ConsumeGroupOptions{MaxEvents: 50, FromEarliest: true})
	if !errors.Is(run.err, context.Canceled) || !reflect.DeepEqual(run.seen, []int64{1, 2, 3}) {
		t.Fatalf("handled %v, ended with %v", run.seen, run.err)
	}
	if len(broker.settled) != 1 || !broker.settled[0].GetRelease() || broker.settled[0].GetLeaseId() != groupLease || !reflect.DeepEqual(broker.acked(), []int64{1, 2, 3}) {
		t.Fatalf("one call must settle the claim: %v", broker.settled)
	}
	first := broker.claims[0]
	if first.GetGroupName() != "g" || first.GetMemberName() != "m" || first.GetTopicPattern() != "fixture" ||
		first.GetMaxEvents() != 50 || first.GetLeaseSeconds() != 30 || first.GetMaxDeliveryAttempts() != 5 || first.GetWaitMs() != 5000 ||
		first.GetStart() != entityv1.CdcConsumerStart_CDC_CONSUMER_START_EARLIEST {
		t.Fatalf("claim request: %v", first)
	}
}

func TestConsumeGroupFailureHoldsBackItsSlotOnly(t *testing.T) {
	broker := &groupBroker{script: []claimStep{{events: []*entityv1.ClaimedCdcEvent{groupEvent(1, 0, 1), groupEvent(2, 0, 3), groupEvent(3, 1, 1), groupEvent(4, 0, 1)}}}}
	run := runGroup(t, broker, func(_ context.Context, n int64, _ func()) error {
		if n == 2 {
			return errors.New("poison pill")
		}
		return nil
	}, ConsumeGroupOptions{})
	if !reflect.DeepEqual(run.seen, []int64{1, 2, 3}) {
		t.Fatalf("4 must wait behind 2 in its slot; handled %v", run.seen)
	}
	failure := broker.settled[0]
	if len(failure.GetFailures()) != 1 || failure.GetFailures()[0].GetJournalPosition() != 2 || failure.GetFailures()[0].GetReason() != "poison pill" ||
		!reflect.DeepEqual(failure.GetAckedPositions(), []int64{1}) {
		t.Fatalf("failure settlement: %v", failure)
	}
	if !reflect.DeepEqual(broker.acked(), []int64{1, 3}) || !run.reported("event-2 delivery 3") {
		t.Fatalf("acked %v, reported %v", broker.acked(), run.errors)
	}
}

func TestConsumeGroupStoppedMemberGivesTheRestBack(t *testing.T) {
	broker := &groupBroker{script: []claimStep{{events: []*entityv1.ClaimedCdcEvent{groupEvent(1, 0, 1), groupEvent(2, 0, 1)}}}}
	runGroup(t, broker, func(_ context.Context, _ int64, stop func()) error { stop(); return nil }, ConsumeGroupOptions{})
	if len(broker.claims) != 1 || !reflect.DeepEqual(broker.acked(), []int64{1}) || !broker.settled[len(broker.settled)-1].GetRelease() {
		t.Fatalf("claims %d, settled %v", len(broker.claims), broker.settled)
	}
}

func TestConsumeGroupLostLeaseEndsTheHandler(t *testing.T) {
	broker := &groupBroker{
		script:       []claimStep{{events: []*entityv1.ClaimedCdcEvent{groupEvent(1, 0, 1), groupEvent(2, 0, 1)}}},
		settleScript: []func() (*entityv1.SettleCdcEventsResponse, error){func() (*entityv1.SettleCdcEventsResponse, error) { return &entityv1.SettleCdcEventsResponse{}, nil }},
	}
	run := runGroup(t, broker, func(ctx context.Context, _ int64, _ func()) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
			return errors.New("the handler was not told")
		}
	}, ConsumeGroupOptions{Lease: time.Second})
	if broker.settled[0].GetRenewLeaseSeconds() != 1 || !reflect.DeepEqual(run.seen, []int64{1}) || len(broker.acked()) != 0 {
		t.Fatalf("another member has these events now: handled %v, settled %v", run.seen, broker.settled)
	}
	for _, request := range broker.settled {
		if len(request.GetFailures()) != 0 {
			t.Fatalf("an interrupted handler is not a failure: %v", request)
		}
	}
}

func TestConsumeGroupRetriesALostSettlementWithoutRehandling(t *testing.T) {
	broker := &groupBroker{
		script: []claimStep{{events: []*entityv1.ClaimedCdcEvent{groupEvent(1, 0, 1)}}, {events: []*entityv1.ClaimedCdcEvent{groupEvent(1, 0, 2)}}},
		settleScript: []func() (*entityv1.SettleCdcEventsResponse, error){func() (*entityv1.SettleCdcEventsResponse, error) {
			return nil, status.Error(codes.Unavailable, "lost response")
		}},
	}
	run := runGroup(t, broker, ok, ConsumeGroupOptions{})
	if !reflect.DeepEqual(run.seen, []int64{1}) || !reflect.DeepEqual(broker.acked(), []int64{1, 1, 1}) {
		t.Fatalf("handled %v, acked %v", run.seen, broker.acked())
	}
}

func TestConsumeGroupStopsOnRefusalsAndRetriesTransientErrors(t *testing.T) {
	broker := &groupBroker{script: []claimStep{{err: status.Error(codes.Unavailable, "restarting")}, {events: []*entityv1.ClaimedCdcEvent{groupEvent(1, 0, 1)}}}}
	run := runGroup(t, broker, ok, ConsumeGroupOptions{})
	if !reflect.DeepEqual(broker.acked(), []int64{1}) || !run.reported("retrying") {
		t.Fatalf("acked %v, reported %v", broker.acked(), run.errors)
	}
	run = runGroup(t, &groupBroker{script: []claimStep{{err: status.Error(codes.PermissionDenied, "no grant")}}}, ok, ConsumeGroupOptions{})
	if Inspect(run.err).GRPC != codes.PermissionDenied || errors.Is(run.err, context.Canceled) {
		t.Fatalf("ended with %v", run.err)
	}
}

func TestConsumeGroupStopsOnAnEnvelopeItCannotRead(t *testing.T) {
	newer := groupEvent(2, 0, 1)
	newer.Event.PayloadJson = strings.Replace(newer.Event.PayloadJson, `"envelope_version":2`, `"envelope_version":99`, 1)
	broker := &groupBroker{script: []claimStep{{events: []*entityv1.ClaimedCdcEvent{groupEvent(1, 0, 1), newer}}}}
	run := runGroup(t, broker, ok, ConsumeGroupOptions{})
	if run.err == nil || !strings.Contains(run.err.Error(), "newer than this SDK understands") {
		t.Fatalf("ended with %v", run.err)
	}
	last := broker.settled[len(broker.settled)-1]
	if !reflect.DeepEqual(broker.acked(), []int64{1}) || !last.GetRelease() || len(last.GetFailures()) != 0 {
		t.Fatalf("the unread event must be given back, not failed: %v", broker.settled)
	}
}

func TestConsumeGroupAsksItsTokenSourceBeforeEveryClaim(t *testing.T) {
	tokens := []string{"first", "Bearer second"}
	broker := &groupBroker{script: []claimStep{{events: []*entityv1.ClaimedCdcEvent{groupEvent(1, 0, 1)}}}}
	runGroup(t, broker, ok, ConsumeGroupOptions{Token: func(context.Context) (string, error) {
		token := tokens[0]
		tokens = tokens[1:]
		return token, nil
	}})
	if !reflect.DeepEqual(broker.bearers, []string{"Bearer first", "Bearer second"}) {
		t.Fatalf("bearers %v", broker.bearers)
	}
}

func TestConsumeGroupOptionsAreBounded(t *testing.T) {
	o := normalizeGroupOptions(ConsumeGroupOptions{MaxEvents: 5000, Lease: 9999 * time.Second, MaxDeliveryAttempts: 1})
	if o.MaxEvents != 1000 || o.Lease != time.Hour || o.MaxDeliveryAttempts != 2 {
		t.Fatalf("bounds: %+v", o)
	}
	if !regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,120}$`).MatchString(o.Member) {
		t.Fatalf("default member name %q", o.Member)
	}
}
