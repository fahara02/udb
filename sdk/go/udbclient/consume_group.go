package udbclient

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	entityv1 "github.com/fahara02/udb/sdk/go/gen/udb/entity/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

// Consumer groups.
//
// ConsumeGroup is Consume for several instances of one service: each event goes
// to one of them. The broker leases events to a member, keeps every partition
// key with one member at a time, and delivers an event again when its lease ends
// without an acknowledgement.

// ConsumeGroupOptions tune a group member. The zero value is sensible.
type ConsumeGroupOptions struct {
	// Member names this instance for operators (1-120 characters of
	// [A-Za-z0-9_.:-]). The default is the host name, process id and a random
	// suffix.
	Member string
	// MaxEvents is the most events one claim takes (default 100, maximum 1000).
	// They are handled one after another, so a smaller claim leaves more for the
	// other members.
	MaxEvents int
	// Lease is how long the broker waits for a member that stopped before it
	// delivers its events again (default 30s, 1s to 1h, whole seconds). It is
	// renewed while a handler runs.
	Lease time.Duration
	// MaxDeliveryAttempts is how often an event is delivered before the broker
	// dead-letters it (default 5, 2 to 1000). A failing handler and a member that
	// disappeared both count.
	MaxDeliveryAttempts int
	// Backoff is the first delay after a failed call, doubled up to 30s
	// (default 500ms).
	Backoff time.Duration
	// AckTimeout bounds each settlement, including the one at shutdown
	// (default 5s, maximum 30s).
	AckTimeout time.Duration
	// FromEarliest makes a group that does not exist yet replay the retained
	// journal. By default it starts at the journal head, or at the position of a
	// Consume consumer with the same name, pattern and credential.
	FromEarliest bool
	// OnError observes handler failures, failed calls, ended leases and events
	// the broker dead-lettered (optional). It may be called from another
	// goroutine.
	OnError func(err error)
	// Token returns the bearer to use, asked before every claim (optional).
	// Without it the client's own credential is used.
	Token func(ctx context.Context) (string, error)
	// OnBatch handles a BulkUpsert batch summary; see ConsumeOptions.OnBatch.
	OnBatch func(ctx context.Context, batch ConsumedEvent[*structpb.Struct]) error
}

const (
	maxGroupClaim = 1000
	// groupClaimWait is the longest the broker holds a claim open for an event.
	groupClaimWait = 5 * time.Second
	// groupClaimGrace is the time a claim may take beyond its wait.
	groupClaimGrace = 15 * time.Second
)

func normalizeGroupOptions(o ConsumeGroupOptions) ConsumeGroupOptions {
	if strings.TrimSpace(o.Member) == "" {
		o.Member = defaultGroupMember()
	}
	if o.MaxEvents <= 0 {
		o.MaxEvents = 100
	}
	o.MaxEvents = min(o.MaxEvents, maxGroupClaim)
	if o.Lease <= 0 {
		o.Lease = 30 * time.Second
	}
	o.Lease = min(max(o.Lease.Truncate(time.Second), time.Second), time.Hour)
	if o.MaxDeliveryAttempts <= 0 {
		o.MaxDeliveryAttempts = 5
	}
	o.MaxDeliveryAttempts = min(max(o.MaxDeliveryAttempts, 2), maxConsumerAttempts)
	if o.Backoff <= 0 {
		o.Backoff = 500 * time.Millisecond
	}
	o.Backoff = min(o.Backoff, 30*time.Second)
	if o.AckTimeout <= 0 {
		o.AckTimeout = settlementTimeout
	}
	o.AckTimeout = min(o.AckTimeout, 30*time.Second)
	return o
}

func defaultGroupMember() string {
	host, _ := os.Hostname()
	host = strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '.' {
			return r
		}
		return '-'
	}, host)
	if len(host) > 80 {
		host = host[:80]
	}
	var suffix [4]byte
	_, _ = rand.Read(suffix[:])
	return fmt.Sprintf("%s:%d:%s", host, os.Getpid(), hex.EncodeToString(suffix[:]))
}

// ConsumeGroup delivers events on topicPattern to handle, sharing them with every
// other member of group, until ctx ends or the broker refuses the group.
//
// Delivery is at-least-once: handle must be idempotent. Events with the same
// partition key reach one member at a time, in order. An event whose handler
// fails is delivered again after a delay the broker keeps (1s, doubled up to 1
// minute), to any member, and later events of its slot wait for it; after
// MaxDeliveryAttempts it goes to the broker's dead-letter queue. The context
// handle receives ends when the lease was lost, because another member then has
// the event. An envelope newer than this SDK understands stops the member.
//
// When ctx ends, handled events are acknowledged and the rest are given back at
// once.
func ConsumeGroup[T proto.Message](ctx context.Context, u *Udb, group, topicPattern string, handle func(context.Context, ConsumedEvent[T]) error, opts ...ConsumeGroupOptions) error {
	var o ConsumeGroupOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	o = normalizeGroupOptions(o)
	handled := newRecentIDs(4096)
	delay := o.Backoff
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		claimed, err := consumeGroupOnce(ctx, u, group, topicPattern, handle, o, handled)
		if ctx.Err() != nil {
			if err != nil && !errors.Is(err, ctx.Err()) {
				return errors.Join(ctx.Err(), err)
			}
			return ctx.Err()
		}
		var fatal *consumeFatal
		if errors.As(err, &fatal) {
			return fatal.err
		}
		if claimed {
			delay = o.Backoff
		}
		if err == nil {
			continue
		}
		o.report(fmt.Errorf("udb: consumer group %s retrying: %w", group, err))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		delay = min(delay*2, 30*time.Second)
	}
}

func (o ConsumeGroupOptions) report(err error) {
	if o.OnError != nil {
		o.OnError(err)
	}
}

// consumeGroupOnce claims once and settles what it claimed. claimed reports that
// the broker answered the claim.
func consumeGroupOnce[T proto.Message](ctx context.Context, u *Udb, group, topicPattern string, handle func(context.Context, ConsumedEvent[T]) error, o ConsumeGroupOptions, handled *recentIDs) (claimed bool, err error) {
	if o.Token != nil {
		token, err := o.Token(ctx)
		if err != nil {
			return false, fmt.Errorf("udb: consumer group %s token: %w", group, err)
		}
		if strings.TrimSpace(token) == "" {
			return false, fmt.Errorf("udb: consumer group %s token: the token source returned no bearer", group)
		}
		ctx = u.AsUser(ctx, token)
	}
	start := entityv1.CdcConsumerStart_CDC_CONSUMER_START_LATEST
	if o.FromEarliest {
		start = entityv1.CdcConsumerStart_CDC_CONSUMER_START_EARLIEST
	}
	claimCtx, cancelClaim := context.WithTimeout(ctx, groupClaimWait+groupClaimGrace)
	defer cancelClaim()
	claim, err := u.Data.Broker.ClaimCdcEvents(claimCtx, &entityv1.ClaimCdcEventsRequest{
		GroupName:           group,
		MemberName:          o.Member,
		TopicPattern:        topicPattern,
		Start:               start,
		MaxEvents:           uint32(o.MaxEvents),
		LeaseSeconds:        uint32(o.Lease / time.Second),
		MaxDeliveryAttempts: uint32(o.MaxDeliveryAttempts),
		WaitMs:              uint32(groupClaimWait / time.Millisecond),
	})
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return false, consumeAttemptError(fmt.Errorf("udb: consumer group %s claim: %w", group, err))
	}
	if n := claim.GetDeadLetteredEvents(); n > 0 {
		o.report(fmt.Errorf("udb: consumer group %s: %d event(s) dead-lettered after their last lease ended", group, n))
	}
	if n := claim.GetPrunedEvents(); n > 0 {
		o.report(fmt.Errorf("udb: consumer group %s: %d unacknowledged event(s) were removed by journal retention", group, n))
	}
	if len(claim.GetEvents()) == 0 {
		return true, nil
	}

	handlerCtx, stopHandler := context.WithCancel(ctx)
	defer stopHandler()
	// This end is later than the broker's by the reply's travel time; the first
	// renewal corrects it, and the broker decides every settlement.
	batch := &groupBatch{ctx: ctx, u: u, group: group, pattern: topicPattern, lease: claim.GetLeaseId(), o: o, lost: stopHandler, until: time.Now().Add(o.Lease)}
	return true, batch.run(func() error {
		returned := map[int32]bool{}
		for _, item := range claim.GetEvents() {
			event := item.GetEvent()
			id, position := event.GetEventId(), event.GetJournalPosition()
			if returned[item.GetSlot()] {
				continue
			}
			if handlerCtx.Err() != nil || batch.ended() {
				return nil
			}
			if !handled.has(id) {
				deliver, err := delivery(event, handle, ConsumeOptions{MaxAttempts: 1, Backoff: o.Backoff, OnBatch: o.OnBatch})
				if err != nil {
					return &consumeFatal{err: fmt.Errorf("udb: consumer group %s: event %s: %w", group, id, err)}
				}
				if err := deliver(handlerCtx); err != nil {
					if handlerCtx.Err() != nil {
						return nil // Stopped, not failed: the event is given back.
					}
					o.report(fmt.Errorf("event %s delivery %d: %w", id, item.GetDeliveryAttempt(), err))
					returned[item.GetSlot()] = true
					if err := batch.fail(position, consumerFailureReason(err)); err != nil {
						return err
					}
					continue
				}
				// A redelivery after a lost acknowledgement is acknowledged
				// without running the handler again.
				handled.add(id)
			}
			batch.done(position)
		}
		return nil
	})
}

// groupBatch is one claim while its events are handled. Its mutex keeps the
// renewal and the settlements of the handler loop from overlapping.
type groupBatch struct {
	mu      sync.Mutex
	ctx     context.Context
	u       *Udb
	group   string
	pattern string
	lease   string
	o       ConsumeGroupOptions
	// lost ends the running handler.
	lost  func()
	acked []int64
	until time.Time
}

// run handles the batch while renewing its lease, then settles what is left.
func (b *groupBatch) run(work func() error) error {
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(b.o.Lease / 3)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				if err := b.renew(); err != nil {
					b.o.report(fmt.Errorf("udb: consumer group %s renew: %w", b.group, err))
				}
			}
		}
	}()
	err := work()
	close(stop)
	<-stopped
	return errors.Join(err, b.finish())
}

func (b *groupBatch) done(position int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.acked = append(b.acked, position)
}

// ended reports that the lease ran out without a renewal the broker confirmed.
func (b *groupBatch) ended() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return !time.Now().Before(b.until)
}

func (b *groupBatch) renew() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	sent := time.Now()
	held, err := b.settle(&entityv1.SettleCdcEventsRequest{RenewLeaseSeconds: uint32(b.o.Lease / time.Second)})
	switch {
	case err != nil:
		if !time.Now().Before(b.until) {
			b.lost()
		}
		return err
	case held:
		b.until = sent.Add(b.o.Lease)
	default:
		b.until = time.Time{}
		b.lost()
	}
	return nil
}

// fail returns the event's slot to the broker now, so its retry delay starts and
// another member can take the slot's other keys.
func (b *groupBatch) fail(position int64, reason string) error {
	return b.settleUntilEnd(&entityv1.SettleCdcEventsRequest{
		Failures: []*entityv1.CdcEventFailure{{JournalPosition: position, Reason: reason}},
	})
}

// finish acknowledges what is handled and gives everything else back.
func (b *groupBatch) finish() error {
	return b.settleUntilEnd(&entityv1.SettleCdcEventsRequest{Release: true})
}

// settleUntilEnd retries a settlement while the lease lasts: after that the
// broker delivers the events again anyway. A stopping member tries once.
func (b *groupBatch) settleUntilEnd(request *entityv1.SettleCdcEventsRequest) error {
	delay := b.o.Backoff
	for {
		b.mu.Lock()
		_, err := b.settle(request)
		left := time.Until(b.until)
		b.mu.Unlock()
		if err == nil {
			return nil
		}
		var fatal *consumeFatal
		if errors.As(err, &fatal) || b.ctx.Err() != nil || left <= delay {
			return err
		}
		b.o.report(err)
		select {
		case <-b.ctx.Done():
		case <-time.After(delay):
		}
		delay = min(delay*2, 30*time.Second)
	}
}

// settle sends request with every unsent acknowledgement. The caller holds mu.
// It outlives a cancelled member for one bounded call.
func (b *groupBatch) settle(request *entityv1.SettleCdcEventsRequest) (held bool, err error) {
	request.GroupName, request.TopicPattern, request.LeaseId = b.group, b.pattern, b.lease
	request.AckedPositions = b.acked
	ctx, cancel := context.WithTimeout(context.WithoutCancel(b.ctx), b.o.AckTimeout)
	defer cancel()
	reply, err := b.u.Data.Broker.SettleCdcEvents(ctx, request)
	if err != nil {
		return false, consumeAttemptError(fmt.Errorf("udb: consumer group %s settle: %w", b.group, err))
	}
	b.acked = nil
	if n := len(reply.GetRejectedPositions()); n > 0 {
		b.o.report(fmt.Errorf("udb: consumer group %s: %d event(s) were settled after their lease ended or twice; they may be delivered again", b.group, n))
	}
	if n := reply.GetDeadLetteredEvents(); n > 0 {
		b.o.report(fmt.Errorf("udb: consumer group %s: %d event(s) dead-lettered after their last delivery failed", b.group, n))
	}
	if n := reply.GetPrunedEvents(); n > 0 {
		b.o.report(fmt.Errorf("udb: consumer group %s: %d failed event(s) were removed by journal retention before they could be dead-lettered", b.group, n))
	}
	return reply.GetLeaseHeld(), nil
}
