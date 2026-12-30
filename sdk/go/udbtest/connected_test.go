package udbtest_test

import (
	"context"
	"testing"
	"time"

	storagev1 "github.com/fahara02/udb/sdk/go/gen/udb/core/storage/entity/v1"
	"github.com/fahara02/udb/sdk/go/udbclient"
	"github.com/fahara02/udb/sdk/go/udbtest"
	"github.com/fahara02/udb/sdk/go/udbtest/conformance"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/structpb"
)

func ignoreEvent(context.Context, udbclient.ConsumedEvent[*structpb.Struct]) error { return nil }

// A refused subscription was never connected, so OnConnected must stay silent.
func TestConsumeDoesNotReportARefusedSubscriptionAsConnected(t *testing.T) {
	fake := udbtest.New(t, &storagev1.File{})
	u := fake.Client(t, conformance.NewID())
	if err := fake.InjectFault(udbtest.Fault{Method: "PublishCDC", Code: codes.FailedPrecondition}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connected := 0
	err := udbclient.Consume(ctx, u, "refused", "orders.*", ignoreEvent, udbclient.ConsumeOptions{OnConnected: func() { connected++ }})
	if err == nil || ctx.Err() != nil {
		t.Fatalf("the refusal must end the consumer, got %v", err)
	}
	if connected != 0 {
		t.Fatalf("OnConnected ran %d time(s) for a refused subscription", connected)
	}
}

// An accepted subscription on a quiet topic is connected before any event.
func TestConsumeReportsConnectedWithoutAnEvent(t *testing.T) {
	fake := udbtest.New(t, &storagev1.File{})
	u := fake.Client(t, conformance.NewID())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connected := false
	_ = udbclient.Consume(ctx, u, "quiet", "orders.*", ignoreEvent, udbclient.ConsumeOptions{OnConnected: func() {
		connected = true
		cancel()
	}})
	if !connected {
		t.Fatal("OnConnected did not run before the first event")
	}
}
