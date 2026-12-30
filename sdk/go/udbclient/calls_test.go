package udbclient

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"

	webrtcv1 "github.com/fahara02/udb/sdk/go/gen/udb/core/webrtc/services/v1"
	entityv1 "github.com/fahara02/udb/sdk/go/gen/udb/entity/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type callsCase struct {
	Name        string          `json:"name"`
	Path        string          `json:"path"`
	Method      string          `json:"method"`
	ContentType string          `json:"content_type"`
	Body        json.RawMessage `json:"body"`
	Authorize   string          `json:"authorize"`
	RPC         *struct {
		Method  string          `json:"method"`
		Request map[string]any  `json:"request"`
		Answer  json.RawMessage `json:"answer"`
		Error   *struct {
			Code               string `json:"code"`
			PolicyDecisionID   string `json:"policy_decision_id"`
			CapabilityRequired string `json:"capability_required"`
		} `json:"error"`
	} `json:"rpc"`
	Status int            `json:"status"`
	Answer map[string]any `json:"answer"`
}

// callsBroker answers the one RPC of the running case.
type callsBroker struct {
	webrtcv1.UnimplementedPeerServiceServer
	webrtcv1.UnimplementedRoomServiceServer
	current callsCase
	seen    []string
	wrong   string
}

func (b *callsBroker) answer(ctx context.Context, method string, request, answer proto.Message) error {
	b.seen = append(b.seen, method)
	rpc := b.current.RPC
	if rpc == nil || rpc.Method != method {
		return status.Error(codes.Internal, "not the expected call")
	}
	raw, _ := protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}.Marshal(request)
	got := map[string]any{}
	_ = json.Unmarshal(raw, &got)
	for name, want := range rpc.Request {
		if !reflect.DeepEqual(got[name], want) {
			b.wrong += name + " is not as expected: " + string(raw)
		}
	}
	if rpc.Error == nil {
		return protojson.Unmarshal(rpc.Answer, answer)
	}
	detail, _ := proto.Marshal(&entityv1.ErrorDetail{
		PolicyDecisionId: rpc.Error.PolicyDecisionID, CapabilityRequired: rpc.Error.CapabilityRequired,
	})
	_ = grpc.SetTrailer(ctx, metadata.Pairs("udb-error-detail-bin", string(detail)))
	var code codes.Code
	_ = code.UnmarshalJSON([]byte(`"` + rpc.Error.Code + `"`))
	return status.Error(code, "operator words the page must not see")
}

func (b *callsBroker) JoinSession(ctx context.Context, r *webrtcv1.JoinSessionRequest) (*webrtcv1.JoinSessionResponse, error) {
	out := &webrtcv1.JoinSessionResponse{}
	return out, b.answer(ctx, "JoinSession", r, out)
}

func (b *callsBroker) ResumeSession(ctx context.Context, r *webrtcv1.ResumeSessionRequest) (*webrtcv1.ResumeSessionResponse, error) {
	out := &webrtcv1.ResumeSessionResponse{}
	return out, b.answer(ctx, "ResumeSession", r, out)
}

func (b *callsBroker) LeaveSession(ctx context.Context, r *webrtcv1.LeaveSessionRequest) (*webrtcv1.LeaveSessionResponse, error) {
	out := &webrtcv1.LeaveSessionResponse{}
	return out, b.answer(ctx, "LeaveSession", r, out)
}

func (b *callsBroker) ControlCall(ctx context.Context, r *webrtcv1.ControlCallRequest) (*webrtcv1.ControlCallResponse, error) {
	out := &webrtcv1.ControlCallResponse{}
	return out, b.answer(ctx, "ControlCall", r, out)
}

func (b *callsBroker) JoinRoomAsGuest(ctx context.Context, r *webrtcv1.JoinRoomAsGuestRequest) (*webrtcv1.JoinRoomAsGuestResponse, error) {
	out := &webrtcv1.JoinRoomAsGuestResponse{}
	return out, b.answer(ctx, "JoinRoomAsGuest", r, out)
}

func callsAuthorize(kind string) (CallPerson, error) {
	switch kind {
	case "named":
		return CallPerson{DisplayName: "Rina", MetadataJSON: `{"role":"doctor"}`}, nil
	case "waits":
		return CallPerson{Role: "host", PersonID: "u1", NeedsAdmission: true}, nil
	case "forbid":
		return CallPerson{}, ErrCallForbidden
	case "unauthenticated":
		return CallPerson{}, ErrCallUnauthenticated
	case "custom":
		return CallPerson{}, &CallRefusal{Code: "PAY_FIRST", Message: "The invoice is open", Status: 402}
	case "crash":
		return CallPerson{}, errors.New("the database is on fire")
	}
	return CallPerson{}, nil
}

func TestCallsHandlerCases(t *testing.T) {
	raw, err := os.ReadFile("../../conformance/calls-cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct{ Cases []callsCase }
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	if len(file.Cases) < 30 {
		t.Fatalf("only %d cases", len(file.Cases))
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	broker := &callsBroker{}
	server := grpc.NewServer()
	webrtcv1.RegisterPeerServiceServer(server, broker)
	webrtcv1.RegisterRoomServiceServer(server, broker)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	udb, err := Connect(context.Background(), Config{
		Target: listener.Addr().String(), WebRTCTarget: listener.Addr().String(),
		TenantID: "11111111-1111-4111-8111-111111111111", Purpose: "calls-test",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer udb.Close()

	for _, c := range file.Cases {
		t.Run(c.Name, func(t *testing.T) {
			broker.current, broker.seen, broker.wrong = c, nil, ""
			body := string(c.Body)
			var text string
			if json.Unmarshal(c.Body, &text) == nil {
				body = text
			}
			method, contentType := c.Method, c.ContentType
			if method == "" {
				method = http.MethodPost
			}
			if contentType == "" {
				contentType = "application/json"
			}
			request := httptest.NewRequest(method, c.Path, strings.NewReader(body))
			request.Header.Set("Content-Type", contentType)
			request.Header.Set("User-Agent", "test-page")
			var failures []error
			handler := NewCallsHandler(CallsConfig{
				WebRTC:    udb.WebRTC,
				Authorize: func(*http.Request, string) (CallPerson, error) { return callsAuthorize(c.Authorize) },
				OnError:   func(_ *http.Request, err error) { failures = append(failures, err) },
			})
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			got := map[string]any{}
			if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if recorder.Code != c.Status || !reflect.DeepEqual(got, c.Answer) {
				t.Fatalf("answered %d %s, want %d %v", recorder.Code, recorder.Body, c.Status, c.Answer)
			}
			if recorder.Header().Get("Cache-Control") != "no-store" {
				t.Fatal("tokens must not be stored")
			}
			if broker.wrong != "" {
				t.Fatal(broker.wrong)
			}
			if c.RPC == nil && len(broker.seen) != 0 {
				t.Fatalf("the broker was asked: %v", broker.seen)
			}
			if (len(failures) > 0) != (c.Status == 500 || c.Status == 503) {
				t.Fatalf("reported failures: %v", failures)
			}
		})
	}
}

func TestCallsHandlerWithoutAuthorizeRefusesMembers(t *testing.T) {
	request := httptest.NewRequest(http.MethodPost, "/calls/join", strings.NewReader(`{"room_id":"r1"}`))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	NewCallsHandler(CallsConfig{}).ServeHTTP(recorder, request)
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("answered %d %s", recorder.Code, recorder.Body)
	}
}
