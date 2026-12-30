package udbclient

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strings"

	webrtcv1 "github.com/fahara02/udb/sdk/go/gen/udb/core/webrtc/services/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The server side of the call client that `udb gen calls` writes. The browser
// gets a place in the room and a media-server token, never a UDB credential.
//
//	POST …/join          { room_id, display_name }
//	POST …/resume        { room_id, resume_token }
//	POST …/guest/join    { guest_token, display_name }
//	POST …/guest/resume  { guest_token, resume_token }
//	POST …/leave         { resume_token }

// CallPerson is what the server says about the person who joins.
type CallPerson struct {
	// DisplayName is the name the others see. Without it the one the page sent
	// is used.
	DisplayName string
	// MetadataJSON is kept with the peer.
	MetadataJSON string
	// WebRTC acts as this client instead of CallsConfig.WebRTC, for example the
	// person's own sign-in instead of a service account.
	WebRTC *WebRTCFacade
}

// CallRefusal is an answer for the page: return one from Authorize.
type CallRefusal struct {
	Code    string
	Message string
	// Status is the HTTP status; 0 takes the usual one of the code.
	Status int
}

func (r *CallRefusal) Error() string { return r.Code + ": " + callMessage(r.Code, r.Message) }

var (
	// ErrCallUnauthenticated: the person is not signed in.
	ErrCallUnauthenticated error = &CallRefusal{Code: "UNAUTHENTICATED"}
	// ErrCallForbidden: the person may not be in this room.
	ErrCallForbidden error = &CallRefusal{Code: "FORBIDDEN"}
)

// CallsConfig configures NewCallsHandler.
type CallsConfig struct {
	// WebRTC is `project.WebRTC`: a service account or whoever may join on a
	// person's behalf.
	WebRTC *WebRTCFacade
	// Authorize says who asks and whether they may be in this room. It is asked
	// on every join and on every return. An error that is not a CallRefusal is
	// answered as a failure of the server. Without it every member is refused.
	Authorize func(r *http.Request, roomID string) (CallPerson, error)
	// OnError is told about failures that are not refusals. Default: slog.
	OnError func(r *http.Request, err error)
}

type callKind struct {
	status  int
	message string
}

var callKinds = map[string]callKind{
	"INVALID":              {http.StatusBadRequest, "the request is not valid"},
	"UNAUTHENTICATED":      {http.StatusUnauthorized, "sign in first"},
	"FORBIDDEN":            {http.StatusForbidden, "you may not join this call"},
	"GUEST_PASS_INVALID":   {http.StatusForbidden, "the link is not valid"},
	"RESUME_TOKEN_INVALID": {http.StatusForbidden, "the call has to be joined again"},
	"NOT_FOUND":            {http.StatusNotFound, "there is no such call"},
	"ROOM_FULL":            {http.StatusConflict, "the call is full or not open"},
	"NO_MEMBER_PRESENT":    {http.StatusConflict, "nobody is there yet"},
	"CALL_ENDED":           {http.StatusGone, "the call has ended"},
	"GUEST_PASS_EXPIRED":   {http.StatusGone, "the link has expired"},
	"GUEST_PASS_REVOKED":   {http.StatusGone, "the link was turned off"},
	"GUEST_PASS_USED_UP":   {http.StatusGone, "the link has been used as often as it allows"},
	"RATE_LIMITED":         {http.StatusTooManyRequests, "too many tries, wait a moment"},
	"INTERNAL":             {http.StatusInternalServerError, "the call could not be started"},
	"SFU_NOT_AVAILABLE":    {http.StatusNotImplemented, "calls are not set up on this server"},
	"TURN_NOT_CONFIGURED":  {http.StatusNotImplemented, "calls are not set up on this server"},
	"UNAVAILABLE":          {http.StatusServiceUnavailable, "calls are not reachable right now"},
}

// The broker's own name for a refusal and the page's code for it.
var callDecisions = map[string]string{
	"room_not_joinable":    "ROOM_FULL",
	"no_member_present":    "NO_MEMBER_PRESENT",
	"call_ended":           "CALL_ENDED",
	"resume_token_invalid": "RESUME_TOKEN_INVALID",
	"guest_pass_invalid":   "GUEST_PASS_INVALID",
	"guest_pass_expired":   "GUEST_PASS_EXPIRED",
	"guest_pass_revoked":   "GUEST_PASS_REVOKED",
	"guest_pass_used_up":   "GUEST_PASS_USED_UP",
	"webrtc_sfu":           "SFU_NOT_AVAILABLE",
	"turn_secret":          "TURN_NOT_CONFIGURED",
}

func callMessage(code, message string) string {
	if message != "" {
		return message
	}
	if kind, ok := callKinds[code]; ok {
		return kind.message
	}
	return code
}

func callCode(err error) string {
	if e, ok := AsError(err); ok {
		if detail, ok := e.Detail(); ok {
			for _, decision := range []string{detail.GetPolicyDecisionId(), detail.GetCapabilityRequired()} {
				if code, ok := callDecisions[decision]; ok {
					return code
				}
			}
		}
	}
	code := status.Code(err)
	if e, ok := AsError(err); ok {
		code = e.Code
	}
	switch code {
	case codes.InvalidArgument:
		return "INVALID"
	case codes.NotFound:
		return "NOT_FOUND"
	case codes.ResourceExhausted:
		return "RATE_LIMITED"
	case codes.Unavailable, codes.DeadlineExceeded, codes.Aborted:
		return "UNAVAILABLE"
	}
	// The server's own credential or permissions: nothing the person did.
	return "INTERNAL"
}

type callIceServer struct {
	URLs       []string `json:"urls"`
	Username   string   `json:"username"`
	Credential string   `json:"credential"`
}

type callGrant struct {
	RoomID            string          `json:"room_id"`
	PeerID            string          `json:"peer_id"`
	SFUURL            string          `json:"sfu_url"`
	SFUToken          string          `json:"sfu_token"`
	SFUTokenExpiresAt int64           `json:"sfu_token_expires_at"`
	ICEServers        []callIceServer `json:"ice_servers"`
	ResumeToken       string          `json:"resume_token"`
}

// callAnswer is what the three joining answers have in common.
type callAnswer interface {
	GetSfuUrl() string
	GetSfuJoinToken() string
	GetSfuTokenExpiresAt() *timestamppb.Timestamp
	GetIceServers() []*webrtcv1.IceServer
	GetResumeToken() string
}

func newCallGrant(answer callAnswer, roomID, peerID string) (*callGrant, error) {
	if answer.GetSfuJoinToken() == "" {
		return nil, &CallRefusal{Code: "SFU_NOT_AVAILABLE"}
	}
	grant := &callGrant{
		RoomID:            roomID,
		PeerID:            peerID,
		SFUURL:            answer.GetSfuUrl(),
		SFUToken:          answer.GetSfuJoinToken(),
		SFUTokenExpiresAt: answer.GetSfuTokenExpiresAt().GetSeconds(),
		ICEServers:        []callIceServer{},
		ResumeToken:       answer.GetResumeToken(),
	}
	for _, server := range answer.GetIceServers() {
		grant.ICEServers = append(grant.ICEServers, callIceServer{
			URLs: append([]string{}, server.GetUrls()...), Username: server.GetUsername(), Credential: server.GetCredential(),
		})
	}
	return grant, nil
}

const callMaxBody = 16 << 10

type callRequest struct {
	RoomID      string `json:"room_id"`
	DisplayName string `json:"display_name"`
	GuestToken  string `json:"guest_token"`
	ResumeToken string `json:"resume_token"`
}

// NewCallsHandler answers the browser's call client. Mount it so that the
// client's `endpoint` leads here; only the end of the path is looked at.
func NewCallsHandler(config CallsConfig) http.Handler {
	onError := config.OnError
	if onError == nil {
		onError = func(r *http.Request, err error) { slog.ErrorContext(r.Context(), "udb calls", "error", err) }
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		answer, err := config.answer(w, r)
		if err == nil {
			writeCallJSON(w, http.StatusOK, answer)
			return
		}
		var refusal *CallRefusal
		if !errors.As(err, &refusal) {
			refusal = &CallRefusal{Code: callCode(err)}
			if refusal.Code == "INTERNAL" || refusal.Code == "UNAVAILABLE" {
				onError(r, err)
			}
		}
		code := refusal.Status
		if code == 0 {
			code = http.StatusForbidden
			if kind, ok := callKinds[refusal.Code]; ok {
				code = kind.status
			}
		}
		writeCallJSON(w, code, map[string]any{"error": map[string]string{
			"code": refusal.Code, "message": callMessage(refusal.Code, refusal.Message),
		}})
	})
}

func writeCallJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

func requireCallFields(fields ...string) error {
	for i := 0; i < len(fields); i += 2 {
		if fields[i+1] == "" {
			return &CallRefusal{Code: "INVALID", Message: fields[i] + " is required"}
		}
	}
	return nil
}

func (config CallsConfig) answer(w http.ResponseWriter, r *http.Request) (any, error) {
	if r.Method != http.MethodPost {
		return nil, &CallRefusal{Code: "INVALID", Message: "use POST", Status: http.StatusMethodNotAllowed}
	}
	// A form or an image on another site cannot send this content type, so a
	// signed-in person cannot be made to join by visiting one.
	if media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || media != "application/json" {
		return nil, &CallRefusal{Code: "INVALID", Message: "send application/json", Status: http.StatusUnsupportedMediaType}
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, callMaxBody))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return nil, &CallRefusal{Code: "INVALID", Message: "the request is too large", Status: http.StatusRequestEntityTooLarge}
		}
		return nil, &CallRefusal{Code: "INVALID"}
	}
	var body callRequest
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, &CallRefusal{Code: "INVALID"}
	}
	for _, field := range []*string{&body.RoomID, &body.DisplayName, &body.GuestToken, &body.ResumeToken} {
		*field = strings.TrimSpace(*field)
	}
	userAgent := strings.ToValidUTF8(r.UserAgent(), "")
	if len(userAgent) > 255 {
		userAgent = strings.ToValidUTF8(userAgent[:255], "")
	}
	steps := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	step := steps[len(steps)-1]
	if len(steps) > 1 && steps[len(steps)-2] == "guest" {
		step = "guest/" + step
	}
	ctx := r.Context()
	switch step {
	case "leave", "guest/leave":
		if err := requireCallFields("resume_token", body.ResumeToken); err != nil {
			return nil, err
		}
		_, err := config.WebRTC.Peer.LeaveSession(ctx, body.ResumeToken)
		return struct{}{}, err
	case "guest/join", "guest/resume":
		request := &webrtcv1.JoinRoomAsGuestRequest{GuestToken: body.GuestToken, UserAgent: userAgent}
		second := []string{"display_name", body.DisplayName}
		if step == "guest/join" {
			request.DisplayName = body.DisplayName
		} else {
			request.ResumeToken = body.ResumeToken
			second = []string{"resume_token", body.ResumeToken}
		}
		if err := requireCallFields(append([]string{"guest_token", body.GuestToken}, second...)...); err != nil {
			return nil, err
		}
		joined, err := config.WebRTC.Room.Raw.JoinRoomAsGuest(ctx, request)
		if err != nil {
			return nil, err
		}
		return newCallGrant(joined, joined.GetRoomId(), joined.GetPeerId())
	case "join", "resume":
	default:
		return nil, &CallRefusal{Code: "NOT_FOUND"}
	}

	if err := requireCallFields("room_id", body.RoomID); err != nil {
		return nil, err
	}
	if config.Authorize == nil {
		return nil, ErrCallForbidden
	}
	person, err := config.Authorize(r, body.RoomID)
	if err != nil {
		return nil, err
	}
	webrtc := config.WebRTC
	if person.WebRTC != nil {
		webrtc = person.WebRTC
	}
	if step == "join" {
		name := person.DisplayName
		if name == "" {
			name = body.DisplayName
		}
		joined, err := webrtc.Peer.JoinSession(ctx, body.RoomID, name, person.MetadataJSON, userAgent, 0)
		if err != nil {
			return nil, err
		}
		return newCallGrant(joined, joined.GetPeer().GetRoomId(), joined.GetPeer().GetPeerId())
	}
	if err := requireCallFields("resume_token", body.ResumeToken); err != nil {
		return nil, err
	}
	back, err := webrtc.Peer.ResumeSession(ctx, body.ResumeToken)
	if err != nil {
		return nil, err
	}
	// The person was checked for the room they named, not for another one.
	if back.GetPeer().GetRoomId() != body.RoomID {
		return nil, &CallRefusal{Code: "RESUME_TOKEN_INVALID"}
	}
	return newCallGrant(back, back.GetPeer().GetRoomId(), back.GetPeer().GetPeerId())
}
