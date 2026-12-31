package udbclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strings"

	webrtcentityv1 "github.com/fahara02/udb/sdk/go/gen/udb/core/webrtc/entity/v1"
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
//	POST …/control       { room_id, resume_token, action, peer_id?, role? }
//
// A join of someone a host has to let in answers { waiting: true, resume_token };
// the page asks again with /resume.

// CallPerson is what the server says about the person who joins.
type CallPerson struct {
	// DisplayName is the name the others see. Without it the one the page sent
	// is used.
	DisplayName string
	// MetadataJSON is kept with the peer.
	MetadataJSON string
	// Role is what the person may do: "member" (or empty), "viewer", who only
	// sees and hears, or "host", who also lets people in, mutes, removes and
	// ends the call.
	Role string
	// PersonID is your id of the person: they are in the call on one device at a
	// time.
	PersonID string
	// NeedsAdmission: a host lets the person in first.
	NeedsAdmission bool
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
	"ALREADY_IN_CALL":      {http.StatusConflict, "you are in this call on another device"},
	"WAITING_ROOM_FULL":    {http.StatusConflict, "too many people wait for this call"},
	"LAST_HOST":            {http.StatusConflict, "make someone else a host first"},
	"NOT_WAITING":          {http.StatusConflict, "this person is in the call already"},
	"NOT_A_HOST":           {http.StatusForbidden, "only a host can do this"},
	"ADMISSION_DENIED":     {http.StatusForbidden, "you were not let in"},
	"ADMISSION_TIMEOUT":    {http.StatusGone, "nobody let you in"},
	"REPLACED":             {http.StatusGone, "the call continues on your other device"},
	"REMOVED":              {http.StatusGone, "you were removed from the call"},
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
	"already_in_call":      "ALREADY_IN_CALL",
	"waiting_room_full":    "WAITING_ROOM_FULL",
	"last_host":            "LAST_HOST",
	"not_waiting":          "NOT_WAITING",
	"not_a_host":           "NOT_A_HOST",
	"admission_denied":     "ADMISSION_DENIED",
	"admission_timeout":    "ADMISSION_TIMEOUT",
	"replaced":             "REPLACED",
	"removed":              "REMOVED",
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
	GetWaiting() bool
}

type callWaiting struct {
	RoomID      string `json:"room_id"`
	PeerID      string `json:"peer_id"`
	Waiting     bool   `json:"waiting"`
	ResumeToken string `json:"resume_token"`
}

type callPeer struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Role  string `json:"role"`
	State string `json:"state"`
}

type callPeople struct {
	HostPresent bool       `json:"host_present"`
	People      []callPeer `json:"people"`
}

var callActions = map[string]webrtcv1.CallAction{
	"list":   webrtcv1.CallAction_CALL_ACTION_LIST,
	"admit":  webrtcv1.CallAction_CALL_ACTION_ADMIT,
	"deny":   webrtcv1.CallAction_CALL_ACTION_DENY,
	"role":   webrtcv1.CallAction_CALL_ACTION_SET_ROLE,
	"mute":   webrtcv1.CallAction_CALL_ACTION_MUTE,
	"remove": webrtcv1.CallAction_CALL_ACTION_REMOVE,
	"end":    webrtcv1.CallAction_CALL_ACTION_END,
}

func callRole(name string) (webrtcentityv1.PeerRole, bool) {
	value, ok := webrtcentityv1.PeerRole_value["PEER_ROLE_"+strings.ToUpper(name)]
	return webrtcentityv1.PeerRole(value), ok && value != 0
}

func newCallGrant(answer callAnswer, roomID, peerID string) (any, error) {
	if answer.GetWaiting() {
		return callWaiting{RoomID: roomID, PeerID: peerID, Waiting: true, ResumeToken: answer.GetResumeToken()}, nil
	}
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
	// Anything but true is no, as in the other SDKs.
	TakeOver any    `json:"take_over"`
	Action   string `json:"action"`
	PeerID   string `json:"peer_id"`
	Role     string `json:"role"`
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
	for _, field := range []*string{&body.RoomID, &body.DisplayName, &body.GuestToken, &body.ResumeToken, &body.Action, &body.PeerID, &body.Role} {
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
	case "join", "resume", "control":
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
		role := webrtcentityv1.PeerRole_PEER_ROLE_MEMBER
		if person.Role != "" {
			known := false
			if role, known = callRole(person.Role); !known {
				return nil, fmt.Errorf("Authorize gave the unknown role %q", person.Role)
			}
		}
		joined, err := webrtc.Peer.Join(ctx, &webrtcv1.JoinSessionRequest{
			RoomId: body.RoomID, DisplayName: name, Metadata: person.MetadataJSON, UserAgent: userAgent,
			Role: role, PersonId: person.PersonID, NeedsAdmission: person.NeedsAdmission, TakeOver: body.TakeOver == true,
		})
		if err != nil {
			return nil, err
		}
		return newCallGrant(joined, joined.GetPeer().GetRoomId(), joined.GetPeer().GetPeerId())
	}
	if err := requireCallFields("resume_token", body.ResumeToken); err != nil {
		return nil, err
	}
	if step == "control" {
		return controlCall(ctx, webrtc, body)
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

// controlCall is what the page's own person may do as a host: their resume token
// always goes along, or the broker would ask only for the server's rights.
func controlCall(ctx context.Context, webrtc *WebRTCFacade, body callRequest) (any, error) {
	if err := requireCallFields("action", body.Action); err != nil {
		return nil, err
	}
	action, ok := callActions[body.Action]
	if !ok {
		return nil, &CallRefusal{Code: "INVALID", Message: "action is not known"}
	}
	request := &webrtcv1.ControlCallRequest{
		RoomId: body.RoomID, Action: action, PeerId: body.PeerID, ActorResumeToken: body.ResumeToken,
	}
	if action == webrtcv1.CallAction_CALL_ACTION_SET_ROLE {
		if err := requireCallFields("role", body.Role); err != nil {
			return nil, err
		}
		if request.Role, ok = callRole(body.Role); !ok {
			return nil, &CallRefusal{Code: "INVALID", Message: "role is not known"}
		}
	}
	call, err := webrtc.Peer.ControlCall(ctx, request)
	if err != nil {
		return nil, err
	}
	answer := callPeople{HostPresent: call.GetHostPresent(), People: []callPeer{}}
	for _, peer := range call.GetPeers() {
		answer.People = append(answer.People, callPeer{
			ID: peer.GetPeerId(), Name: peer.GetDisplayName(),
			Role:  strings.ToLower(strings.TrimPrefix(peer.GetRole().String(), "PEER_ROLE_")),
			State: strings.ToLower(strings.TrimPrefix(peer.GetState().String(), "PEER_STATE_")),
		})
	}
	return answer, nil
}
