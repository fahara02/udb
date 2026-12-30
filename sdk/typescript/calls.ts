// The server side of the call client that `udb gen calls` writes.
//
// `createCallsHandler` answers its requests with a WHATWG `Request` →
// `Response` function (Next.js, Hono, Deno, Bun, Workers); `nodeCallsHandler`
// turns that into a Node/Express handler. The browser gets a place in the room
// and a media-server token, never a UDB credential.
//
//   POST …/join          { room_id, display_name }
//   POST …/resume        { room_id, resume_token }
//   POST …/guest/join    { guest_token, display_name }
//   POST …/guest/resume  { guest_token, resume_token }
//   POST …/leave         { resume_token }
//   POST …/control       { room_id, resume_token, action, peer_id?, role? }
//
// A join of someone a host has to let in answers { waiting: true, resume_token };
// the page asks again with /resume.

import * as grpc from "@grpc/grpc-js";
import { UdbError } from "./generatedClient";
import type { WebRtcFacade } from "./project";

/** What the server says about the person who joins. */
export interface CallPerson {
  /** The name the others see. Without it the one the page sent is used. */
  displayName?: string;
  /** JSON kept with the peer. */
  metadata?: string;
  /** What the person may do; "member" when not given. A "viewer" only sees and
   *  hears, a "host" also lets people in, mutes, removes and ends the call. */
  role?: "host" | "member" | "viewer";
  /** Your id of the person: they are in the call on one device at a time. */
  personId?: string;
  /** A host lets the person in first. */
  needsAdmission?: boolean;
  /** Act as this client instead of `CallsConfig.webrtc` (for example the
   *  person's own sign-in instead of a service account). */
  webrtc?: WebRtcFacade;
}

/** Throw it from `authorize`; the page gets the code and the message. */
export class CallRefusal extends Error {
  constructor(
    readonly code: "UNAUTHENTICATED" | "FORBIDDEN" | "NOT_FOUND" | (string & {}),
    message = "",
    readonly status = CALL_STATUS[code] ?? 403,
  ) {
    super(message || CALL_MESSAGE[code] || code);
    this.name = "CallRefusal";
  }
}

export interface CallsConfig {
  /** `udb.webrtc`: a service account or whoever may join on a person's behalf. */
  webrtc: WebRtcFacade;
  /** Who asks, and may they be in this room? Refuse by throwing a
   *  `CallRefusal`. Asked on every join and on every return. */
  authorize: (request: Request, roomId: string) => CallPerson | Promise<CallPerson>;
  /** Told about failures that are not refusals. Default: `console.error`. */
  onError?: (error: unknown) => void;
}

const MAX_BODY = 16 * 1024;

const CALL_STATUS: Record<string, number> = {
  INVALID: 400,
  UNAUTHENTICATED: 401,
  FORBIDDEN: 403,
  GUEST_PASS_INVALID: 403,
  RESUME_TOKEN_INVALID: 403,
  NOT_FOUND: 404,
  ROOM_FULL: 409,
  NO_MEMBER_PRESENT: 409,
  CALL_ENDED: 410,
  GUEST_PASS_EXPIRED: 410,
  GUEST_PASS_REVOKED: 410,
  GUEST_PASS_USED_UP: 410,
  RATE_LIMITED: 429,
  ALREADY_IN_CALL: 409,
  WAITING_ROOM_FULL: 409,
  LAST_HOST: 409,
  NOT_WAITING: 409,
  NOT_A_HOST: 403,
  ADMISSION_DENIED: 403,
  ADMISSION_TIMEOUT: 410,
  REPLACED: 410,
  REMOVED: 410,
  INTERNAL: 500,
  SFU_NOT_AVAILABLE: 501,
  TURN_NOT_CONFIGURED: 501,
  UNAVAILABLE: 503,
};

const CALL_MESSAGE: Record<string, string> = {
  INVALID: "the request is not valid",
  UNAUTHENTICATED: "sign in first",
  FORBIDDEN: "you may not join this call",
  NOT_FOUND: "there is no such call",
  ROOM_FULL: "the call is full or not open",
  NO_MEMBER_PRESENT: "nobody is there yet",
  CALL_ENDED: "the call has ended",
  RESUME_TOKEN_INVALID: "the call has to be joined again",
  GUEST_PASS_INVALID: "the link is not valid",
  GUEST_PASS_EXPIRED: "the link has expired",
  GUEST_PASS_REVOKED: "the link was turned off",
  GUEST_PASS_USED_UP: "the link has been used as often as it allows",
  RATE_LIMITED: "too many tries, wait a moment",
  ALREADY_IN_CALL: "you are in this call on another device",
  WAITING_ROOM_FULL: "too many people wait for this call",
  LAST_HOST: "make someone else a host first",
  NOT_WAITING: "this person is in the call already",
  NOT_A_HOST: "only a host can do this",
  ADMISSION_DENIED: "you were not let in",
  ADMISSION_TIMEOUT: "nobody let you in",
  REPLACED: "the call continues on your other device",
  REMOVED: "you were removed from the call",
  INTERNAL: "the call could not be started",
  SFU_NOT_AVAILABLE: "calls are not set up on this server",
  TURN_NOT_CONFIGURED: "calls are not set up on this server",
  UNAVAILABLE: "calls are not reachable right now",
};

/** The broker's own name for a refusal → the page's code. */
const DECISIONS: Record<string, string> = {
  room_not_joinable: "ROOM_FULL",
  no_member_present: "NO_MEMBER_PRESENT",
  call_ended: "CALL_ENDED",
  resume_token_invalid: "RESUME_TOKEN_INVALID",
  guest_pass_invalid: "GUEST_PASS_INVALID",
  guest_pass_expired: "GUEST_PASS_EXPIRED",
  guest_pass_revoked: "GUEST_PASS_REVOKED",
  guest_pass_used_up: "GUEST_PASS_USED_UP",
  already_in_call: "ALREADY_IN_CALL",
  waiting_room_full: "WAITING_ROOM_FULL",
  last_host: "LAST_HOST",
  not_waiting: "NOT_WAITING",
  not_a_host: "NOT_A_HOST",
  admission_denied: "ADMISSION_DENIED",
  admission_timeout: "ADMISSION_TIMEOUT",
  replaced: "REPLACED",
  removed: "REMOVED",
  webrtc_sfu: "SFU_NOT_AVAILABLE",
  turn_secret: "TURN_NOT_CONFIGURED",
};

function callCode(error: UdbError): string {
  const detail = error.detail;
  const decided = DECISIONS[detail?.policy_decision_id || detail?.capability_required || ""];
  if (decided) return decided;
  switch (error.code) {
    case grpc.status.INVALID_ARGUMENT:
      return "INVALID";
    case grpc.status.NOT_FOUND:
      return "NOT_FOUND";
    case grpc.status.RESOURCE_EXHAUSTED:
      return "RATE_LIMITED";
    case grpc.status.UNAVAILABLE:
    case grpc.status.DEADLINE_EXCEEDED:
    case grpc.status.ABORTED:
      return "UNAVAILABLE";
    default:
      // The server's own credential or permissions: nothing the person did.
      return "INTERNAL";
  }
}

function answer(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json", "cache-control": "no-store" },
  });
}

function refuse(code: string, message?: string, status?: number): Response {
  return answer(status ?? CALL_STATUS[code] ?? 403, { error: { code, message: message || CALL_MESSAGE[code] || code } });
}

function unixSeconds(time: any): number {
  if (!time) return 0;
  return typeof time === "string" ? Math.floor(Date.parse(time) / 1000) : Number(time.seconds ?? 0);
}

function grant(joined: any, roomId: string, peerId: string): Record<string, unknown> {
  if (joined.waiting) return { room_id: roomId, peer_id: peerId, waiting: true, resume_token: joined.resume_token ?? "" };
  if (!joined.sfu_join_token) throw new CallRefusal("SFU_NOT_AVAILABLE");
  return {
    room_id: roomId,
    peer_id: peerId,
    sfu_url: joined.sfu_url,
    sfu_token: joined.sfu_join_token,
    sfu_token_expires_at: unixSeconds(joined.sfu_token_expires_at),
    ice_servers: (joined.ice_servers ?? []).map((server: any) => ({
      urls: server.urls ?? [],
      username: server.username ?? "",
      credential: server.credential ?? "",
    })),
    resume_token: joined.resume_token ?? "",
  };
}

const ACTIONS: Record<string, string> = {
  list: "CALL_ACTION_LIST",
  admit: "CALL_ACTION_ADMIT",
  deny: "CALL_ACTION_DENY",
  role: "CALL_ACTION_SET_ROLE",
  mute: "CALL_ACTION_MUTE",
  remove: "CALL_ACTION_REMOVE",
  end: "CALL_ACTION_END",
};

const ROLES: Record<string, string> = {
  host: "PEER_ROLE_HOST",
  member: "PEER_ROLE_MEMBER",
  guest: "PEER_ROLE_GUEST",
  viewer: "PEER_ROLE_VIEWER",
  listener: "PEER_ROLE_LISTENER",
};

/** `HOST`, `PEER_ROLE_HOST` → `host`. */
function short(name: unknown, prefix: string): string {
  return String(name ?? "").replace(prefix, "").toLowerCase();
}

/** Answers the browser's call client. Mount it so that its `endpoint` leads
 *  here; only the end of the path is looked at. */
export function createCallsHandler(config: CallsConfig): (request: Request) => Promise<Response> {
  return async (request) => {
    // A form or an image on another site cannot send this content type, so a
    // signed-in person cannot be made to join by visiting one.
    if (request.method !== "POST") return refuse("INVALID", "use POST", 405);
    if (!/^application\/json\b/i.test(request.headers.get("content-type") ?? "")) {
      return refuse("INVALID", "send application/json", 415);
    }
    let body: any;
    try {
      const text = await request.text();
      if (text.length > MAX_BODY) return refuse("INVALID", "the request is too large", 413);
      body = JSON.parse(text);
    } catch {
      return refuse("INVALID");
    }
    if (typeof body !== "object" || body === null || Array.isArray(body)) return refuse("INVALID");
    const text = (name: string): string => (typeof body[name] === "string" ? body[name].trim() : "");
    const required = (name: string): string => {
      const value = text(name);
      if (!value) throw new CallRefusal("INVALID", `${name} is required`);
      return value;
    };
    const userAgent = (request.headers.get("user-agent") ?? "").slice(0, 255);
    const steps = new URL(request.url, "http://calls").pathname.split("/").filter(Boolean);
    const step = steps[steps.length - 1];
    const guest = steps[steps.length - 2] === "guest";
    try {
      if (step === "leave") {
        await config.webrtc.peer.leaveSession({ resume_token: required("resume_token") });
        return answer(200, {});
      }
      if (guest && (step === "join" || step === "resume")) {
        const joined = await config.webrtc.room.joinRoomAsGuest({
          guest_token: required("guest_token"),
          display_name: step === "join" ? required("display_name") : "",
          resume_token: step === "resume" ? required("resume_token") : "",
          user_agent: userAgent,
        });
        return answer(200, grant(joined, joined.room_id, joined.peer_id));
      }
      if (guest || !["join", "resume", "control"].includes(step)) return refuse("NOT_FOUND");
      const roomId = required("room_id");
      const person = await config.authorize(request, roomId);
      const webrtc = person.webrtc ?? config.webrtc;
      if (step === "join") {
        const joined = await webrtc.peer.joinSession({
          room_id: roomId,
          display_name: person.displayName ?? text("display_name"),
          metadata: person.metadata ?? "",
          user_agent: userAgent,
          role: ROLES[person.role ?? "member"],
          person_id: person.personId ?? "",
          needs_admission: person.needsAdmission ?? false,
          take_over: body.take_over === true,
        });
        return answer(200, grant(joined, joined.peer.room_id, joined.peer.peer_id));
      }
      if (step === "control") {
        const action = ACTIONS[required("action")];
        if (!action) throw new CallRefusal("INVALID", "action is not known");
        const role = action === "CALL_ACTION_SET_ROLE" ? ROLES[required("role")] : "PEER_ROLE_UNSPECIFIED";
        if (!role) throw new CallRefusal("INVALID", "role is not known");
        const call = await webrtc.peer.controlCall({
          room_id: roomId,
          action,
          peer_id: text("peer_id"),
          role,
          // Never without it: the broker would then ask only for the server's own rights.
          actor_resume_token: required("resume_token"),
        });
        return answer(200, {
          host_present: call.host_present === true,
          people: (call.peers ?? []).map((peer: any) => ({
            id: peer.peer_id,
            name: peer.display_name ?? "",
            role: short(peer.role, "PEER_ROLE_"),
            state: short(peer.state, "PEER_STATE_"),
          })),
        });
      }
      const back = await webrtc.peer.resumeSession({ resume_token: required("resume_token") });
      // The person was checked for the room they named, not for another one.
      if (back.peer.room_id !== roomId) throw new CallRefusal("RESUME_TOKEN_INVALID");
      return answer(200, grant(back, back.peer.room_id, back.peer.peer_id));
    } catch (error) {
      if (error instanceof CallRefusal) return refuse(error.code, error.message, error.status);
      const code = error instanceof UdbError ? callCode(error) : "INTERNAL";
      if (code === "INTERNAL" || code === "UNAVAILABLE") {
        (config.onError ?? ((cause) => console.error("udb calls:", cause)))(error);
      }
      return refuse(code);
    }
  };
}

/** The handler for `http.createServer` and Express: `app.use("/calls",
 *  nodeCallsHandler(handler))`. A body parser before it is fine. */
export function nodeCallsHandler(
  handler: (request: Request) => Promise<Response>,
): (req: any, res: any) => Promise<void> {
  return async (req, res) => {
    let body: string | undefined;
    if (req.body !== undefined && req.body !== null) {
      body = typeof req.body === "string" ? req.body : Buffer.isBuffer(req.body) ? req.body.toString() : JSON.stringify(req.body);
    } else if (req.method !== "GET" && req.method !== "HEAD") {
      const chunks: Buffer[] = [];
      let size = 0;
      for await (const chunk of req) {
        size += chunk.length;
        if (size <= MAX_BODY) chunks.push(chunk); // past it: read on, answered 413 below
      }
      body = size > MAX_BODY ? " ".repeat(MAX_BODY + 1) : Buffer.concat(chunks).toString();
    }
    const headers = new Headers();
    for (const [name, value] of Object.entries(req.headers ?? {})) {
      if (name.startsWith(":") || value === undefined) continue;
      headers.set(name, Array.isArray(value) ? value.join(", ") : String(value));
    }
    const response = await handler(
      new Request(new URL(req.originalUrl ?? req.url ?? "/", "http://calls"), {
        method: req.method,
        headers,
        body: req.method === "GET" || req.method === "HEAD" ? undefined : body,
      }),
    );
    res.statusCode = response.status;
    response.headers.forEach((value, name) => res.setHeader(name, value));
    res.end(await response.text());
  };
}
