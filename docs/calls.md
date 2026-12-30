# Calls

Audio and video calls in a web page: members who are signed in to your application,
guests who only have a link, screen sharing, and a call that survives a reload, a lost
network and a restarted server.

UDB keeps the rooms, says who may be in them and hands out the media tokens. Sound and
picture go through a [LiveKit](https://livekit.io) server that you run next to it.
`udb gen calls` writes both ends of your application:

```text
page ──(your sign-in)──> your server ──(service account)──> UDB
  └────────────── sound and picture ──────────────> LiveKit <──┘
```

The page never holds a UDB credential.

## 1. Give UDB a LiveKit server

| Setting | Value |
|---|---|
| `UDB_LIVEKIT_URL` | Where the broker reaches LiveKit. On the broker's own machine `http://127.0.0.1:7880` is fine |
| `UDB_LIVEKIT_PUBLIC_URL` | Where browsers reach it: a `wss://` address. Leave it out when it is the same |
| `UDB_LIVEKIT_API_KEY`, `UDB_LIVEKIT_API_SECRET` | A key pair of the LiveKit server |
| `UDB_SESSION_HASH_SECRET` | Needed for guests and for coming back into a call; most deployments have it already |

The broker must be built with the `webrtc` feature; the released binaries and images are.
Browsers reach LiveKit directly, so its TCP and UDP media ports must be open to them.
A LiveKit without TLS (`ws://`) as the public address is accepted only with
`UDB_LIVEKIT_ALLOW_INSECURE=1`, for a trial on one machine.

People behind a strict company firewall need a relay (TURN). LiveKit has one built in: turn
it on there. A TURN server of your own works too: set `UDB_TURN_URLS` and
`UDB_TURN_SECRET`. Without either, everyone else can still call.

## 2. Write both ends

```sh
udb gen calls --server ts --client react        # or: --server go | python | none, --client web | none
```

| File | What it is |
|---|---|
| `calls-client/udb-call.js`, `.d.ts` | The call in the browser. Run the command again to update it |
| `calls-client/UdbCall.jsx` | A React view and the `useUdbCall` hook. Yours: it is never overwritten |
| `calls/calls.ts` (`.go`, `.py`) | Your server's side. Yours: it is never overwritten |

`--force` overwrites your own files too. The browser needs `livekit-client`
(`npm install livekit-client`).

## 3. Say who may join

The written server file refuses everyone until you fill in `authorize`. It gets the page's
request, so your own cookie or header is there, and the room:

```ts
async authorize(request, roomId) {
  const person = await session(request);
  if (!person) throw new CallRefusal("UNAUTHENTICATED");
  if (!(await isMember(roomId, person.id))) throw new CallRefusal("FORBIDDEN");
  return { displayName: person.name };
}
```

It is asked on every join and on every return into the call, so a person who lost the
right does not come back. The name the others see is the one you return.

The handler is the same in the three SDKs: `createCallsHandler` (TypeScript),
`NewCallsHandler` (Go) and `CallsHandler` (Python). Mount it where the client's `endpoint`
points, on the origin of the page:

| | |
|---|---|
| Next.js | `app/calls/[...step]/route.ts`: `export const POST = callsHandler(udb)` |
| Express | `app.use("/calls", nodeCallsHandler(callsHandler(udb)))` |
| Go | `mux.Handle("/calls/", http.StripPrefix("/calls", calls.CallsHandler(udb)))` |
| FastAPI | `app.mount("/calls", calls_app(udb))` |

Your server talks to UDB as a [service account](service-accounts.md). It needs
`udb:webrtc:peer:join-room` to bring people in, and `udb:webrtc:room:create-room` and
`udb:webrtc:room:close-room` when it also manages the rooms. Create one room per meeting:

```ts
const { room_id } = await udb.webrtc.room.createRoom({ name: "Interview", max_participants: 4 });
```

`max_participants` 0 means no limit. `closeRoom` ends the call for everyone.

## 4. Put it in a page

```jsx
<UdbCallView endpoint="/calls" roomId={roomId} displayName="Rina" />
```

Without React:

```js
import * as livekit from "livekit-client";
import { createCall } from "./calls-client/udb-call.js";

const call = createCall({ livekit, endpoint: "/calls", roomId, displayName: "Rina" });
call.subscribe(() => render(call.getSnapshot()));
joinButton.onclick = () => call.join();
```

| `getSnapshot().state` | Meaning |
|---|---|
| `idle` | Not joined yet |
| `joining` | On the way in |
| `waiting` | A guest, and no member is there yet |
| `connected` | In the call |
| `reconnecting` | The connection was lost; the client is working on it |
| `ended` | Over. `endedReason` says why: `left`, `closed`, `replaced`, `refused`, `failed` |

`error.code` is the reason of a refusal, for example `ROOM_FULL`, `FORBIDDEN` or
`GUEST_PASS_EXPIRED`. A microphone or camera that is missing or refused does not keep a
person out: `deviceError` says what happened. While `audioBlocked` is true the browser
wants a click before it plays sound: call `startAudio()` from one.
`microphoneTrack` is the person's own sound, for example for speech to text.

## Guests

```ts
const pass = await udb.webrtc.room.createGuestPass({
  room_id, label: "Candidate", ttl_seconds: 86400, max_uses: 1, wait_for_member: true,
});
sendLink(`https://app.example/meet#${pass.guest_token}`);
```

`guest_token` is in this answer only. The guest's page passes it as `guestToken` in place of
`roomId`; `authorize` is not asked, because the pass is the permission. Put the token in the
fragment of a link (`#`), which browsers do not send to servers or log.

- `max_uses` counts people, not reloads.
- With `wait_for_member` a guest is let in only while a member is in the call. When the
  last member leaves, the guests wait again.
- `revokeGuestPass` ends the pass and puts its guests out; `keep_connected` lets them stay.

## Coming back

A join gives the page a resume token. With it the same person comes back as the same
participant, in the same place:

| What happens | What the person sees |
|---|---|
| The page is reloaded | One click (or your own `if (call.canResume) call.join()`) and they are back |
| The network is gone for a while | `reconnecting`, then `connected` |
| LiveKit is restarted | The same |
| The UDB broker is restarted | Nothing: sound and picture do not go through it |
| The page is closed without hanging up | They are counted out about 45 seconds later |
| The room was full in the meantime | `ended`, `ROOM_FULL`: an absent person does not keep a place |
| They were removed, or the room was closed | `ended`, `closed` |

The token stays in the tab's session storage. A second tab is a second participant; a tab
that the browser copied takes over, and the first one ends with `replaced`.

UDB asks LiveKit who is really there, so a silent but connected person is never counted
out. `UDB_WEBRTC_STALE_PEER_TIMEOUT_SECS` (30 with LiveKit) and
`UDB_WEBRTC_REAP_INTERVAL_SECS` (15 with LiveKit) change the pace.

## Events

Every change is an event in the outbox, in the same transaction as the change:
`udb.webrtc.room.created.v1`,
`udb.webrtc.peer.joined.v1`, `udb.webrtc.peer.left.v1`, `udb.webrtc.room.closed.v1`,
`udb.webrtc.guest_pass.created.v1` and `udb.webrtc.guest_pass.revoked.v1`. Follow them with the SDK's consumer to record who was in a call and for how
long.

## Your own client or server

The routes are plain JSON over `POST`, below the endpoint:

| Route | Body |
|---|---|
| `/join` | `room_id`, `display_name` |
| `/resume` | `room_id`, `resume_token` |
| `/guest/join` | `guest_token`, `display_name` |
| `/guest/resume` | `guest_token`, `resume_token` |
| `/leave` | `resume_token` |

The first four answer with `room_id`, `peer_id`, `sfu_url`, `sfu_token`,
`sfu_token_expires_at`, `ice_servers` and `resume_token`: connect any LiveKit client
(iOS, Android, Flutter) with `sfu_url` and `sfu_token`. A refusal is
`{ "error": { "code", "message" } }`. Requests must be `application/json`, which keeps
other sites from joining a call on a person's behalf.

`createCall({ transport })` takes your own functions in place of `endpoint`. The RPCs
behind the routes are `PeerService.JoinSession`, `ResumeSession` and `LeaveSession`, and
`RoomService.JoinRoomAsGuest`.

Peers that exchange SDP themselves, without a media server, use the signalling stream:
[native-services.md](native-services.md#webrtc-and-signalling).

## When it does not work

| Sign | Cause |
|---|---|
| `SFU_NOT_AVAILABLE` | The broker has no LiveKit settings, or was built without `webrtc`. Its log says which at the start |
| `TURN_NOT_CONFIGURED` | The same, for a broker with neither LiveKit nor a TURN server |
| Joined, but `MEDIA` errors or no sound | The page cannot reach LiveKit: check `UDB_LIVEKIT_PUBLIC_URL` and LiveKit's open ports and external address |
| `FORBIDDEN` for everyone | `authorize` still refuses, or the page's sign-in does not reach your server |
| `INTERNAL` | Your server's own credential or permission; the SDK logs the cause |
| No microphone or camera | Browsers allow them on `https://` and `localhost` only |
