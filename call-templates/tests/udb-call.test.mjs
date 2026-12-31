// The browser client against a pretend LiveKit and a pretend server: what a
// person goes through in a call. Run: node --test call-templates/tests/udb-call.test.mjs

import { strict as assert } from "node:assert";
import { test } from "node:test";

import { CallError, createCall, httpTransport } from "../udb-call.js";

const names = (list) => Object.fromEntries(list.map((name) => [name, name]));
const RoomEvent = names([
  "ParticipantConnected", "ParticipantDisconnected", "ParticipantNameChanged", "TrackPublished", "TrackUnpublished",
  "LocalTrackPublished", "LocalTrackUnpublished", "TrackMuted", "TrackUnmuted", "ActiveSpeakersChanged",
  "ConnectionQualityChanged", "TrackSubscribed", "TrackUnsubscribed", "Reconnecting", "Reconnected",
  "AudioPlaybackStatusChanged", "Disconnected", "ParticipantMetadataChanged", "ParticipantPermissionsChanged", "DataReceived",
]);

class FakeRoom {
  static last = null;
  constructor() {
    FakeRoom.last = this;
    this.handlers = {};
    this.connections = [];
    this.remoteParticipants = new Map();
    this.canPlaybackAudio = true;
    this.failConnects = 0;
    this.denied = new Set();
    const published = new Map();
    const enable = (source) => async (on) => {
      if (this.denied.has(source)) throw Object.assign(new Error("no"), { name: "NotAllowedError" });
      if (on) published.set(source, { isMuted: false, track: { mediaStreamTrack: `${source}-track` } });
      else published.delete(source);
    };
    this.localParticipant = {
      identity: "me",
      name: "Rina",
      metadata: JSON.stringify({ peer_id: "p1" }),
      isSpeaking: false,
      connectionQuality: "good",
      getTrackPublication: (source) => published.get(source),
      setMicrophoneEnabled: enable("microphone"),
      setCameraEnabled: enable("camera"),
      setScreenShareEnabled: enable("screen_share"),
      publishData: async (bytes, options) => void this.sent.push([new TextDecoder().decode(bytes), options]),
      sendFile: async (file, options) => void this.sent.push([file.name, options]),
    };
    this.sent = [];
    this.streams = {};
  }
  on(event, handler) {
    assert.ok(event, "an event livekit-client does not have");
    (this.handlers[event] ??= []).push(handler);
  }
  registerByteStreamHandler(topic, handler) {
    this.streams[topic] = handler;
  }
  emit(event, ...args) {
    for (const handler of this.handlers[event] ?? []) handler(...args);
  }
  async connect(url, token, options) {
    if (this.failConnects > 0) {
      this.failConnects--;
      throw new Error("could not establish signal connection");
    }
    this.connections.push({ url, token, options });
  }
  async disconnect() {}
}

const livekit = {
  Room: FakeRoom,
  RoomEvent,
  DisconnectReason: { DUPLICATE_IDENTITY: 2, PARTICIPANT_REMOVED: 4, ROOM_DELETED: 5, SIGNAL_CLOSE: 9 },
  Track: { Source: { Microphone: "microphone", Camera: "camera", ScreenShare: "screen_share" } },
};

function memory() {
  const map = new Map();
  return { map, getItem: (k) => map.get(k) ?? null, setItem: (k, v) => map.set(k, v), removeItem: (k) => map.delete(k) };
}

/** Answers from a script per step; the last answer of a step repeats. */
function serverOf(script) {
  const asked = [];
  const step = (name) => async (body) => {
    asked.push([name, body]);
    const answers = script[name] ?? [];
    const answer = answers.length > 1 ? answers.shift() : answers[0];
    if (answer instanceof Error) throw answer;
    return typeof answer === "function" ? answer() : (answer ?? {});
  };
  return { asked, join: step("join"), resume: step("resume"), guestJoin: step("guestJoin"), guestResume: step("guestResume"), leave: step("leave"), control: step("control") };
}

const grant = (n = 1, more = {}) => ({
  room_id: "r1", peer_id: `p${n}`, sfu_url: "wss://calls.example", sfu_token: `media-${n}`, sfu_token_expires_at: 0,
  ice_servers: [], resume_token: `udbrs_p${n}.k`, ...more,
});
const refused = (code) => new CallError(code, code.toLowerCase(), 409);
const steps = (server) => server.asked.map(([name]) => name);

function callWith(script, options = {}) {
  const transport = serverOf(script);
  const storage = options.storage ?? memory();
  const call = createCall({ livekit, roomId: options.guestToken ? undefined : "r1", displayName: "Rina", waitPollMs: 5, ...options, transport, storage });
  return { call, transport, storage, room: FakeRoom.last };
}

async function until(call, state) {
  for (let i = 0; i < 400 && call.getSnapshot().state !== state; i++) await new Promise((resolve) => setTimeout(resolve, 5));
  assert.equal(call.getSnapshot().state, state);
}

test("joining connects the media server with what the server gave", async () => {
  const { call, room, transport, storage } = callWith({ join: [grant()] });
  const states = [];
  call.subscribe(() => states.at(-1) === call.getSnapshot().state || states.push(call.getSnapshot().state));
  await call.join();
  assert.deepEqual(transport.asked, [["join", { room_id: "r1", display_name: "Rina" }]]);
  assert.deepEqual(room.connections, [{ url: "wss://calls.example", token: "media-1", options: {} }]);
  const now = call.getSnapshot();
  assert.deepEqual(states, ["joining", "connected"]);
  assert.deepEqual([now.peerId, now.microphone, now.camera, now.participants.length], ["p1", true, false, 1]);
  assert.equal(call.microphoneTrack, "microphone-track");
  assert.equal(storage.map.get("udb-call:room:r1"), "udbrs_p1.k");
  assert.equal(call.getSnapshot(), now, "the same object until something changes");
});

test("a configured TURN server is used, STUN alone does not replace LiveKit's own", async () => {
  const turn = { urls: ["turn:t.example"], username: "u", credential: "c" };
  const { call, room } = callWith({ join: [grant(1, { ice_servers: [{ urls: ["stun:s.example"] }, turn] })] }, { rtcConfig: { iceTransportPolicy: "relay" } });
  await call.join();
  assert.deepEqual(room.connections[0].options, {
    rtcConfig: { iceTransportPolicy: "relay", iceServers: [turn] },
  });
});

test("a reload comes back as the same participant", async () => {
  const storage = memory();
  await callWith({ join: [grant()] }, { storage }).call.join();
  const again = callWith({ resume: [grant()] }, { storage });
  assert.equal(again.call.canResume, true);
  await again.call.join();
  assert.deepEqual(again.transport.asked, [["resume", { resume_token: "udbrs_p1.k", room_id: "r1" }]]);
});

test("a reload after the place is gone joins anew", async () => {
  const storage = memory();
  storage.setItem("udb-call:room:r1", "udbrs_old.k");
  const { call, transport } = callWith({ resume: [refused("CALL_ENDED")], join: [grant(2)] }, { storage });
  await call.join();
  assert.deepEqual(steps(transport), ["resume", "join"]);
  assert.equal(storage.map.get("udb-call:room:r1"), "udbrs_p2.k");
});

test("a lost connection comes back as the same participant, with the microphone as it was", async () => {
  const { call, room, transport } = callWith({ join: [grant()], resume: [new CallError("NETWORK", "offline"), grant()] });
  await call.join();
  await call.setMicrophone(false);
  room.emit(RoomEvent.Reconnecting);
  assert.equal(call.getSnapshot().state, "reconnecting");
  room.emit(RoomEvent.Reconnected);
  assert.equal(call.getSnapshot().state, "connected");
  room.emit(RoomEvent.Disconnected, livekit.DisconnectReason.SIGNAL_CLOSE);
  assert.equal(call.getSnapshot().state, "reconnecting");
  await until(call, "connected");
  assert.deepEqual(steps(transport), ["join", "resume", "resume"]);
  assert.equal(call.getSnapshot().microphone, false);
});

test("a failed media connection is tried again in the same place", async () => {
  const { call, room, transport } = callWith({ join: [grant()], resume: [grant()] });
  room.failConnects = 1;
  await call.join();
  assert.deepEqual(steps(transport), ["join", "resume"]);
  assert.equal(room.connections.length, 1);
});

test("someone who was removed is out and does not walk in again", async () => {
  const { call, room, transport, storage } = callWith({ join: [grant()], resume: [refused("CALL_ENDED")] });
  await call.join();
  room.emit(RoomEvent.Disconnected, livekit.DisconnectReason.PARTICIPANT_REMOVED);
  await until(call, "ended");
  assert.equal(call.getSnapshot().endedReason, "closed");
  assert.deepEqual(steps(transport), ["join", "resume"]);
  assert.equal(storage.map.size, 0);
});

test("the same place opened in a copied tab ends this one quietly", async () => {
  const { call, room, transport } = callWith({ join: [grant()] });
  await call.join();
  room.emit(RoomEvent.Disconnected, livekit.DisconnectReason.DUPLICATE_IDENTITY);
  assert.deepEqual([call.getSnapshot().state, call.getSnapshot().endedReason], ["ended", "replaced"]);
  assert.deepEqual(steps(transport), ["join"], "the other tab keeps the place");
});

test("hanging up gives the place back once", async () => {
  const { call, room, transport, storage } = callWith({ join: [grant()] });
  await call.join();
  await call.leave();
  room.emit(RoomEvent.Disconnected, 1);
  assert.deepEqual(transport.asked.at(-1), ["leave", { resume_token: "udbrs_p1.k" }]);
  assert.deepEqual([steps(transport), storage.map.size], [["join", "leave"], 0]);
  assert.deepEqual([call.getSnapshot().state, call.getSnapshot().endedReason], ["ended", "left"]);
});

test("hanging up while the server still answers leaves nobody behind", async () => {
  let answer;
  const { call, room, transport, storage } = callWith({ join: [() => new Promise((resolve) => (answer = resolve))] });
  const joining = call.join();
  await call.leave();
  answer(grant());
  await joining;
  assert.deepEqual(steps(transport), ["join", "leave"]);
  assert.deepEqual([room.connections.length, storage.map.size, call.getSnapshot().state], [0, 0, "ended"]);
});

test("a guest waits for a member, is let in, and waits again when the last member leaves", async () => {
  const storage = memory();
  const { call, room, transport } = callWith(
    {
      guestJoin: [refused("NO_MEMBER_PRESENT"), refused("NO_MEMBER_PRESENT"), grant()],
      guestResume: [refused("NO_MEMBER_PRESENT"), grant()],
    },
    { guestToken: "udbgp_1.secret", storage },
  );
  const joining = call.join();
  await until(call, "waiting");
  await joining;
  assert.equal(call.getSnapshot().state, "connected");
  assert.deepEqual([...storage.map.keys()], ["udb-call:guest:udbgp_1"], "the secret is not in a key");
  room.emit(RoomEvent.Disconnected, livekit.DisconnectReason.PARTICIPANT_REMOVED);
  await until(call, "waiting");
  await until(call, "connected");
  assert.deepEqual(steps(transport), ["guestJoin", "guestJoin", "guestJoin", "guestResume", "guestResume"]);
});

test("a refusal says why and is not repeated", async () => {
  const { call, transport } = callWith({ join: [refused("ROOM_FULL")] });
  await assert.rejects(call.join(), { code: "ROOM_FULL" });
  assert.deepEqual([call.getSnapshot().endedReason, call.getSnapshot().error.code], ["refused", "ROOM_FULL"]);
  assert.equal(transport.asked.length, 1);
});

test("a refused microphone does not keep a person out", async () => {
  const { call, room } = callWith({ join: [grant()] });
  room.denied.add("microphone");
  await call.join();
  const now = call.getSnapshot();
  assert.deepEqual([now.state, now.microphone, now.deviceError.kind, now.deviceError.code], ["connected", false, "microphone", "DENIED"]);
});

test("the others appear with their names, guests as guests", async () => {
  const { call, room } = callWith({ join: [grant()] });
  await call.join();
  room.remoteParticipants.set("x", {
    identity: "x", name: "Omar", metadata: '{"peer_id":"p2","guest":true}', isSpeaking: true, connectionQuality: "poor",
    getTrackPublication: (source) => (source === "camera" ? { isMuted: false, track: "video" } : undefined),
  });
  room.emit(RoomEvent.ParticipantConnected);
  const omar = call.getSnapshot().participants[1];
  assert.deepEqual([omar.id, omar.name, omar.guest, omar.speaking, omar.cameraTrack, omar.microphone], ["p2", "Omar", true, true, "video", false]);
});

test("the http transport sends JSON and turns answers into codes", async () => {
  const real = globalThis.fetch;
  const sent = [];
  let next;
  globalThis.fetch = async (url, init) => {
    sent.push([url, init]);
    return next();
  };
  try {
    const transport = httpTransport("/calls/", { headers: { "x-csrf": "1" } });
    next = () => new Response(JSON.stringify(grant()));
    assert.equal((await transport.guestJoin({ guest_token: "g" })).peer_id, "p1");
    assert.equal(sent[0][0], "/calls/guest/join");
    assert.deepEqual([sent[0][1].method, sent[0][1].headers], ["POST", { "content-type": "application/json", "x-csrf": "1" }]);
    next = () => new Response('{"error":{"code":"ROOM_FULL","message":"full"}}', { status: 409 });
    await assert.rejects(transport.join({}), { code: "ROOM_FULL", message: "full", status: 409 });
    next = () => new Response("<html>login</html>", { status: 401 });
    await assert.rejects(transport.join({}), { code: "UNAUTHENTICATED" });
    next = () => new Response("bad gateway", { status: 502 });
    await assert.rejects(transport.join({}), { code: "UNAVAILABLE" });
    next = () => Promise.reject(new TypeError("failed to fetch"));
    await assert.rejects(transport.join({}), { code: "NETWORK" });
  } finally {
    globalThis.fetch = real;
  }
});

const waiting = { room_id: "r1", peer_id: "p1", waiting: true, resume_token: "udbrs_p1.k" };

for (const storage of [memory(), null]) {
  test(`someone who waits for a host asks for the same place (storage ${storage ? "works" : "is blocked"})`, async () => {
    const { call, transport, room } = callWith({ join: [waiting], resume: [waiting, waiting, grant()] }, { storage });
    const seen = [];
    call.subscribe(() => seen.push([call.getSnapshot().state, call.getSnapshot().waitingFor].join()));
    if (storage === null) call.storage = null;
    await call.join();
    assert.deepEqual(steps(transport), ["join", "resume", "resume", "resume"]);
    assert.ok(transport.asked.slice(1).every(([, body]) => body.resume_token === "udbrs_p1.k"));
    assert.ok(seen.includes("waiting,host"));
    assert.equal(call.getSnapshot().waitingFor, null);
    assert.equal(room.connections.length, 1);
  });
}

test("turned away, removed and replaced end the call with their own reason", async () => {
  for (const [code, reason] of [["ADMISSION_DENIED", "denied"], ["REMOVED", "removed"], ["REPLACED", "replaced"]]) {
    const { call, storage, transport } = callWith({ join: [waiting], resume: [refused(code)] });
    await assert.rejects(call.join(), { code });
    assert.equal(call.getSnapshot().endedReason, reason);
    assert.equal(storage.map.size, 0);
    assert.deepEqual(steps(transport), ["join", "resume"], "no second try");
  }
});

test("leaving while waiting gives the place in the queue back", async () => {
  const { call, transport } = callWith({ join: [waiting], resume: [waiting] });
  const joining = call.join();
  await until(call, "waiting");
  await call.leave();
  await joining;
  assert.deepEqual(transport.asked.at(-1), ["leave", { resume_token: "udbrs_p1.k" }]);
  assert.equal(call.getSnapshot().state, "ended");
});

test("a second device is refused and may take over", async () => {
  const { call, transport } = callWith({ join: [refused("ALREADY_IN_CALL"), grant(2)] });
  await assert.rejects(call.join(), { code: "ALREADY_IN_CALL" });
  assert.equal(call.getSnapshot().endedReason, "refused");
  await call.takeOver();
  assert.equal(call.getSnapshot().state, "connected");
  assert.deepEqual(transport.asked.map(([, body]) => body.take_over), [undefined, true]);
});

test("a host sees who waits, decides, and stops looking when no longer a host", async () => {
  const guest = { id: "p9", name: "Guest", role: "guest", state: "waiting" };
  const { call, transport, room } = callWith(
    { join: [grant()], control: [{ people: [guest] }, { people: [{ ...guest, state: "connecting" }] }, { people: [guest] }] },
    { peoplePollMs: 100000 },
  );
  room.localParticipant.metadata = JSON.stringify({ peer_id: "p1", role: "host" });
  await call.join();
  await new Promise((resolve) => setTimeout(resolve, 5));
  assert.equal(call.getSnapshot().role, "host");
  assert.deepEqual(call.getSnapshot().waitingPeople, [guest]);
  await call.admit("p9");
  assert.deepEqual(transport.asked.at(-1), ["control", { room_id: "r1", resume_token: "udbrs_p1.k", action: "admit", peer_id: "p9" }]);
  assert.deepEqual(call.getSnapshot().waitingPeople, []);
  // The broker's note, which no participant can send in its name.
  const asked = transport.asked.length;
  room.emit("DataReceived", new Uint8Array(), { identity: "someone" }, 0, "udb.calls");
  assert.equal(transport.asked.length, asked);
  room.emit("DataReceived", new Uint8Array(), undefined, 0, "udb.calls");
  assert.equal(transport.asked.length, asked + 1);
  room.localParticipant.metadata = JSON.stringify({ peer_id: "p1", role: "member" });
  room.emit("ParticipantMetadataChanged");
  assert.deepEqual([call.getSnapshot().role, call.getSnapshot().waitingPeople, call.peoplePoll], ["member", [], null]);
  await call.leave();
});

test("messages and photos reach the snapshot, foreign data does not", async () => {
  const { call, room } = callWith({ join: [grant()] }, { maxFileBytes: 4 });
  await call.join();
  const other = { identity: "x", name: "Bo", metadata: JSON.stringify({ peer_id: "p2" }) };
  room.remoteParticipants.set("x", { ...other, getTrackPublication: () => undefined });
  await call.sendMessage("  hello ");
  await call.sendMessage(" ");
  assert.deepEqual([room.sent.length, room.sent[0][1]], [1, { reliable: true, topic: "udb.chat" }]);
  const data = (text) => new TextEncoder().encode(text);
  room.emit("DataReceived", data('{"id":"m1","text":"hi","at":5}'), other, 0, "udb.chat");
  room.emit("DataReceived", data("not json"), other, 0, "udb.chat");
  room.emit("DataReceived", data('{"text":"other app"}'), other, 0, "another-topic");
  const stream = (bytes, size) => ({
    info: { name: "x-ray.png", mimeType: "image/png", size },
    async *[Symbol.asyncIterator]() {
      yield new Uint8Array(bytes);
    },
  });
  await room.streams["udb.file"](stream(3, 3), { identity: "x" });
  await room.streams["udb.file"](stream(9, 3), { identity: "x" }); // larger than it says
  await room.streams["udb.file"](stream(3, 900), { identity: "x" });
  const got = call.getSnapshot().messages.map(({ from, isLocal, text, file }) => [from.id, isLocal, text, file?.name ?? null, file?.size ?? 0]);
  assert.deepEqual(got, [["p1", true, "hello", null, 0], ["p2", false, "hi", null, 0], ["p2", false, "", "x-ray.png", 3]]);
  await assert.rejects(call.sendFile({ name: "big", size: 5, type: "" }), { code: "FILE_TOO_LARGE" });
});
