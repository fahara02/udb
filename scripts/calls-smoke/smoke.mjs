// A whole call with nothing pretended: broker, LiveKit server, the SDK's calls
// handler, the client `udb gen calls` writes, and Chromium sending picture and
// sound. See README.md for the settings.

import { strict as assert } from "node:assert";
import { execSync } from "node:child_process";
import { readFileSync } from "node:fs";
import http from "node:http";
import { createRequire } from "node:module";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { chromium } from "playwright";

const here = path.dirname(fileURLToPath(import.meta.url));
const { CallRefusal, UdbProject, createCallsHandler, nodeCallsHandler } = createRequire(import.meta.url)(
  path.join(here, "../../sdk/typescript/dist/index.js"),
);
const env = (name, fallback) => process.env[name] ?? fallback;

const udb = await UdbProject.connectEnterprise({
  target: env("UDB_CALLS_DATA", "127.0.0.1:50081"),
  authTarget: env("UDB_CALLS_NATIVE", "127.0.0.1:50082"),
  webrtcTarget: env("UDB_CALLS_NATIVE", "127.0.0.1:50082"),
  tenantCode: env("UDB_CALLS_TENANT", "sfu-smoke"),
  username: env("UDB_CALLS_USERNAME", "sfu_smoke"),
  password: env("UDB_CALLS_PASSWORD", "CorrectHorse1!"),
  projectId: env("UDB_CALLS_PROJECT", "default"),
  purpose: "calls-smoke",
});

const files = {
  "/": [path.join(here, "page.html"), "text/html"],
  "/udb-call.js": [path.join(here, "../../call-templates/udb-call.js"), "text/javascript"],
  "/livekit-client.mjs": [path.join(here, "node_modules/livekit-client/dist/livekit-client.esm.mjs"), "text/javascript"],
};
const calls = nodeCallsHandler(
  createCallsHandler({
    webrtc: udb.webrtc,
    authorize(request) {
      const person = /person=(\w+)/.exec(request.headers.get("cookie") ?? "")?.[1];
      if (!person) throw new CallRefusal("UNAUTHENTICATED");
      // Hana and Hugo are hosts. Everyone is in a call on one device.
      return { displayName: person, personId: person, role: /^H/.test(person) ? "host" : "member" };
    },
  }),
);
const web = http.createServer((req, res) => {
  const url = new URL(req.url, "http://web");
  if (url.pathname.startsWith("/calls/")) return void calls(req, res);
  const file = files[url.pathname];
  if (!file) return void res.writeHead(404).end();
  res.writeHead(200, { "content-type": file[1] }).end(readFileSync(file[0]));
});
await new Promise((resolve) => web.listen(0, "127.0.0.1", resolve));
const origin = `http://127.0.0.1:${web.address().port}`;

// A browser of their own for everyone: two pages of one browser share Chrome's
// test camera, which can stop for both when they reopen it at the same moment.
const browsers = [];

async function open(name, query, signedIn = true) {
  const browser = await chromium.launch({
    args: ["--use-fake-device-for-media-stream", "--use-fake-ui-for-media-stream", "--autoplay-policy=no-user-gesture-required"],
  });
  browsers.push(browser);
  const context = await browser.newContext();
  if (signedIn) await context.addCookies([{ name: "person", value: name, url: origin }]);
  return tab(name, query, await context.newPage());
}

async function tab(name, query, page) {
  page.on("pageerror", (error) => console.log(`[${name}] page error: ${error.message}`));
  const load = async () => {
    await page.goto(`${origin}/?${new URLSearchParams({ name, ...query })}`);
    await page.waitForFunction(() => window.ready);
  };
  await load();
  return {
    name,
    page,
    load,
    join: () => page.evaluate(() => void call.join().catch(() => {})),
    now: () =>
      page.evaluate(() => {
        const { state, endedReason, error, deviceError, peerId, participants, role, microphone, camera, waitingFor, waitingPeople, messages } = call.getSnapshot();
        return { role, microphone, camera, waitingFor, waitingPeople, messages, state, endedReason, error: error?.code, detail: error?.message, deviceError, peerId, others: participants.slice(1).map((p) => [p.name, p.guest]) };
      }),
    received: () => page.evaluate(() => received()),
  };
}

async function until(what, check, seconds = 40) {
  const deadline = Date.now() + seconds * 1000;
  let last;
  while (Date.now() < deadline) {
    try {
      last = await check();
      if (last === true) return;
    } catch (error) {
      last = error;
    }
    await new Promise((resolve) => setTimeout(resolve, 300));
  }
  throw new Error(`${what}: not within ${seconds} s; last: ${last instanceof Error ? last.message : JSON.stringify(last)}`);
}

const state = (who, wanted) => until(`${who.name} is ${wanted}`, async () => {
  const now = await who.now();
  return now.state === wanted || now;
});

/** Picture and sound of `from` arrive at `who`, and keep arriving. */
async function hears(who, from) {
  let before;
  await until(`${who.name} sees and hears ${from.name}`, async () => {
    const now = (await who.received())[from.name];
    const flows = before && now && now.frames > before.frames && now.samples > before.samples;
    before = now;
    return flows || now || {};
  });
}

const count = async (roomId) => (await udb.webrtc.room.getRoom(roomId)).room.participant_count;
const counted = (roomId, wanted) => until(`${wanted} counted`, async () => {
  const now = await count(roomId);
  return now === wanted || now;
}, 90);

/** Seconds until `check` holds, with the limit a person would still accept. */
async function within(limit, what, check) {
  const started = Date.now();
  await until(what, check);
  const seconds = (Date.now() - started) / 1000;
  console.log(`  ${what}: ${seconds.toFixed(1)} s`);
  assert.ok(seconds <= limit, `${what} took ${seconds} s, more than ${limit}`);
}
const LIMIT = Number(env("UDB_CALLS_LIMIT_SECONDS", "10"));
/** A new picture of `from` is decoded at `who`. */
async function picture(who, from) {
  const frames = async () => (await who.received())[from.name]?.frames ?? 0;
  const before = await frames();
  return async () => (await frames()) > before;
}

/** What goes wrong in real calls: hosts who drop, copied tabs, old links. */
async function edges() {
  const { room_id: roomId } = await udb.webrtc.room.createRoom({ name: "edges", max_participants: 6 });
  const pass = await udb.webrtc.room.createGuestPass({ room_id: roomId, label: "short", needs_admission: true, ttl_seconds: 90 });
  const expires = Date.now() + 90000;
  const is = (who, what, check) => until(`${who.name}: ${what}`, async () => {
    const now = await who.now();
    return check(now) === true || now;
  });

  step("with no host in the call a guest goes on waiting; members are in at once");
  const guest = await open("Visitor", { guest: pass.guest_token }, false);
  const rina = await open("Rina", { room: roomId });
  people.push(guest, rina);
  await guest.join();
  await rina.join();
  await state(rina, "connected");
  await new Promise((resolve) => setTimeout(resolve, 3000));
  assert.equal((await guest.now()).waitingFor, "host");

  step("two hosts admit the same guest at the same moment");
  const [hana, hugo] = [await open("Hana", { room: roomId }), await open("Hugo", { room: roomId })];
  people.push(hana, hugo);
  await Promise.all([hana.join(), hugo.join()]);
  for (const host of [hana, hugo]) await is(host, "sees who waits", (now) => now.waitingPeople.length === 1);
  const waiting = (await hana.now()).waitingPeople[0].id;
  await Promise.all([hana, hugo].map((host) => host.page.evaluate((id) => call.admit(id), waiting)));
  await state(guest, "connected");
  await counted(roomId, 4);

  step("a host drops out, the call goes on");
  await hana.page.context().close();
  await hears(rina, guest);
  await counted(roomId, 3);
  assert.equal((await guest.now()).state, "connected");

  step("a copied tab takes the place over, the first tab ends");
  const [page] = await Promise.all([rina.page.waitForEvent("popup"), rina.page.evaluate(() => void window.open(location.href))]);
  const copy = await tab("Rina", { room: roomId }, page);
  people.push(copy);
  await copy.join();
  await state(copy, "connected");
  await is(rina, "ends", (now) => now.state === "ended" && now.endedReason === "replaced");
  await hears(hugo, copy);
  await counted(roomId, 3);

  // The browser's own offline switch leaves sound and picture alone.
  if (process.env.UDB_CALLS_PAUSE_LIVEKIT) {
    step("nothing reaches the media server for 5 seconds");
    execSync(process.env.UDB_CALLS_PAUSE_LIVEKIT, { stdio: "inherit" });
    await new Promise((resolve) => setTimeout(resolve, 2000));
    const again = await picture(hugo, copy);
    await new Promise((resolve) => setTimeout(resolve, 3000));
    assert.equal(await again(), false, "the picture went on: nothing was cut off");
    execSync(process.env.UDB_CALLS_UNPAUSE_LIVEKIT, { stdio: "inherit" });
    await within(LIMIT, "back to a picture", again);
    for (const who of [copy, hugo, guest]) await state(who, "connected");
    await hears(copy, hugo);
  }

  step("the link runs out during the call: who is in stays, nobody new comes in");
  await new Promise((resolve) => setTimeout(resolve, Math.max(0, expires - Date.now()) + 3000));
  assert.equal((await guest.now()).state, "connected");
  await hears(hugo, guest);
  const late = await open("Late", { guest: pass.guest_token }, false);
  people.push(late);
  await late.join();
  await is(late, "is told", (now) => now.state === "ended" && now.error === "GUEST_PASS_EXPIRED");

  step("from joining to the first picture");
  const omar = await open("Omar", { room: roomId });
  people.push(omar);
  const first = await picture(omar, hugo);
  await omar.join();
  await within(LIMIT, "first picture", first);
  await udb.webrtc.room.closeRoom(roomId);
}

/** One join after the other into a call of two; how long until the first picture. */
async function joins(times) {
  const { room_id: roomId } = await udb.webrtc.room.createRoom({ name: "joins", max_participants: 3 });
  const hugo = await open("Hugo", { room: roomId });
  const omar = await open("Omar", { room: roomId });
  people.push(hugo, omar);
  await hugo.join();
  await state(hugo, "connected");
  const all = { connected: [], picture: [] };
  for (let round = 0; round < times; round++) {
    const measured = await omar.page.evaluate(async () => {
      const started = performance.now();
      const since = async (check) => {
        while (!(await check())) await new Promise((resolve) => setTimeout(resolve, 20));
        return performance.now() - started;
      };
      void call.join();
      const connected = await since(() => call.getSnapshot().state === "connected");
      const picture = await since(async () => Object.values(await received()).some((from) => from.frames > 0));
      await call.leave();
      return { connected, picture };
    });
    for (const stage of Object.keys(all)) all[stage].push(measured[stage]);
    await counted(roomId, 1);
  }
  for (const [stage, values] of Object.entries(all)) {
    values.sort((a, b) => a - b);
    const at = (part) => (values[Math.min(values.length - 1, Math.ceil(values.length * part) - 1)] / 1000).toFixed(2);
    console.log(`  ${stage}: p50 ${at(0.5)} s, p95 ${at(0.95)} s of ${times}`);
  }
  assert.ok(all.picture.at(-1) / 1000 <= LIMIT, "a first picture took too long");
  await udb.webrtc.room.closeRoom(roomId);
}

/** A call with a host: who gets in, on which device, and what the host decides. */
async function hosted() {
  const { room_id: roomId } = await udb.webrtc.room.createRoom({ name: "hosted", max_participants: 5 });
  const pass = await udb.webrtc.room.createGuestPass({ room_id: roomId, label: "link", needs_admission: true });
  const is = (who, what, check) => until(`${who.name}: ${what}`, async () => {
    const now = await who.now();
    return check(now) === true || now;
  });
  const act = (who, ...args) => who.page.evaluate(([name, ...rest]) => call[name](...rest), args);

  step("a guest link lets nobody in by itself; the host does");
  const guest = await open("Visitor", { guest: pass.guest_token }, false);
  people.push(guest);
  await guest.join();
  await is(guest, "waits for the host", (now) => now.state === "waiting" && now.waitingFor === "host");
  const host = await open("Hana", { room: roomId });
  people.push(host);
  await host.join();
  await is(host, "sees who waits", (now) => now.role === "host" && now.waitingPeople.length === 1);
  assert.equal(await count(roomId), 1);
  await act(host, "admit", (await host.now()).waitingPeople[0].id);
  await state(guest, "connected");
  await hears(host, guest);
  await hears(guest, host);

  step("a second guest is turned away");
  const other = await open("Stranger", { guest: pass.guest_token }, false);
  people.push(other);
  await other.join();
  await is(host, "sees the second", (now) => now.waitingPeople.length === 1);
  await act(host, "deny", (await host.now()).waitingPeople[0].id);
  await is(other, "is told", (now) => now.state === "ended" && now.endedReason === "denied");

  step("messages and a photo");
  await act(host, "sendMessage", "hello");
  await guest.page.evaluate(() => call.sendFile(new File([new Uint8Array(300000)], "photo.png", { type: "image/png" })));
  await is(guest, "reads the message", (now) => now.messages[0]?.text === "hello" && now.messages[0].from.name === "Hana");
  await is(host, "has the photo", (now) => now.messages[1]?.file?.size === 300000 && now.messages[1].from.name === "Visitor");

  step("the host mutes the guest, who can speak again");
  await act(host, "mute", (await guest.now()).peerId);
  await is(guest, "is muted", (now) => now.microphone === false);
  await act(guest, "setMicrophone", true);
  await is(guest, "speaks", (now) => now.microphone === true);

  step("a viewer cannot send, and a page cannot give itself the right");
  const rina = await open("Rina", { room: roomId });
  people.push(rina);
  await rina.join();
  await is(rina, "sends", (now) => now.state === "connected" && now.camera);
  await act(host, "setRole", (await rina.now()).peerId, "viewer");
  await is(rina, "sends nothing", (now) => now.role === "viewer" && !now.camera && !now.microphone);
  await act(rina, "setCamera", true).catch(() => {});
  assert.equal((await rina.now()).camera, false);
  const refused = await act(rina, "remove", (await guest.now()).peerId).then(() => null, (error) => error.message);
  assert.match(refused, /only a host/);

  step("a program listens unseen and stays");
  const tap = await udb.webrtc.peer.joinSession({ room_id: roomId, display_name: "tap", role: "PEER_ROLE_LISTENER" });
  const ear = await open("ear", { room: roomId }, false);
  people.push(ear);
  await ear.page.evaluate(([url, token]) => listen(url, token), [tap.sfu_url, tap.sfu_join_token]);
  await until("the listener hears", async () => (await ear.page.evaluate(() => listened())) > 0);
  assert.deepEqual((await host.now()).others.map(([name]) => name).sort(), ["Rina", "Visitor"]);

  step("a phone whose screen is off for 65 seconds comes back as the same person");
  const before = (await guest.now()).peerId;
  const phone = await guest.page.context().newCDPSession(guest.page);
  await guest.page.context().setOffline(true);
  await phone.send("Page.setWebLifecycleState", { state: "frozen" });
  await new Promise((resolve) => setTimeout(resolve, 65000));
  await guest.page.context().setOffline(false);
  await phone.send("Page.setWebLifecycleState", { state: "active" });
  await state(guest, "connected");
  assert.equal((await guest.now()).peerId, before);
  await hears(host, guest);
  await counted(roomId, 4); // the listener is still there, too

  step("a second device is refused, then takes over; the first one ends");
  const second = await open("Hana", { room: roomId });
  people.push(second);
  await second.join();
  await is(second, "is refused", (now) => now.error === "ALREADY_IN_CALL");
  assert.equal((await host.now()).state, "connected");
  await second.page.evaluate(() => call.takeOver());
  await is(host, "ends", (now) => now.state === "ended" && now.endedReason === "replaced");
  await hears(second, guest);
  await counted(roomId, 4);

  if (process.env.UDB_CALLS_RECORD) {
    step("the call is recorded");
    const started = await udb.webrtc.room.startRoomComposite({ room_id: roomId, options: '{"layout":"speaker"}' });
    const recording = async () => (await udb.webrtc.room.listEgress({ room_id: roomId })).egresses.find((e) => e.egress_id === started.egress_id);
    const reaches = (wanted) => until(`recording ${wanted}`, async () => {
      const now = await recording();
      return now?.status === `EGRESS_STATUS_${wanted}` || now;
    }, 90);
    await reaches("ACTIVE");
    await new Promise((resolve) => setTimeout(resolve, 5000));
    await udb.webrtc.room.stopEgress({ egress_id: started.egress_id });
    await reaches("STOPPED");
    console.log(`  written to ${(await recording()).destination}`);
  }

  step("removed is out; ended is over for everyone");
  await act(second, "remove", before);
  await is(guest, "is out", (now) => now.state === "ended" && now.endedReason === "removed");
  await act(second, "endForAll");
  await is(rina, "is over", (now) => now.state === "ended" && now.endedReason === "closed");
  await is(second, "is over", (now) => now.state === "ended");
}

const step = (text) => console.log(`- ${text}`);
let failed = null;
const people = [];
try {
  const { room_id: roomId } = await udb.webrtc.room.createRoom({ name: "calls smoke", max_participants: 3 });
  const pass = await udb.webrtc.room.createGuestPass({ room_id: roomId, label: "smoke", max_uses: 1, wait_for_member: true });

  step("a guest waits while no member is there");
  const guest = await open("Guest", { guest: pass.guest_token }, false);
  people.push(guest);
  await guest.join();
  await state(guest, "waiting");
  assert.equal(await count(roomId), 0);

  step("a member joins, the guest is let in, both see and hear each other");
  const rina = await open("Rina", { room: roomId });
  people.push(rina);
  await rina.join();
  await state(rina, "connected");
  await state(guest, "connected");
  await hears(rina, guest);
  await hears(guest, rina);
  assert.deepEqual((await rina.now()).others, [["Guest", true]]);
  await counted(roomId, 2);

  step("a page without a sign-in is refused");
  const nobody = await open("Nobody", { room: roomId }, false);
  people.push(nobody);
  await nobody.join();
  await state(nobody, "ended");
  assert.equal((await nobody.now()).error, "UNAUTHENTICATED");

  step("a reload comes back as the same participant");
  const before = (await rina.now()).peerId;
  await rina.load();
  await rina.join();
  await state(rina, "connected");
  assert.equal((await rina.now()).peerId, before);
  await hears(guest, rina);
  await counted(roomId, 2);

  if (process.env.UDB_CALLS_RESTART_BROKER) {
    step("the broker restarts, nobody notices");
    execSync(process.env.UDB_CALLS_RESTART_BROKER, { stdio: "inherit" });
    await hears(guest, rina);
    await counted(roomId, 2);
    assert.equal((await rina.now()).state, "connected");
  }

  if (process.env.UDB_CALLS_RESTART_LIVEKIT) {
    step("the media server restarts, both come back as themselves");
    const ids = [(await rina.now()).peerId, (await guest.now()).peerId];
    execSync(process.env.UDB_CALLS_RESTART_LIVEKIT, { stdio: "inherit" });
    await until("both are back", async () => {
      const [a, b] = [await rina.now(), await guest.now()];
      return (a.state === "connected" && b.state === "connected" && a.others.length === 1 && b.others.length === 1) || [a, b];
    }, 120);
    assert.deepEqual([(await rina.now()).peerId, (await guest.now()).peerId], ids);
    await hears(rina, guest);
    await hears(guest, rina);
    await counted(roomId, 2);
  }

  step("a second member joins; a closed page is counted out by itself");
  const omar = await open("Omar", { room: roomId });
  people.push(omar);
  await omar.join();
  await state(omar, "connected");
  await hears(omar, rina);
  await omar.page.context().close();
  people.pop();
  await counted(roomId, 2);

  step("the member hangs up, the guest waits again and is let in again");
  await rina.page.evaluate(() => call.leave());
  await state(guest, "waiting");
  await counted(roomId, 0);
  await rina.join();
  await state(guest, "connected");
  await hears(rina, guest);

  step("a revoked pass ends the guest's call");
  await udb.webrtc.room.revokeGuestPass({ guest_pass_id: pass.guest_pass.guest_pass_id });
  await state(guest, "ended");
  assert.equal((await guest.now()).error, "GUEST_PASS_REVOKED");
  await counted(roomId, 1);

  step("a closed room ends the member's call");
  await udb.webrtc.room.closeRoom(roomId);
  await state(rina, "ended");
  assert.equal((await rina.now()).endedReason, "closed");
  await guest.page.context().close();
  await nobody.page.context().close();

  await hosted();
  await Promise.all(browsers.splice(0).map((browser) => browser.close()));
  people.length = 0;
  await edges();
  await Promise.all(browsers.splice(0).map((browser) => browser.close()));
  people.length = 0;
  step("joining again and again");
  await joins(Number(env("UDB_CALLS_JOINS", "5")));
  console.log("calls smoke passed");
} catch (error) {
  failed = error;
  console.error(error);
  for (const who of people) console.error(who.name, await who.now().catch((cause) => cause.message));
} finally {
  await Promise.all(browsers.map((browser) => browser.close()));
  web.close();
  udb.close();
}
process.exit(failed ? 1 : 0);
