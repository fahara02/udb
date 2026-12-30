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
      return { displayName: person };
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

const browser = await chromium.launch({
  args: ["--use-fake-device-for-media-stream", "--use-fake-ui-for-media-stream", "--autoplay-policy=no-user-gesture-required"],
});

async function open(name, query, signedIn = true) {
  const context = await browser.newContext();
  if (signedIn) await context.addCookies([{ name: "person", value: name, url: origin }]);
  const page = await context.newPage();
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
        const { state, endedReason, error, deviceError, peerId, participants } = call.getSnapshot();
        return { state, endedReason, error: error?.code, detail: error?.message, deviceError, peerId, others: participants.slice(1).map((p) => [p.name, p.guest]) };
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
  assert.deepEqual((await rina.now()).others, [["Guest", true]]);
  await hears(rina, guest);
  await hears(guest, rina);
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
  console.log("calls smoke passed");
} catch (error) {
  failed = error;
  console.error(error);
  for (const who of people) console.error(who.name, await who.now().catch((cause) => cause.message));
} finally {
  await browser.close();
  web.close();
  udb.close();
}
process.exit(failed ? 1 : 0);
