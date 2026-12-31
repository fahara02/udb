// `udb vault ui` in a real browser: what each person sees, and what the page keeps.
// Needs the page at PAGE and page.json of smoke.py in WORK.
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";

const { chromium } = createRequire(process.env.PLAYWRIGHT_FROM || import.meta.url)("playwright");
const page_ = process.env.PAGE;
const people = JSON.parse(readFileSync(`${process.env.WORK}/page.json`, "utf8"));
let passed = 0;
const check = (what, holds, got) => {
  if (!holds) { console.error(`FAILED: ${what}`, got ?? ""); process.exit(1); }
  passed += 1; console.log(`ok  ${what}`);
};

const browser = await chromium.launch();
const problems = [];
async function open() {
  const context = await browser.newContext();
  const page = await context.newPage();
  page.on("pageerror", (error) => problems.push(String(error)));
  page.on("console", (line) => { if (/Content Security/i.test(line.text())) problems.push(line.text()); });
  await page.goto(page_);
  return { context, page };
}
async function signIn(page, person, password) {
  await page.fill("[name=tenant]", people.tenant);
  await page.fill("[name=project]", "billing");
  await page.fill("[name=username]", person.username);
  await page.fill("[name=password]", password ?? person.password);
  await page.click("text=Sign in >> nth=-1");
}

const { context, page } = await open();
await signIn(page, people.admin, "Wrong-Password-1!");
await page.waitForSelector("#notes .bad");
check("a wrong password is refused with a message", await page.isVisible("[name=password]"));
await signIn(page, people.admin);
await page.waitForSelector("text=env/billing/prod/ai/OPENAI_API_KEY");
check("an administrator sees every secret", await page.isVisible("text=env/billing/prod/postgres/PG_DSN"));

await page.click("text=New secret");
await page.fill("dialog [name=name]", "page/first");
await page.fill("dialog [name=value]", "line one\nline <b>two</b>");
await page.click("dialog button.main");
await page.waitForSelector("table >> text=page/first");
const row = page.locator("tr", { hasText: "page/first" });
await row.locator("text=Show").click();
const shown = await page.textContent("dialog code");
check("a stored value comes back unchanged and as text", shown === "line one\nline <b>two</b>", shown);
await page.click("dialog >> text=Close");
check("a closed value is gone from the page", !(await page.content()).includes("line one"));

await page.click("table >> text=page/first");
await page.click("dialog >> text=New version");
await page.fill("dialog [name=value]", "newer");
await page.click("dialog button.main");
await page.waitForSelector("text=Stored, version 2.");
await page.click("table >> text=page/first");
await page.click("dialog >> text=Delete");
await page.waitForSelector("text=It can be brought back");
await page.click("table >> text=page/first");
await page.click("dialog >> text=Bring back");
await page.waitForSelector("text=It is back.");
await page.click("table >> text=page/first");
await page.click("dialog >> text=Destroy");
await page.fill("dialog [name=confirm]", "something else");
await page.click("dialog button.bad");
await page.waitForSelector("text=That is not the name.");
await page.fill("dialog [name=confirm]", "page/first");
await page.click("dialog button.bad");
await page.waitForSelector("text=Destroyed.");
check("a secret can be renewed, deleted, brought back and destroyed", true);

await page.click("nav >> text=Keys");
await page.locator("tr", { hasText: "billing/cards" }).locator("text=Encrypt").click();
await page.fill("dialog [name=text]", "4111");
await page.click("dialog button.main");
const sealed = await page.textContent("dialog code");
await page.click("dialog >> text=Close");
await page.locator("tr", { hasText: "billing/cards" }).locator("text=Decrypt").click();
await page.fill("dialog [name=text]", sealed);
await page.click("dialog button.main");
await page.waitForSelector("dialog code");
check("a key encrypts and decrypts", (await page.textContent("dialog code")) === "4111" && sealed !== "4111");
await page.click("dialog >> text=Close");

const kept = await page.evaluate(() => [document.cookie, localStorage.length, sessionStorage.length, location.href]);
check("the browser keeps nothing a script can read", kept[0] === "" && !kept[1] && !kept[2] && !kept[3].includes("page/first"), kept);
const [cookie] = await context.cookies();
check("the cookie is hidden from scripts and other sites", cookie.httpOnly && cookie.sameSite === "Strict", cookie);
await page.reload();
await page.waitForSelector("nav");
check("a reload keeps the sign-in", true);

const foreign = await fetch(`${page_}api/secrets`, {
  method: "POST",
  headers: { "content-type": "application/json", origin: "http://evil.example.com", "x-udb-vault": "1", cookie: `${cookie.name}=${cookie.value}` },
  body: "{}",
});
check("another site cannot use the sign-in", foreign.status === 403, foreign.status);
await page.setViewportSize({ width: 375, height: 700 });
const wide = await page.evaluate(() => document.documentElement.scrollWidth - innerWidth);
check("it fits a phone", wide <= 0, wide);
if (process.env.SHOTS) await page.screenshot({ path: `${process.env.SHOTS}/phone.png` });
await page.setViewportSize({ width: 1200, height: 800 });
if (process.env.SHOTS) await page.screenshot({ path: `${process.env.SHOTS}/admin.png` });

const second = await open();
await signIn(second.page, people.dana);
await second.page.waitForSelector("text=env/billing/prod/postgres/PG_DSN");
const text = await second.page.content();
check("a database engineer does not see the AI keys", !text.includes("OPENAI") && !text.includes("page/"), "");
check("and gets no button their scopes do not allow", !(await second.page.isVisible("text=New secret")) && !(await second.page.isVisible("nav >> text=Keys")));
if (process.env.SHOTS) await second.page.screenshot({ path: `${process.env.SHOTS}/dana.png` });

await page.click("text=Sign out");
await page.waitForSelector("[name=password]");
const after = await fetch(`${page_}api/secrets`, {
  method: "POST",
  headers: { "content-type": "application/json", origin: new URL(page_).origin, "x-udb-vault": "1", cookie: `${cookie.name}=${cookie.value}` },
  body: "{}",
});
check("a signed-out session is worth nothing", after.status === 401, after.status);
check("the page ran without a fault", problems.length === 0, problems);
await browser.close();
console.log(`${passed} checks passed`);
