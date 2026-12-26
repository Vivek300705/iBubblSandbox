import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { after, before, beforeEach, test } from "node:test";
import { canonical, createSandbox, sign } from "./index.js";

const KEY = `ib_pk_${"a1".repeat(32)}`;
let sandbox, receiver, base, hookUrl, events, statuses;

const listen = async (server) => (server.listen(0, "127.0.0.1"), await once(server, "listening"), `http://127.0.0.1:${server.address().port}`);
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
async function until(check) {
  for (const end = Date.now() + 3000; Date.now() < end; await wait(5)) if (await check()) return;
  assert.fail(`still waiting for ${check}`);
}
async function call(method, path, body, key = KEY) {
  const response = await fetch(base + path, { method, headers: { authorization: `Bearer ${key}`, "content-type": "application/json" }, body: body && JSON.stringify(body) });
  const answer = await response.json();
  return { status: response.status, body: answer, error: answer.detail?.error, headers: response.headers };
}
const send = (body) => call("POST", "/v1/messages", { to: "+14155551234", body: "Hi 👍", ...body });
const status = async (id) => (await call("GET", `/v1/messages/${id}`)).body.status;
const typesFor = (id) => events.map((e) => e.event).filter((e) => e.data.message_id === id).map((e) => e.type);

before(async () => {
  receiver = createServer(async (req, res) => {
    let raw = "";
    for await (const chunk of req) raw += chunk;
    events.push({ raw, event: JSON.parse(raw), signature: req.headers["x-ibubbl-signature"] });
    res.writeHead(statuses.shift() ?? 200).end();
  });
  hookUrl = await listen(receiver);
});
after(() => receiver.close());
beforeEach(async () => {
  events = [];
  statuses = [];
  sandbox = createSandbox({ stepMs: 30, queueMs: 80, retryDelays: [5, 5, 5, 5] });
  base = await listen(sandbox);
});
const done = () => (sandbox.close(), sandbox.closeAllConnections?.());

test("signs the test vector from the docs", () => {
  const event = { type: "message.inbound", id: "evt_test123", created_at: 1762800000, data: { message_id: "00000000-0000-0000-0000-000000000001", body: "Hello! 👍" } };
  const body = canonical(event);
  assert.equal(body.length, 159);
  assert.equal(sign(body, `whsec_${"0123456789abcdef".repeat(4)}`, 1762800000), "t=1762800000,v1=86a36838f7b5f62cda7ef2388b3f3c92de119dd521d95db76006504065bc0cff");
  done();
});

test("a message is sent, delivered and reported with signed webhooks", async () => {
  const hook = (await call("POST", "/v1/webhooks", { url: hookUrl })).body;
  const { status: code, body } = await send({ idempotency_key: "a" });
  assert.equal(code, 202);
  assert.equal(body.status, "pending");
  await until(() => events.length === 3);
  assert.deepEqual(events.map((e) => e.event.type), ["message.queued", "message.sent", "message.delivered"]);
  for (const { raw, signature } of events) assert.equal(signature, sign(raw, hook.secret, Number(signature.match(/^t=(\d+)/)[1])));
  assert.match(events[0].raw, /\\ud83d\\udc4d/);
  assert.match(body.created_at, /\.\d{6}Z$/);
  assert.equal((await call("GET", `/v1/webhooks/${hook.id}`)).body.secret, undefined);
  done();
});

test("the last digits of the number choose the result", async () => {
  await call("POST", "/v1/webhooks", { url: hookUrl });
  const ids = {};
  for (const ending of ["0001", "0002", "0003"]) ids[ending] = (await send({ to: `+1415555${ending}`, idempotency_key: ending })).body.id;
  await until(() => events.length === 7);
  assert.deepEqual(typesFor(ids["0001"]), ["message.queued", "message.sent", "message.failed"]);
  assert.deepEqual(typesFor(ids["0002"]), ["message.queued", "message.failed"]);
  assert.deepEqual(typesFor(ids["0003"]), ["message.queued", "message.sent"]);
  assert.equal((await call("GET", `/v1/messages/${ids["0003"]}`)).body.channel, "sms");
  done();
});

test("idempotency keys follow the table in the docs", async () => {
  assert.equal((await send({})).error, "validation_error");
  const first = await send({ idempotency_key: "k" });
  const again = await send({ idempotency_key: "k" });
  assert.deepEqual([again.status, again.body.id], [202, first.body.id]);
  assert.equal((await send({ idempotency_key: "k", body: "other" })).error, "idempotency_conflict");
  assert.equal((await send({ idempotency_key: "k", to: null, contact_id: first.body.contact_id })).error, "idempotency_conflict");
  assert.equal((await send({ idempotency_key: "k", link_preview: false })).body.id, first.body.id);

  const lost = { to: "+14155550002", idempotency_key: "maybe" };
  const { id } = (await send(lost)).body;
  await until(async () => (await status(id)) === "failed");
  const maybe = await send(lost);
  assert.deepEqual([maybe.status, maybe.error, maybe.body.detail.message_id], [409, "may_have_been_sent", id]);

  const dead = { to: "+14155550001", idempotency_key: "released" };
  const failed = (await send(dead)).body.id;
  await until(async () => (await status(failed)) === "failed");
  const fresh = await send(dead);
  assert.equal(fresh.status, 202);
  assert.notEqual(fresh.body.id, failed);

  const cancelled = (await send({ idempotency_key: "c" })).body.id;
  await call("POST", `/v1/messages/${cancelled}/cancel`);
  const replay = await send({ idempotency_key: "c" });
  assert.deepEqual([replay.body.id, replay.body.status], [cancelled, "cancelled"]);
  done();
});

test("a waiting message can be cancelled once, a sent one cannot", async () => {
  await call("POST", "/v1/webhooks", { url: hookUrl, event_types: ["message.cancelled"] });
  const { id } = (await send({ idempotency_key: "a" })).body;
  for (let i = 0; i < 2; i++) assert.equal((await call("POST", `/v1/messages/${id}/cancel`)).body.status, "cancelled");
  await wait(80);
  assert.equal(await status(id), "cancelled");
  assert.deepEqual(events.map((e) => e.event.type), ["message.cancelled"]);
  const sent = (await send({ idempotency_key: "b" })).body.id;
  await until(async () => (await status(sent)) === "delivered");
  assert.equal((await call("POST", `/v1/messages/${sent}/cancel`)).error, "not_cancellable");
  assert.equal((await call("POST", "/v1/messages/nope/cancel")).status, 404);
  done();
});

test("a reply arrives, and STOP blocks the next message", async () => {
  await call("POST", "/v1/webhooks", { url: hookUrl });
  const reply = (body) => call("POST", "/sandbox/reply", { from: "+14155551234", body });
  await reply("please stop sending");
  assert.equal((await send({ idempotency_key: "a" })).status, 202);
  await reply(" Stop ");
  assert.deepEqual([(await send({ idempotency_key: "b" })).status, (await send({ idempotency_key: "b" })).error], [422, "contact_opted_out"]);
  assert.equal((await send({ idempotency_key: "a" })).status, 202); // a repeat only reads the first message
  await until(() => events.some((e) => e.event.type === "contact.opted_out"));
  assert.equal(events.filter((e) => e.event.type === "message.inbound").length, 2);
  done();
});

test("an offline line parks known contacts, refuses new ones and drops old messages", async () => {
  await send({ idempotency_key: "a" });
  await call("POST", "/sandbox/line", { online: false });
  assert.equal((await send({ to: "+14155559999", idempotency_key: "new" })).error, "no_eligible_line");
  const parked = (await send({ idempotency_key: "b" })).body;
  assert.deepEqual([parked.status, parked.failed_reason], ["queued", "line_offline"]);
  await until(async () => (await status(parked.id)) === "expired");
  const second = (await send({ idempotency_key: "b" })).body; // the key was released
  assert.notEqual(second.id, parked.id);
  await call("POST", "/sandbox/line", { online: true });
  await until(async () => (await status(second.id)) === "delivered");
  done();
});

test("a refused webhook comes again with the same id, five times at most", async () => {
  await call("POST", "/v1/webhooks", { url: hookUrl, event_types: ["message.queued"] });
  statuses = [500, 302, 200];
  await send({ idempotency_key: "a" });
  await until(() => events.length === 3);
  assert.equal(new Set(events.map((e) => e.event.id)).size, 1);
  events = [];
  statuses = Array(9).fill(500);
  await send({ idempotency_key: "b" });
  await wait(250);
  assert.equal(events.length, 5);
  const [{ id }] = (await call("GET", "/v1/webhooks")).body;
  assert.equal((await call("DELETE", `/v1/webhooks/${id}`)).body.status, "revoked");
  assert.equal((await call("DELETE", `/v1/webhooks/${id}`)).body.status, "already_revoked");
  assert.deepEqual((await call("GET", "/v1/webhooks")).body, []);
  done();
});

test("lists page without gaps and refuse what the docs refuse", async () => {
  const sent = [];
  for (let i = 0; i < 5; i++) sent.unshift((await send({ idempotency_key: `m${i}` })).body);
  const seen = [];
  for (let after = "", more = true; more; ) {
    const page = (await call("GET", `/v1/messages?limit=2${after}`)).body;
    seen.push(...page.data.map((m) => m.id));
    more = page.has_more;
    after = `&starting_after=${seen.at(-1)}`;
  }
  assert.deepEqual(seen, sent.map((m) => m.id));
  assert.equal((await call("GET", `/v1/messages?created_after=${sent[1].created_at}`)).body.data.length, 1);
  assert.equal((await call("GET", "/v1/messages?direction=inbound")).body.data.length, 0);
  for (const query of ["startingAfter=x", "limit=0", "limit=101", "limit=1&limit=2", "status=nope", "created_after=2026-01-01"]) assert.equal((await call("GET", `/v1/messages?${query}`)).error, "validation_error", query);
  assert.equal((await call("GET", "/v1/messages?starting_after=00000000-0000-4000-8000-000000000000")).error, "invalid_cursor");
  assert.equal((await call("GET", "/v1/lines")).body.data[0].online, true);
  done();
});

test("bad requests get the documented codes", async () => {
  assert.equal((await call("GET", "/v1/lines", undefined, "nope")).body.detail.message, "Invalid API key format");
  assert.equal((await fetch(`${base}/v1/lines`)).status, 401);
  for (const bad of [{ to: "4155551234" }, { to: undefined }, { body: "" }, { contact_id: "x" }, { effect: "boom" }, { idempotency_key: "sched:1" }]) assert.equal((await send({ idempotency_key: "k", ...bad })).error, "validation_error", JSON.stringify(bad));
  assert.equal((await send({ idempotency_key: "k", attachments: ["https://x.test/a.png"] })).status, 501);
  assert.equal((await call("POST", "/v1/webhooks", { url: "http://example.com" })).error, "invalid_url");
  assert.equal((await call("POST", "/v1/webhooks", { url: hookUrl, events: [] })).body.detail.message, "events: Extra inputs are not permitted");
  assert.equal((await call("POST", "/v1/webhooks", { url: hookUrl, event_types: ["bogus"] })).error, "validation_error");
  assert.ok((await call("GET", "/v1/lines")).headers.get("x-request-id"));
  done();
});
