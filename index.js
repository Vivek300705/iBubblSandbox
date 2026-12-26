#!/usr/bin/env node
import { createHash, createHmac, randomBytes, randomUUID } from "node:crypto";
import { realpathSync } from "node:fs";
import { createServer } from "node:http";
import { pathToFileURL } from "node:url";

const STOP = ["stop", "unsubscribe", "cancel", "end", "quit", "stopall"];
const EFFECTS = ["slam", "loud", "gentle", "invisible", "echo", "spotlight", "balloons", "confetti", "love", "lasers", "fireworks", "celebration", "shooting_star"];
const STATUSES = ["queued", "pending", "sent", "delivered", "read", "failed", "expired", "cancelled"];
// [text from the docs, retryable, whether it may have reached the contact]
const FAILURES = {
  imessage_undeliverable: ["iMessage couldn't deliver it to this number.", false, false],
  line_send_failed: ["Your line couldn't send it, or it wasn't confirmed sent within 10 minutes.", false, true],
  queue_expired: ["It was still queued about an hour after it was accepted, so it was dropped.", true, false],
};
const E164 = /^\+[1-9]\d{6,14}$/;
const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

class Refusal extends Error {
  constructor(status, error, message, more) {
    super(message);
    this.status = status;
    this.body = { detail: { error, message, ...more } };
  }
}
const invalid = (message) => new Refusal(422, "validation_error", message);
const notInSandbox = (what) => new Refusal(501, "not_in_sandbox", `The sandbox has no ${what}. This answer is not iBubbl's`);

// iBubbl's times have microseconds. The counter keeps two in the same millisecond apart.
let last = 0;
function now() {
  last = Math.max(Date.now() * 1000, last + 1);
  return new Date(Math.floor(last / 1000)).toISOString().replace("Z", String(last % 1000).padStart(3, "0") + "Z");
}

/** Compact, keys sorted and non-ASCII escaped, as the docs describe the signed bytes. */
export function canonical(value) {
  const sort = (v) => (Array.isArray(v) ? v.map(sort) : v && typeof v === "object" ? Object.fromEntries(Object.keys(v).sort().map((k) => [k, sort(v[k])])) : v);
  return JSON.stringify(sort(value)).replace(/[\u007f-\uffff]/g, (c) => "\\u" + c.charCodeAt(0).toString(16).padStart(4, "0"));
}

export function sign(body, secret, seconds) {
  return `t=${seconds},v1=${createHmac("sha256", secret).update(`${seconds}.${body}`).digest("hex")}`;
}

/** A local iBubbl API. Everything is in memory. Times are in milliseconds. */
export function createSandbox({ stepMs = 1000, queueMs = 3_600_000, retryDelays = [30_000, 60_000, 300_000, 1_800_000], webhookTimeout = 10_000 } = {}) {
  const messages = new Map();
  const keys = new Map(); // idempotency_key -> { hash, message }
  const contacts = new Map(); // phone -> { id, phone, conversation_id, opted_out }
  const hooks = new Map();
  const timers = new Set();
  const line = { id: randomUUID(), phone_number: "+14155550100", status: "active", online: true, can_call: false, created_at: now(), limits: null, profile: null };

  function later(ms, work) {
    const timer = setTimeout(() => (timers.delete(timer), work()), ms);
    timers.add(timer);
  }

  function contactFor(phone) {
    if (!contacts.has(phone)) contacts.set(phone, { id: randomUUID(), phone, conversation_id: randomUUID(), opted_out: false });
    return contacts.get(phone);
  }

  function emit(type, data) {
    const body = canonical({ id: `evt_${randomUUID()}`, type, created_at: now(), data });
    for (const hook of hooks.values()) if (!hook.revoked_at && (!hook.event_types || hook.event_types.includes(type))) deliver(hook, body, 0);
  }

  async function deliver(hook, body, attempt) {
    if (hook.revoked_at) return;
    let ok = false;
    try {
      const headers = { "content-type": "application/json", "x-ibubbl-signature": sign(body, hook.secret, Math.floor(Date.now() / 1000)) };
      const answer = await fetch(hook.url, { method: "POST", headers, body, redirect: "manual", signal: AbortSignal.timeout(webhookTimeout) });
      ok = answer.status >= 200 && answer.status < 300;
      await answer.body?.cancel();
    } catch {} // no answer counts as a failure
    if (ok) hook.last_delivered_at = now();
    else if (attempt < retryDelays.length && server.listening) later(retryDelays[attempt], () => deliver(hook, body, attempt + 1));
  }

  function messageEvent(message, status, more) {
    const { id, conversation_id, line_id, line_number, to, body, reply_to_message_id, channel } = message;
    emit(`message.${status}`, { message_id: id, conversation_id, line_id, from_number: line_number, to_number: to, body, status: message.status, occurred_at: message.sent_at ?? message.created_at, reply_to_message_id, channel, ...more });
  }

  function fail(message, reason, status = "failed") {
    const [text, retryable] = FAILURES[reason];
    const error = { code: reason, message: text, retryable };
    Object.assign(message, { status, failed_reason: reason, error });
    messageEvent(message, "failed", { failed_reason: reason, error_message: text, error });
  }

  // The last four digits of the number choose what happens.
  function dispatch(message) {
    message.status = "pending";
    message.failed_reason = null;
    later(stepMs, () => {
      if (message.status !== "pending") return;
      if (!line.online) return park(message);
      const ending = message.to.slice(-4);
      if (ending === "0002") return fail(message, "line_send_failed");
      Object.assign(message, { status: "sent", sent_at: now(), channel: ending === "0003" ? "sms" : "imessage" });
      messageEvent(message, "sent");
      if (ending === "0003") return; // a plain SMS rarely confirms
      later(stepMs, () => {
        if (ending === "0001") return fail(message, "imessage_undeliverable");
        message.status = "delivered";
        messageEvent(message, "delivered", { occurred_at: now() });
      });
    });
  }

  function park(message) {
    Object.assign(message, { status: "queued", failed_reason: "line_offline" });
    later(queueMs, () => message.status === "queued" && fail(message, "queue_expired", "expired"));
  }

  const find = (id) => messages.get(id) ?? raise(new Refusal(404, "not_found", "Message not found"));
  const raise = (error) => {
    throw error;
  };

  function send(input) {
    for (const [name, what] of [["chat_guid", "groups"], ["participant_phones", "groups"], ["attachments", "attachments"]]) if (input[name]?.length) throw notInSandbox(what);
    const { to = null, contact_id = null, body, idempotency_key: key, effect = null, reply_to_message_id = null, link_preview = false } = input;
    if ((to === null) === (contact_id === null)) throw invalid("Exactly one of contact_id, to, chat_guid, or participant_phones is required");
    if (typeof key !== "string" || !key || key.length > 128) throw invalid("idempotency_key: 1 to 128 characters are required");
    if (key.startsWith("sched:") || key.startsWith("ibubbl-member")) throw invalid("idempotency_key: this prefix is reserved");
    if (typeof body !== "string" || !body) throw invalid("body: at least 1 character is required");
    if (to !== null && !E164.test(to)) throw invalid("to: must be an E.164 phone number");
    if (effect !== null && !EFFECTS.includes(effect)) throw invalid("effect: unknown effect");
    if (typeof link_preview !== "boolean") throw invalid("link_preview: must be true or false");

    const hash = createHash("sha256").update(JSON.stringify([to, contact_id, body, effect, reply_to_message_id, link_preview])).digest("hex");
    const earlier = keys.get(key);
    if (earlier) {
      if (earlier.hash !== hash) throw new Refusal(409, "idempotency_conflict", "idempotency_key reused with a different request payload");
      const { status, failed_reason, id } = earlier.message;
      if (status !== "failed" && status !== "expired") return earlier.message;
      if (FAILURES[failed_reason][2])
        throw new Refusal(409, "may_have_been_sent", "The earlier message with this idempotency_key failed, but it may have reached the contact, so nothing was sent. Check it with GET /v1/messages/{message_id}. To send it anyway, use a new idempotency_key.", { message_id: id });
    }

    const known = to === null ? [...contacts.values()].find((c) => c.id === contact_id) : contacts.get(to);
    if (to === null && !known) throw new Refusal(404, "not_found", "Contact not found");
    if (known?.opted_out) throw new Refusal(422, "contact_opted_out", "This contact has opted out");
    if (!known && !line.online) throw new Refusal(422, "no_eligible_line", "No line can take a new contact right now");
    if (reply_to_message_id !== null && messages.get(reply_to_message_id)?.conversation_id !== (known?.conversation_id ?? null)) throw new Refusal(422, "reply_target_not_found", "The message you reply to is not in this conversation");

    const contact = known ?? contactFor(to);
    const message = {
      ...{ id: randomUUID(), direction: "outbound", created_at: now(), status: "pending", to: contact.phone, line_id: line.id, line_number: line.phone_number, body },
      ...{ contact_id: contact.id, conversation_id: contact.conversation_id, conversation_kind: "one_to_one", chat_guid: null, channel: null, sent_at: null },
      ...{ held_until: null, held_reason: null, effect, link_preview, reply_to_message_id, attachments: [], edited_at: null, edit_count: 0, edit_status: null },
      ...{ unsend_status: null, unsent_at: null, failed_reason: null, error: null },
    };
    messages.set(message.id, message);
    keys.set(key, { hash, message });
    if (line.online) dispatch(message);
    else park(message);
    emit("message.queued", { message_id: message.id, conversation_id: message.conversation_id, status: message.status, to_number: message.to, body, classification: known ? "warm" : "cold", line_id: line.id, failed_reason: message.failed_reason });
    return message;
  }

  function cancel(id) {
    const message = find(id);
    if (message.status === "cancelled") return message;
    if (message.direction !== "outbound" || !["pending", "queued"].includes(message.status)) throw new Refusal(422, "not_cancellable", "Only a message of yours that is still waiting to go out can be cancelled.");
    Object.assign(message, { status: "cancelled", failed_reason: null });
    messageEvent(message, "cancelled");
    return message;
  }

  function reply({ from, body }) {
    if (!E164.test(from ?? "") || typeof body !== "string" || !body) throw invalid("from (E.164) and body are required");
    const contact = contactFor(from);
    const at = now();
    const message = {
      ...{ id: randomUUID(), direction: "inbound", created_at: at, status: "delivered", to: line.phone_number, line_id: line.id, line_number: line.phone_number, body },
      ...{ contact_id: contact.id, conversation_id: contact.conversation_id, conversation_kind: "one_to_one", chat_guid: null, channel: "imessage", sent_at: null },
      ...{ held_until: null, held_reason: null, effect: null, link_preview: false, reply_to_message_id: null, attachments: [], edited_at: null, edit_count: 0, edit_status: null },
      ...{ unsend_status: null, unsent_at: null, failed_reason: null, error: null },
    };
    messages.set(message.id, message);
    emit("message.inbound", {
      ...{ message_id: message.id, conversation_id: contact.conversation_id, line_id: line.id, from_number: from, to_number: line.phone_number, body, received_at: at, attachments: [] },
      ...{ reply_to_message_id: null, conversation_kind: "one_to_one", sender_phone: from, participants: [{ phone: from, first_name: null, last_name: null }], channel: "imessage" },
    });
    if (STOP.includes(body.trim().toLowerCase()) && !contact.opted_out) {
      contact.opted_out = true;
      emit("contact.opted_out", { contact_phone: from, source: "auto_keyword", triggered_by_message_id: message.id, opted_out_at: now() });
    }
    return message;
  }

  function setLine({ online }) {
    if (typeof online !== "boolean") throw invalid("online: must be true or false");
    line.online = online;
    if (online) for (const message of messages.values()) if (message.status === "queued") dispatch(message);
    return line;
  }

  function subscribe(input) {
    for (const name of Object.keys(input)) if (!["url", "event_types"].includes(name)) throw invalid(`${name}: Extra inputs are not permitted`);
    const { url, event_types } = input;
    if (typeof url !== "string") throw invalid("url: Field required");
    // iBubbl takes https only. Your own computer is allowed here too, because that is the point of a sandbox.
    if (!URL.canParse(url) || !/^(https:|http:\/\/(localhost|127\.0\.0\.1)[:/])/.test(url)) throw new Refusal(422, "invalid_url", "Webhook URL must start with https://");
    if (event_types != null && !Array.isArray(event_types)) throw invalid("event_types: must be a list");
    const unknown = (event_types ?? []).filter((t) => typeof t !== "string" || !/^(message|contact|conversation|scheduled_message|call|line)\./.test(t));
    if (unknown.length) throw invalid(`event_types: unknown event type(s): ${unknown.join(", ")}. See https://docs.ibubbl.com/webhooks/events`);
    const secret = `whsec_${randomBytes(32).toString("hex")}`;
    const hook = { id: randomUUID(), url, secret_prefix: secret.slice(0, 12), event_types: event_types?.length ? event_types : null, created_at: now(), last_delivered_at: null, revoked_at: null };
    Object.defineProperty(hook, "secret", { value: secret }); // not enumerable, so no later answer shows it
    hooks.set(hook.id, hook);
    return { ...hook, secret, warning: "Store this secret now. It is not shown again." };
  }

  function revoke(id) {
    const hook = hookOf(id);
    if (hook.revoked_at) return { status: "already_revoked" };
    hook.revoked_at = now();
    return { status: "revoked" };
  }
  const hookOf = (id) => hooks.get(id) ?? raise(new Refusal(404, "not_found", "Webhook subscription not found"));

  function list(items, search, filters) {
    const query = {};
    for (const [name, value] of search) {
      if (!["limit", "starting_after", ...Object.keys(filters)].includes(name) || name in query) throw invalid(`${name}: unknown or repeated query parameter`);
      query[name] = value;
    }
    const { limit = "50", starting_after: cursor, ...rest } = query;
    if (!/^\d+$/.test(limit) || limit < 1 || limit > 100) throw invalid("limit: must be 1 to 100");
    let found = items.slice().sort((a, b) => (a.created_at < b.created_at ? 1 : -1));
    if (cursor !== undefined) {
      if (!UUID.test(cursor)) throw invalid("starting_after: must be a UUID");
      const at = found.findIndex((item) => item.id === cursor);
      if (at < 0) throw new Refusal(422, "invalid_cursor", "starting_after is not the id of one of your items");
      found = found.slice(at + 1);
    }
    for (const [name, value] of Object.entries(rest)) found = found.filter(filters[name](value));
    return { data: found.slice(0, Number(limit)), has_more: found.length > Number(limit) };
  }

  const oneOf = (name, allowed) => (value) => (allowed.includes(value) ? (m) => m[name] === value : raise(invalid(`${name}: must be one of ${allowed.join(", ")}`)));
  const same = (name) => (value) => (m) => m[name] === value;
  const time = (name, keep) => (value) => {
    if (!/T.*(Z|[+-]\d\d:\d\d)$/.test(value) || Number.isNaN(Date.parse(value))) throw invalid(`${name}: must be ISO 8601 with a time zone`);
    // Dates only hold milliseconds, so the microseconds of our own times are compared as text.
    const limit = /\.\d{6}Z$/.test(value) ? value : new Date(value).toISOString().replace("Z", "000Z");
    return (m) => keep(m.created_at, limit);
  };
  const messageFilters = {
    ...{ contact_id: same("contact_id"), conversation_id: same("conversation_id"), chat_guid: same("chat_guid"), direction: oneOf("direction", ["inbound", "outbound"]), status: oneOf("status", STATUSES) },
    ...{ created_after: time("created_after", (a, b) => a > b), created_before: time("created_before", (a, b) => a < b) },
  };
  const lineFilters = { status: oneOf("status", ["active", "paused", "retired"]), can_call: (value) => (l) => String(l.can_call) === value };

  const routes = [
    ["POST", /^\/v1\/messages$/, (_, input) => [202, send(input)]],
    ["GET", /^\/v1\/messages$/, (_, __, search) => [200, list([...messages.values()], search, messageFilters)]],
    ["GET", /^\/v1\/messages\/([^/]+)$/, (id) => [200, find(id)]],
    ["POST", /^\/v1\/messages\/([^/]+)\/cancel$/, (id) => [200, cancel(id)]],
    ["GET", /^\/v1\/lines$/, (_, __, search) => [200, list([line], search, lineFilters)]],
    ["GET", /^\/v1\/lines\/([^/]+)$/, (id) => (id === line.id ? [200, line] : raise(new Refusal(404, "line_not_found", "No line with that id on this account.")))],
    ["POST", /^\/v1\/webhooks$/, (_, input) => [201, subscribe(input)]],
    ["GET", /^\/v1\/webhooks$/, () => [200, [...hooks.values()].filter((h) => !h.revoked_at)]],
    ["GET", /^\/v1\/webhooks\/([^/]+)$/, (id) => [200, hookOf(id)]],
    ["DELETE", /^\/v1\/webhooks\/([^/]+)$/, (id) => [200, revoke(id)]],
    // Not iBubbl's: what the contact and the line do.
    ["POST", /^\/sandbox\/reply$/, (_, input) => [201, reply(input)]],
    ["POST", /^\/sandbox\/line$/, (_, input) => [200, setLine(input)]],
  ];

  function checkKey(header) {
    if (!header?.startsWith("Bearer ")) throw new Refusal(401, "unauthorized", "Authorization Bearer token required");
    if (!/^ib_pk_[0-9a-f]{64}$/.test(header.slice(7))) throw new Refusal(401, "unauthorized", "Invalid API key format");
  }

  const server = createServer(async (req, res) => {
    const answer = (status, body) => res.writeHead(status, { "content-type": "application/json", "x-request-id": randomUUID() }).end(JSON.stringify(body));
    try {
      const url = new URL(req.url, "http://sandbox");
      let raw = "";
      req.setEncoding("utf8");
      for await (const chunk of req) if ((raw += chunk).length > 1_000_000) throw invalid("The body is too large");
      if (!url.pathname.startsWith("/sandbox/")) checkKey(req.headers.authorization);
      const route = routes.find(([method, path]) => method === req.method && path.test(url.pathname));
      if (!route) throw notInSandbox(`${req.method} ${url.pathname}`);
      let input = {};
      if (raw) {
        try {
          input = JSON.parse(raw);
        } catch {
          input = null;
        }
        if (!input || typeof input !== "object" || Array.isArray(input)) throw invalid("The body is not a JSON object");
      }
      answer(...route[2](url.pathname.match(route[1])[1], input, url.searchParams));
    } catch (error) {
      if (!(error instanceof Refusal)) console.error(error);
      answer(error.status ?? 500, error.body ?? { detail: { error: "internal_error", message: "The sandbox failed" } });
    }
  });
  server.on("close", () => timers.forEach(clearTimeout));
  return server;
}

if (process.argv[1] && import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href) {
  const { PORT = 4030, STEP_MS = 1000, QUEUE_MS = 3_600_000, RETRY_MS = "1000,2000,5000,10000" } = process.env;
  createSandbox({ stepMs: Number(STEP_MS), queueMs: Number(QUEUE_MS), retryDelays: RETRY_MS.split(",").map(Number) }).listen(PORT, "127.0.0.1", () => console.log(`iBubbl sandbox on http://localhost:${PORT}`));
}
