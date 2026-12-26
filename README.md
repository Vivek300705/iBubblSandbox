# iBubbl sandbox (unofficial sample)

A local stand-in for the [iBubbl API](https://docs.ibubbl.com), so that you can test sending, replies and webhooks without texting anybody. No dependencies, Node 18 or later. Built from the public docs by Vivek Kumar Sulaniya. Not affiliated with iBubbl or Apple.

```
npx github:Vivek300705/iBubblSandbox
```

It listens on `http://localhost:4030`, on this computer only. Any key in the right format works, so use a fake one:

```bash
KEY=ib_pk_$(printf 'a1%.0s' $(seq 32))
curl -s http://localhost:4030/v1/messages -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -d '{"to": "+14155551234", "body": "Hello", "idempotency_key": "order-42"}'
curl -s http://localhost:4030/v1/messages -H "Authorization: Bearer $KEY"
```

## The number chooses what happens

| The number ends in | Result |
| --- | --- |
| `0001` | Sent, then `failed` with `imessage_undeliverable`. |
| `0002` | `failed` with `line_send_failed`. Sending again with the same key gives `409 may_have_been_sent`. |
| `0003` | Goes out as SMS and never gets past `sent`. |
| anything else | `sent`, then `delivered`. |

## What the contact and the line do

These two addresses are the sandbox's own:

```bash
# The contact answers. "STOP" opts them out, and the next message to them is refused.
curl -s http://localhost:4030/sandbox/reply -d '{"from": "+14155551234", "body": "STOP"}'
# The line goes offline: known contacts are queued, new ones are refused.
curl -s http://localhost:4030/sandbox/line -d '{"online": false}'
```

## Webhooks

Signed as the docs describe: the test vector on their webhook page gives the same signature here. A delivery that is not answered with a 2xx comes again with the same event id, five times at most. The waits are 1, 2, 5 and 10 seconds here instead of up to 30 minutes.

`PORT`, `STEP_MS` (time between two statuses), `QUEUE_MS` (when a queued message is dropped) and `RETRY_MS` change the settings.

## What it doesn't do

- Messages, lines and webhooks only. Groups, attachments and the other calls answer `501 not_in_sandbox`.
- Everything is gone after a restart.
- It follows the public docs. It has not been compared with the live API.

`npm test` runs the tests.
