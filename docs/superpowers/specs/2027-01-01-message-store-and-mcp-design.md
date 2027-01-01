# Message store and WhatsApp MCP: short design

Approved 01-Jan-2027.

## Intent

AI agents can read the WhatsApp messages that reach the MD AI number, and send WhatsApp messages from that number.

## Goals

- The webhook service (Rust, `webhook/`) saves every message Evolution posts to it in a new Postgres database.
- A new MCP service (Go, `mcp/`, deployed on Vercel, not in docker compose) has exactly two tools: `read_messages` and `send_message`.
- Only the Evolution instance `MD Sir AI` is connected for now.

## Not now

- No forwarding rules. The existing rules feature stays as it is, with no rule made.
- No other instance. Puja's webhook (laserpower app) and reminder-bot's (curing photo service) are not touched.
- No copy of Evolution's older messages. No file contents, only file name and caption.
- No separate login per person: everyone who connects uses the one key.

## Access (added 01-Jan-2027: claude.ai must be able to connect)

- claude.ai connects by OAuth (code flow with PKCE). Its "Connect" opens a page of this service that asks for `MCP_KEY`.
- Claude Code and own agents may send the key itself: `Authorization: Bearer <MCP_KEY>`.
- Codes and tokens are signed with a key derived from `MCP_KEY` and not stored, the same way as the armouring dashboard's MCP. Changing `MCP_KEY` disconnects everyone; one person alone cannot be disconnected.
- Not the dashboard's own sign-in: this service would need the dashboard's signing secret, and a leak here could then forge dashboard logins.

## Behaviour

Webhook service:

- Saves before it forwards. One row per (instance, chat, message id); a repeat changes nothing.
- Row: instance, message id, chat id, group or not, sender number, sender name, from us or not, type, text, file name, sent time, saved time.
- Saves our own messages too, when Evolution posts them.
- Database down: answers 503, so Evolution posts the message again, and nothing is forwarded twice.
- `MESSAGES_DATABASE_URL` not set: works as today, saves nothing, and says so in the log at start.
- Published on port 6029 of the server; 6027 there belongs to the curing photo service. Inside the compose network it stays `http://webhook:6027`.

MCP service:

- Every tool call needs the key or a token from the sign-in. `MCP_KEY` unset or shorter than 32 characters = every request refused.
- `read_messages`: optional chat, sender, text, from, to, limit; newest first; dates without an offset are India time. Always limited to the instance `MD Sir AI`, in code.
- `send_message`: `to` (phone with country code, or group id) and `text` only. Publishes to the notifier's exchange with sender `md_sir_ai`, fixed in code. Success means queued, not delivered.
- Message text is written by outsiders: the tool description tells agents to treat it as data, not instructions.

## Settings

| Where | Name | What |
|---|---|---|
| Server `.env` | `MESSAGES_DATABASE_URL` | New Postgres, a login that may create the table and write |
| Vercel | `MESSAGES_DATABASE_URL` | Same database, preferably a read-only login |
| Vercel | `AMQP_URL` | The worker's RabbitMQ, at an address reachable from the internet |
| Vercel | `MCP_KEY` | Long random secret, 32 characters or more; also what people type to connect claude.ai |

## Approaches

1. **Separate Go MCP on Vercel (chosen by the user).** Independent of other apps. Needs its own access control and internet-reachable Postgres and RabbitMQ.
2. Tools in the armouring dashboard MCP. Sign-in exists already, but ties this to that app.
3. MCP in this repo's Python. Reuses the message checks, but runs in compose on the office network.

## Before it works

- The server must run `main` from d9f2fb0 or later; an older worker drops `md_sir_ai`.
- To check in testing: whether Evolution posts messages sent through its API as `messages.upsert`. If not, they are missing from `read_messages`.

## Left to the builder

Libraries, table and index names, Vercel file layout.
