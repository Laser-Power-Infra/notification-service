# Notification service

RabbitMQ consumers that deliver notifications to Telegram and WhatsApp (via Evolution API), plus an internal lookup API for recipient IDs.

## Run

RabbitMQ comes from the infrastructure repo (`rabbitmq-prod` on the external `infra` Docker network); start that first:

    cd ../infrastructure && docker compose up -d rabbitmq
    cd ../notification-service && docker compose up -d --build --remove-orphans

| Service | URL |
|---|---|
| RabbitMQ management | http://localhost:15672 (shared `rabbitmq-prod` from the infrastructure repo) |
| Lookup API docs | http://127.0.0.1:6025/docs (LAN: http://192.168.1.190:6025/docs) |
| Evolution manager | http://127.0.0.1:6026/manager (LAN: http://192.168.1.190:6026/manager) |

Secrets live in `.env` (git-ignored): `TELEGRAM_BOT_TOKEN`, `EVOLUTION_API_KEY`, `EVOLUTION_INSTANCE`, `EVOLUTION_INSTANCE_PUJA` (optional), `EVOLUTION_INSTANCE_MD_SIR_AI` / `EVOLUTION_INSTANCE_AVIRUP` / `EVOLUTION_INSTANCE_HR` (optional; defaults in docker-compose.yml), `RABBITMQ_USER` / `RABBITMQ_PASSWORD` (the infra RabbitMQ login) and `POSTGRES_USER` / `POSTGRES_PASSWORD` (the infra Postgres login, used by Evolution; create database `evolution` there first). URL-encode special characters in passwords. `EVOLUTION_API_KEY` is a value you choose (any long random string); Evolution starts with it as its global key. Compose refuses to start without it.

## Link WhatsApp (once)

1. Open http://127.0.0.1:6026/manager and log in with `EVOLUTION_API_KEY` from `.env`.
2. Create an instance named exactly as `EVOLUTION_INSTANCE` (default `notifier`), engine Baileys.
3. Click connect and scan the QR code with WhatsApp (Linked devices).

## Find recipient IDs

- Telegram: `GET http://127.0.0.1:6025/telegram/chats`. Message the bot first (in groups send `/start@<bot>`); only the last ~24 h are visible. If `migrated_to` is set, the group was upgraded: use that ID.
- WhatsApp groups: `GET http://127.0.0.1:6025/whatsapp/groups?sender=reminder_engine` (or `puja`, `md_sir_ai`, `avirup`, `hr`), use `group_id`; only groups that number is in are listed. Add `&search=laser` to keep only groups whose name or id contains that text (case-insensitive). `sender` is required here and on `/whatsapp/groups/{group_id}/messages`. Individual chats: phone number with country code, digits only.

## Publish

Exchange `notifications`, persistent messages, JSON body. The routing key is not used for routing; use the platform name so it shows in the management UI. `notification_platform` decides where the message goes.

Telegram:

    {"id": "<uuid>", "version": 1, "notification_platform": "telegram",
     "recipient": {"chat_id": -1004317452395}, "text": "<b>Hi</b>", "parse_mode": "HTML"}

WhatsApp:

    {"id": "<uuid>", "version": 1, "notification_platform": "whatsapp", "type": "whatsapp_text",
     "sender": "reminder_engine", "recipient": {"to": "120363295648424210@g.us"}, "text": "*Hi*"}

`type` is required for WhatsApp; a message without it is dropped as invalid.
- `whatsapp_text`: sent as a normal text message.
- `whatsapp_voice`: the text is read out in the voice `hi-IN-SwaraNeural` (Hindi female; Microsoft neural voice through the free `edge-tts` package, needs internet) and sent as a WhatsApp voice note (Evolution `sendWhatsAppAudio`). The voice is set in `notifier/voice.py`.
- `whatsapp_document`: a file (Excel, PDF, ...) with `text` as its caption. Add `"file_url": "https://..."` (a link the notifier can download without a login) and `"file_name": "report.xlsx"` (the name shown in the chat; keep the extension). The notifier downloads the file and sends it (Evolution `sendMedia`). If the download or the file send fails, or the file is over 25 MB, the recipient gets the caption followed by the link as a normal text message instead, and the log has a `link_instead_of_file` line with the reason. Instead of `file_url` the publisher may send the file itself as `"file_base64": "<standard base64>"` (one of the two, never both), for a file with no link anyone may open; it goes out without a download, and if the send fails the caption goes alone. `file_url`, `file_base64` and `file_name` are only allowed with this type.

`sender` picks the WhatsApp number a message is sent from; a message without it is sent as `reminder_engine`. Any other value is dropped as invalid.
- `reminder_engine`: the instance in `EVOLUTION_INSTANCE`.
- `puja`: the instance in `EVOLUTION_INSTANCE_PUJA` (optional; if unset, `puja` messages are dropped as "puja sender not configured").
- `md_sir_ai`: the instance in `EVOLUTION_INSTANCE_MD_SIR_AI` (default `MD Sir AI`).
- `avirup`: the instance in `EVOLUTION_INSTANCE_AVIRUP` (default `Avirup`).
- `hr`: the instance in `EVOLUTION_INSTANCE_HR` (default `hr`).

- `whatsapp_delete`: deletes for everyone a message this sender sent earlier: `"message_id": "<WhatsApp id>"` and `recipient.to` = the chat it went to; no `text`. WhatsApp allows it for about 2 days after sending.

Optional WhatsApp fields:
- `recipient.to` may also be `"group:<group name>"` (e.g. `group:CEEBUILD ORDERS`, case-insensitive): the notifier looks the name up in the groups the sending number is in (list kept 10 min). An unknown name is dropped as `group not found`.
- `"mention": ["919876543210", ...]` (text and document): tags these people in a group; put `@919876543210` in the text where the tag should show.
- `"quoted_id": "<WhatsApp id>"` (text only): the message goes as a reply quoting that earlier message of this sender in the same chat.
- `"result_queue": "<queue name>"` and `"ref": "<your own id>"`: after the final outcome the notifier publishes `{"id", "ref", "status": "sent" | "failed", "message_id", "error", "to"}` to that queue (default exchange, not persistent). Retries send nothing; only the end result. If the queue does not exist the result is dropped and the notification is still done. `message_id` is the WhatsApp id (needed to quote, delete or match replies later). Used by the Ceebuild app, which waits for it.

Use a new `id` per notification; repeated ids are skipped as duplicates.

## Queues and retries

There are two queues: `notifications` (all platforms) and `notifications.retry`.

- Temporary failures (network, 5xx, rate limits) are retried every `RETRY_INTERVAL_SECONDS` (5) up to `MAX_RETRIES` (12) times, about one minute. After that the message is deleted.
- WhatsApp sends at most `WHATSAPP_RATE_PER_SEC` (2) messages per second per sending number, so the senders do not slow each other down.
- Permanent failures (invalid payload, unknown platform, platform not configured, wrong chat id, bot blocked, invalid WhatsApp number) are deleted immediately.
- Every outcome is logged by the `notifier` service with the message `id`: `sent`, `retry`, `dropped` (with `error`), or `duplicate`. WhatsApp lines also carry `type`; a failed voice conversion shows as `voice error: ...` and is retried.

## Send a test message

    curl -X POST http://127.0.0.1:6025/telegram/test -H 'content-type: application/json' -d '{"chat_id": -1004317452395}'
    curl -X POST http://127.0.0.1:6025/whatsapp/test -H 'content-type: application/json' -d '{"to": "919876543210"}'
    curl -X POST http://127.0.0.1:6025/whatsapp/test -H 'content-type: application/json' -d '{"to": "919876543210", "type": "whatsapp_voice", "sender": "reminder_engine"}'
    curl -X POST http://127.0.0.1:6025/whatsapp/test -H 'content-type: application/json' -d '{"to": "919876543210", "type": "whatsapp_document", "sender": "reminder_engine", "text": "Daily report", "file_url": "https://example.com/report.xlsx", "file_name": "report.xlsx"}'

Both accept an optional `text` (Telegram also `parse_mode`; WhatsApp also `type`, default `whatsapp_text`, and `file_url` + `file_name` for `whatsapp_document`; WhatsApp requires `sender`), publish through RabbitMQ and return `202` with the `id`. Follow it with `docker compose logs -f notifier`.

## Develop

    uv sync
    (cd ../infrastructure && docker compose up -d rabbitmq)
    docker compose stop notifier   # a running worker would consume the test messages
    uv run pytest

## Replies to the armouring dashboard

With `DASHBOARD_INBOUND_URL` (https://armouring-dashboard-v1.vercel.app/api/whatsapp/inbound) and `DASHBOARD_JOB_SECRET` (the dashboard's JOB_SECRET) in `.env`, the worker reads every one-to-one text the WhatsApp in `EVOLUTION_INSTANCE` receives (every 30 s, `REPLIES_EVERY_SECONDS`) and posts it to the dashboard, which keeps only replies to its enquiry follow-ups (`notifier/replies.py`). Groups and our own messages are never sent. Restart the worker after setting them: `docker compose up -d --build notifier`.

## Webhook service (WhatsApp messages to our apps)

Evolution allows one webhook per instance. So each instance points at this small Rust service (`webhook/`), and the service sends each wanted message on by rules that are made on its own page:

    POST /webhook/<instance>      Authorization: Bearer <JOB_SECRET>      (what Evolution calls)
    GET  /                        the page; it asks for the JOB_SECRET

A rule says: a message that one of these numbers writes one-to-one, or that is written in one of these groups, to this instance's WhatsApp goes, as it came, to this address. One instance may have many rules, and each rule that wants a message gets it. Everything else (another sender, our own message, any other event) is answered `200` and dropped here, so nothing else of that WhatsApp leaves this machine, except to the database below when one is set.

With `MESSAGES_DATABASE_URL`, every message (also our own typed on the phone, and those no rule wants) is first saved in the table `whatsapp_messages` of that Postgres: chat, writer, time, text or caption, and the file's name; never the file itself. The table is made on the first message, and the same message posted again is kept once. While it cannot be saved the answer is `503` and nothing is sent on. Messages sent through Evolution's API (this notifier, the MCP service) are not saved: Evolution posts them as another event (`SEND_MESSAGE`), which is not subscribed.

Limits of saving: with the database down, Evolution 2.3.8 tries about 10 times over about 20 minutes, in memory, then the message is lost. A file over about 30 MB is refused before it is read, so that message is not saved.

The page, at `http://127.0.0.1:6029` on this machine, has three tabs:

| Tab | Shows | Does |
|---|---|---|
| Rules | Each rule: instance, numbers and groups, address | New rule, edit, delete. Groups are chosen by name from the instance's WhatsApp |
| Instances | Evolution's instances: connected or not, where the webhook points, messages in and sent on | "Point here" sets the instance's webhook to this service. One that points elsewhere is replaced only after a second click |
| Recent | The last 100 messages sent on: rule, tries, the app's answer | Nothing; it is kept in memory and starts empty after a restart |

To add a route: Instances > Point here (once per instance), then Rules > New rule.

A rule's address is one of two:

- A path, such as `/api/webhook/whatsapp/hr-puja`: it is on the business flow app (the armouring dashboard, `LASER_BUSINESS_FLOW_APP_BASEURL`), and the message goes with `Authorization: Bearer <JOB_SECRET>`. When the app moves, only that setting changes.
- A full address (`https://...`): another webhook. It is sent without any secret, so the JOB_SECRET never leaves for an address that is not the app's.

A wanted message is answered `202` at once and sent on. A failure to connect, a `5xx` or a `429` is tried again after 5 s, 30 s and 120 s; any other answer is final. A message still being sent when the service restarts is lost (kept in memory only). The rules are kept in a file (`RULES_FILE`, on the `webhook_data` volume).

In `.env`:

- `DASHBOARD_JOB_SECRET`: the dashboard's JOB_SECRET (already here for the replies). It opens the page, is checked on what Evolution sends, and goes on to the business flow app. Not set = every request is refused.
- `LASER_BUSINESS_FLOW_APP_BASEURL`: the business flow app's address, without a path. Not set = a message for a rule with a path is answered `503`, and Evolution sends it again later.
- `EVOLUTION_API_KEY` (already here) and `EVOLUTION_URL` (default `http://evolution-api:6026`): for the Instances tab and the list of groups. Not set = rules still work, and the webhook is set by hand (below).
- `MESSAGES_DATABASE_URL`: the Postgres every message is saved in (`postgres://user:password@host:5432/database`; add `?sslmode=require` for a hosted one). Not set = nothing is saved. On the server use the direct or session-mode address, not a transaction-pooled one (for example port 6543 at Supabase); the MCP service on Vercel may use the pooled one. Percent-encode special characters in the password, `$` included (compose reads `$` in `.env`). `sslmode=require` encrypts without checking the certificate; use `verify-full` where the host has a public CA. The login must be allowed to create a table in `public` on the first save.
- `WEBHOOK_URL`: this service's address as Evolution reaches it; default `http://webhook:6027`, right when both run from this compose file.
- `WEBHOOK_BIND`: default `127.0.0.1`, so the page opens on this machine only (from another one: `ssh -L 6029:127.0.0.1:6029 <this machine>`). `0.0.0.0` opens it to the network; the JOB_SECRET then travels over plain http.

Start it: `docker compose up -d --build webhook`, then `docker compose logs -f webhook` (at start: whether the database can be used and where the table is; then for each call from Evolution: whether the message was saved and the answer given; for each message sent on: rule, message id, try, status; never the message itself).

What "Point here" sets, for doing it by hand. An instance has one webhook, so look at what it has first; "Webhook by events" must stay off (it adds the event to the address) and base64 must be on (the file then comes inside the message, as `data.message.base64`):

    curl "$EVOLUTION_URL/webhook/find/<instance>" -H "apikey: $EVOLUTION_API_KEY"
    curl -X POST "$EVOLUTION_URL/webhook/set/<instance>" -H "apikey: $EVOLUTION_API_KEY" -H 'content-type: application/json' -d '{
      "webhook": {"enabled": true, "url": "http://webhook:6027/webhook/<instance>", "byEvents": false, "base64": true,
                  "headers": {"Authorization": "Bearer <JOB_SECRET>"}, "events": ["MESSAGES_UPSERT"]}}'

With base64 on, Evolution fetches every photo, video and file that WhatsApp receives to build its webhook; all but the ones a rule wants are dropped by this service. A file over about 3 MB does not reach an app on Vercel (it takes 4.5 MB a request); Recent shows `413`.

Try a rule without WhatsApp (a text has no file, so the dashboard answers "no file in the message"; Recent shows it as taken):

    curl -X POST http://127.0.0.1:6029/webhook/<instance> -H "Authorization: Bearer $DASHBOARD_JOB_SECRET" -H 'content-type: application/json' \
      -d '{"event": "messages.upsert", "data": {"key": {"remoteJid": "<a number of the rule>@s.whatsapp.net", "id": "TEST1"}, "message": {"conversation": "hello"}}}'

Develop: `cd webhook && cargo test` (no Evolution, RabbitMQ or network needed; the database tests run only with `TEST_DATABASE_URL`, a throwaway Postgres). The page is one file, `webhook/src/ui.html`, built into the program.

## MCP service (AI agents read and send MD AI's WhatsApp)

A small Go server (`mcp/`) for AI agents, deployed on Vercel and not part of docker compose. It has two tools:

- `read_messages`: the messages the webhook service saved for the instance `MD Sir AI`, newest first; filtered by chat, sender, text and dates (India time unless an offset is given), 50 at a time and at most 200. It only reads the table.
- `send_message`: a text to a phone number or a group id, always from the `md_sir_ai` number. It is published to the worker's queue, so `queued` means accepted for sending, not delivered.

The MCP endpoint is `/mcp`; every call needs `Authorization: Bearer <MCP_KEY>`, or the access token that signing in gives. `GET /health` answers `ok` without it.

Settings (names in `mcp/.env.example`):

- `MESSAGES_DATABASE_URL`: the webhook service's database, reachable from the internet, preferably with a read-only login. That login needs `GRANT SELECT ON whatsapp_messages TO <login>`, possible once the first message has created the table.
- `CLOUD_SQL_INSTANCE` and `GOOGLE_CREDENTIALS_JSON`: only when that database is Google Cloud SQL, both or none. The instance's connection name (`project:region:instance`), and the whole JSON key file of a service account with only the role Cloud SQL Client. Vercel has no fixed address, so without them its connection is refused unless the instance's authorized networks let everyone in. The instance needs a public IP and the project the Cloud SQL Admin API enabled. Login, password and database still come from `MESSAGES_DATABASE_URL`; its host is then not used (`postgres://<login>:<password>@cloudsql/<database>`). The webhook service does not use these: put its server's public address in the authorized networks.
- `AMQP_URL`: the worker's RabbitMQ at an address reachable from the internet (`amqps://` if it can: the password and messages cross it).
- `MCP_KEY`: a long random secret, 32 characters or more: make it with `openssl rand -hex 32`, never a phrase. Not set or shorter = every request is refused. Changing it disconnects everyone, claude.ai too.

Deploy: a Vercel project with the Root Directory `mcp`, these settings as environment variables, then `vercel --prod` or a push. Vercel's Deployment Protection must be off for this address. Connect Claude Code:

    claude mcp add --transport http whatsapp https://<project>.vercel.app/mcp --header "Authorization: Bearer <MCP_KEY>"

Connect claude.ai: Settings > Connectors > Add custom connector > `https://<project>.vercel.app/mcp` > Connect, then type the `MCP_KEY` on the page that opens. Only claude.ai and claude.com can sign in this way. Access is renewed by itself; after 30 days without use, connect again. Connections are not stored, so one cannot be cut off alone: change `MCP_KEY` to cut off all.

Develop: `cd mcp && go test ./...`; the database and queue tests run only with `TEST_DATABASE_URL` and `TEST_AMQP_URL` (throwaway Postgres and RabbitMQ). `go run .` listens on `PORT`, default 3000.
