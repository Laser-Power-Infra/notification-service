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

Evolution allows one webhook per instance. So each instance points at this small Rust service (`webhook/`, about 3 MB of memory, a 41 MB image), and the service sends each wanted message on to every app registered for that instance:

    POST /webhook/<instance>      Authorization: Bearer <JOB_SECRET>

The apps are a list in the code, `ROUTES` in `webhook/src/main.rs`: the instance, who the messages are from (the numbers in `WEBHOOK_FROM_<SENDER>`), and the app's address. One instance may have many lines.

| Instance | From | Goes to | Used for |
|---|---|---|---|
| `puja` | `hr` (`WEBHOOK_FROM_HR`) | `LASER_BUSINESS_FLOW_APP_BASEURL` + `/api/webhook/whatsapp/hr-puja` (the armouring dashboard) | A CV that HR sends to Puja becomes a candidate in HR > Recruitment |

A one-to-one message from one of the sender's numbers is answered `202` at once and sent on as it came, with the same `Authorization` header. A failure to connect, a `5xx` or a `429` is tried again after 5 s, 30 s and 120 s; any other answer is final. Everything else (another sender, a group, our own message, any other event) is answered `200` and dropped here, so nothing else of that WhatsApp leaves this machine. A message still being sent when the service restarts is lost (kept in memory only).

In `.env`:

- `DASHBOARD_JOB_SECRET`: the dashboard's JOB_SECRET (already here for the replies). The service checks it on what Evolution sends and sends it on to the app. Not set = every request is refused.
- `LASER_BUSINESS_FLOW_APP_BASEURL`: the app's address, e.g. `https://armouring-dashboard-v1.vercel.app`. Not set = a wanted message is answered `503`, and Evolution sends it again later.
- `WEBHOOK_FROM_HR`: HR's WhatsApp numbers, comma-separated (the last 10 digits are compared). Not set = nothing is sent on.

Start it: `docker compose up -d --build webhook`, then `docker compose logs -f webhook` (one line per message sent on: where to, message id, try, status; never the message itself).

Point the instance that receives the messages (Puja's, the name in `EVOLUTION_INSTANCE_PUJA`) at its address here, once. The `puja` in the address is the name in `ROUTES`, whatever the instance is called in Evolution. An instance has one webhook, so look at what it has now first:

    curl "$EVOLUTION_URL/webhook/find/<instance>" -H "apikey: $EVOLUTION_API_KEY"

Then set it. "Webhook by events" must stay off (it adds the event to the address) and base64 must be on (the file then comes inside the message, as `data.message.base64`). Evolution sends the headers as they are written here:

    curl -X POST "$EVOLUTION_URL/webhook/set/<instance>" -H "apikey: $EVOLUTION_API_KEY" -H 'content-type: application/json' -d '{
      "webhook": {"enabled": true, "url": "http://webhook:6027/webhook/puja", "byEvents": false, "base64": true,
                  "headers": {"Authorization": "Bearer <JOB_SECRET>"}, "events": ["MESSAGES_UPSERT"]}}'

If the instance already pointed somewhere else, that use stops until that app is added to `ROUTES`. With base64 on, Evolution fetches every photo, video and file that WhatsApp receives to build its webhook; all but the sender's are dropped by this service. A file over about 3 MB does not reach an app on Vercel (it takes 4.5 MB a request); the log shows `413`.

Try it without WhatsApp (a text has no file, so the dashboard answers "no file in the message"; the log line shows status 200):

    curl -X POST http://127.0.0.1:6029/webhook/puja -H "Authorization: Bearer $DASHBOARD_JOB_SECRET" -H 'content-type: application/json' \
      -d '{"event": "messages.upsert", "data": {"key": {"remoteJid": "<an HR number>@s.whatsapp.net", "id": "TEST1"}, "message": {"conversation": "hello"}}}'

Develop: `cd webhook && cargo test` (no Evolution, RabbitMQ or network needed).
