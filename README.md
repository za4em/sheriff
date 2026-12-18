# Sheriff

Sheriff scores chat messages. You send a batch, and each message comes back as a decision: an action (`allow`, `hide`, `mute`, or `escalate`) and a score per category.

Send `Authorization: Bearer $SHERIFF_API_KEY` on every call. That key is tenant `local`. The process also needs `SHERIFF_KEY_PEPPER`. Tenant keys are stored as an HMAC of that pepper. Starting the process inserts the local key when that row is missing. A different `SHERIFF_API_KEY` does not replace the stored key.

## Add a tenant

`POST /v1/tenants` adds a tenant. Only tenant `local` can call it. Send `Authorization: Bearer $SHERIFF_API_KEY`.

The body is:

```json
{
  "id": "acme",
  "api_key": "replace-with-a-secret"
}
```

The response is `201` and this body:

```json
{
  "id": "acme"
}
```

The new key is usable on the next request without a restart. Send `Authorization: Bearer replace-with-a-secret` for tenant `acme`. The key must be at least 32 characters. A shorter key returns 400. `SHERIFF_API_KEY` is not held to that length.

Sending the same id and the same key again returns `201`. A different key for that id, or the same key for another id, returns `409`.

`DELETE /v1/tenants/{id}` removes that tenant's key. Only tenant `local` can call it. Deleting `local` returns 403. A missing id returns 404. Messages, decisions, and webhooks stay.

A tenant id starts with a letter or a digit. The rest is letters, digits, `_`, or `-`. The id is case sensitive. Do not reuse `local`. One key belongs to one tenant.

A call reads and writes only that tenant's messages, decisions, and webhooks.

## Score without saving

`POST /v1/score` returns one result per message. It is a one-time call: those messages are not kept, they are not used as context for later messages, and the other endpoints do not return them. If scoring does not finish within 5 seconds, the call returns 504.

A request holds at most 100 messages. `text` holds at most 4000 characters. `timestamp` must be within 86400 seconds of the server clock. Anything outside those limits returns 400. An unknown field returns 400.

```json
[
  {
    "message_id": "m1",
    "room_id": "room-1",
    "user_id": "u1",
    "text": "hello",
    "timestamp": 1710000000
  }
]
```

```json
[
  {
    "message_id": "m1",
    "status": "ready",
    "action": "allow",
    "categories": { "insult": 0.01, "spam": 0.02 },
    "error": null
  }
]
```

`categories` has a score for each of these: `insult`, `bullying`, `grooming`, `hate`, `threat`, `scam`, `illegal_activity`, `doxxing`, `spam`.

A message that could not be scored uses the same fields. `status` is `failed`, `action` and `categories` are null, and `error` says why.

Sheriff asks one set of questions about each window of messages. It scores a message on its own only when a window that contains that message hits a category. `SHERIFF_MESSAGES_WINDOW` defaults to 30. `SHERIFF_BATCH_OVERLAP` defaults to half of that window.

## Save, then get the decision later

`POST /v1/messages` takes the same JSON and returns `202`. The decision is stored. Sending the same `message_id` again, with the same `room_id`, `user_id`, and `text`, returns `202` and does not score it again. A different `room_id`, `user_id`, or `text` for that id returns 409.

Retained messages older than `SHERIFF_RETENTION_DAYS` are deleted. The default is 30. `0` keeps every row. A message that a pending score still needs is kept.

`GET /v1/rooms/{room_id}/decisions` lists that room's stored decisions, oldest timestamp first, then `message_id`. Each object has the same fields as a `POST /v1/score` result. A row can still be `pending`: `action`, `categories`, and `error` are null until the worker finishes. Poll until `status` is `ready` or `failed`.

Repeat a message id as `id[]`. One id is `?id[]=m1`. Several are `?id[]=m1&id[]=m2`. `?id=m1` returns 400.

Other filters:

- `user_id` keeps one user.
- `after` is a timestamp. The list keeps messages whose timestamp is greater than that value.
- `category` keeps decisions whose score for that category is at least `SHERIFF_SCORE_THRESHOLD` (default `0.8`). An unknown name returns 400.
- `limit` defaults to 50 and must be from 1 to 100. Anything else returns 400.

`GET /v1/stream` is the same save, over a websocket. Send the JSON array as a text frame. Each decision arrives later as its own text frame. A problem before the job starts arrives immediately as `{"error":"..."}`.

## Webhooks

`POST /v1/webhooks` registers a URL for the tenant. The body is:

```json
{
  "url": "https://example.com/sheriff"
}
```

The response is `201` and this body:

```json
{
  "id": 1,
  "url": "https://example.com/sheriff",
  "secret": "a-new-secret"
}
```

The URL must be `https`, and the host must be a public name that contains a dot. A private, loopback, or link-local address is refused. An empty URL, or one that fails those checks, returns 400. A tenant can store 10 URLs. The 11th returns 400. Each call stores a new endpoint and a new secret.

Sheriff posts each finished decision for a saved message to every URL for that tenant, including a decision that failed. The body is the decision JSON. `Content-Type` is `application/json`. `X-Sheriff-Signature` is the hex HMAC-SHA256 of the raw body, keyed by that endpoint's secret. The call waits up to 5 seconds. A failed post is not retried. `POST /v1/score` does not post a webhook.

## Cache

Redis is the cache, on port 6379. A finished decision is written to a stream every instance reads, so the instance still holding the HTTP call or websocket can deliver it. Redis also claims the webhook, so only one instance posts it.

## Queue

RabbitMQ is the queue, on port 5672. A score job goes there so any instance can take it, and a failed attempt goes back on the queue.

## Observability

`GET /health` returns 200 when Postgres and Redis answer, and 503 otherwise. The body is empty. `GET /metrics` is on port 9091. Prometheus, on port 9090, scrapes that port: decisions, latency, queue depth, retries, webhook failures, and open websockets. Grafana, on port 3001, shows that scrape.

## Load testing

k6 can run three load tests against the mock provider. `POST /v1/messages` and `GET /v1/stream` both publish to `sheriff.score`.

Mock provider at 100ms, 100 workers each. Messages and sockets together, split about evenly. Highest rate where the socket median stayed under a second and every socket decision arrived. The next step up, about 100/s more, put that median over a second.

| Instances | Messages/s | Socket median | 202 p95 |
| --- | --- | --- | --- |
| 4 | 700 | 190ms | 16ms |
| 6 | 600 | 169ms | 19ms |
| 8 | 600 | 297ms | 20ms |
| 10 | 500 | 585ms | 26ms |

`loadtest/score.js` calls `POST /v1/score`. `loadtest/messages.js` calls `POST /v1/messages`. Both take:

- `RATE`, requests per second. Default `20`.
- `DURATION`, how long the run lasts. Default `2m`.
- `BATCH`, messages in one request. Default `1`.

`loadtest/ws.js` holds websockets open. It takes:

- `VUS`, how many sockets stay open. Default `20`.
- `HOLD_MS`, how many milliseconds each socket stays open. Default `120000`.
- `BATCH`, messages in one send. Default `1`.
- `INTERVAL_MS`, pause between sends on one socket. Default `1000`.

How to start a run is in `loadtest/README.md`.
