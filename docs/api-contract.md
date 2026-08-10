# API Contract — CustomerAnalytics Ingest Service

**Status:** Stable · **Owner:** Solution Architect · **Last updated:** 2026-06-25

## 1. Purpose

This is the contract between the browser collector and the Ingest API. A contract means: once published, clients depend on it. Changing it in a breaking way requires a new version (§6). Implementation is tracked by `#003` (endpoint) and `#004` (validation).

## 2. Conventions
- Base path is **versioned**: `/v1`. This lets us ship a `/v2` later without breaking existing collectors.
- All request and response bodies are `application/json; charset=utf-8`.
- Timestamps are **RFC 3339, UTC** (e.g. `2026-06-25T14:03:09Z`).

## 3. `POST /v1/events`

Submit a batch of click events. See [data-model.md](data-model.md) for field definitions.

### Request
- **Headers:** `Content-Type: application/json`
- **Body:** a **non-empty JSON array** of event objects.

```http
POST /v1/events HTTP/1.1
Content-Type: application/json

[
  {
    "event_id": "5f9c2b7e-3a1d-4e8b-9c6a-2f0d4b8e1a37",
    "type": "click",
    "element_id": "buy-now-button",
    "page_url": "https://shop.example.com/product/42",
    "session_id": "sess_abc123",
    "occurred_at": "2026-06-25T14:03:09Z"
  }
]
```

### Limits (protect the server from a single abusive request)
| Limit | Value (assumption) | Why |
|-------|--------------------|-----|
| Max body size | 1 MB | Cap memory per request; reject with `413` beyond it. |
| Max events per batch | 500 | Bound work per request; reject with `400` beyond it. |

### Responses

| Status | Meaning | When |
|--------|---------|------|
| `202 Accepted` | We've taken responsibility for the batch (it's safely in Kafka). | All events valid **and** published with `acks=all`. |
| `400 Bad Request` | The batch is malformed or an event failed validation. | Bad JSON, empty array, missing/invalid field, unknown `type`, too many events. |
| `413 Payload Too Large` | Body exceeded the size cap. | Body > 1 MB. |
| `415 Unsupported Media Type` | Wrong `Content-Type`. | Not `application/json`. |
| `503 Service Unavailable` | We could not reach Kafka — **the client should retry.** | Broker unreachable/timeout. |

> **Why `202`, not `200`?** `200 OK` implies "done." But when we answer, the event is only *queued*, not yet in the database. `202 Accepted` is the honest HTTP semantic for "received and will be processed." This wording is a deliberate design choice, not a detail.

> **Why `503` and not a silent buffer?** Returning `503` tells the client "not now, try again," preserving our durability promise (we never return `202` for data we might lose). The collector should retry with backoff. See [system-design.md §6.1](system-design.md#61-publish-to-kafka-before-returning-202--adr-0003).

### Success response
```http
HTTP/1.1 202 Accepted
Content-Type: application/json

{ "accepted": 1 }
```

### Error response shape
A consistent error envelope so clients can parse failures programmatically:
```http
HTTP/1.1 400 Bad Request
Content-Type: application/json

{
  "error": "validation_failed",
  "message": "event[0]: field 'session_id' is required",
  "index": 0
}
```

### Idempotency
Because the network is unreliable, a collector may resend a batch it already sent (e.g. after a `503`). Each event's `event_id` lets the storage layer ignore duplicates ([data-model.md §5.1](data-model.md#51-indicative-ddl--a-starting-point-youll-own-in-008009-not-a-handout)). Clients should reuse the same `event_id` on retry, **not** generate a new one.

## 4. `GET /v1/healthz`

Liveness/readiness probe (tracked by `#012`).

| Status | Body | When |
|--------|------|------|
| `200 OK` | `{ "status": "ok" }` | The service is up and can reach Kafka. |
| `503 Service Unavailable` | `{ "status": "degraded" }` | Kafka is unreachable — a load balancer should stop sending traffic here. |

## 5. Try it with curl

Live since `#006` — the full path (API → Kafka) is implemented and verified. For the end-to-end procedure with a consumer attached, see [sdev-guides/kafka-testing-runbook.md](sdev-guides/kafka-testing-runbook.md).

```bash
curl -i -X POST http://localhost:8080/v1/events \
  -H 'Content-Type: application/json' \
  -d '[{"event_id":"5f9c2b7e-3a1d-4e8b-9c6a-2f0d4b8e1a37","type":"click","page_url":"https://x.test/","session_id":"sess_abc123","occurred_at":"2026-06-25T14:03:09Z"}]'
```

> ⚠️ **A `202` alone proves nothing.** The response looks identical whether the event reached Kafka or a stub swallowed it. Confirm the message in `kafka-console-consumer` — see the runbook.

### 5.1 Observed behaviour when the broker is down

Verified in `#006`: the handler returns `503` as specified — but takes **~7.4 seconds** to do so. That is the client library retrying (10 attempts with quadratic backoff) *underneath* your request, and it blows the p99 target in [non-functional-requirements.md §3.2](non-functional-requirements.md). The `503` is still correct; only the latency is wrong. `#012` owns the fix, since a health probe that answers in 7 seconds is a health probe a load balancer has already given up on.

## 6. Versioning & change policy
- **Non-breaking** changes (adding an *optional* field, adding a new `type`) can ship within `/v1`.
- **Breaking** changes (renaming/removing a field, making an optional field required) require `/v2`; `/v1` keeps working until all collectors migrate.

## 7. Open questions
1. **Auth:** should `POST /v1/events` require an API key or origin check? (Mirrors the security Open Question in [non-functional-requirements.md](non-functional-requirements.md).)
2. **Partial batch failure:** if event 3 of 10 is invalid, do we reject the whole batch (current design — simplest) or accept the 9 good ones and report the 1? Whole-batch rejection is the v1 choice; revisit if collectors find it painful.
3. **Rate limiting:** per-IP/per-key limits and the matching `429 Too Many Requests` response — needed before exposing publicly.
