# ADR-0002: HTTP/REST (not WebSockets) for ingest

**Status:** Accepted
**Date:** 2026-06-25
**Deciders:** SA

## Context
The browser collector needs to send batched click data to the backend over the internet. The collector sends **periodic batches** (e.g. every 5 seconds) — it does *not* need the server to push data back. We need the transport to be cheap to scale across potentially thousands of concurrent users.

## Decision
The collector sends data via **HTTP/REST** — a `POST /v1/events` request per batch. (See [api-contract.md](../api-contract.md).)

## Consequences
### Positive
- **No persistent connection per user.** A WebSocket holds an open socket (and server memory) for every connected browser. With periodic batches, that's wasted resource. A stateless POST connects, delivers, disconnects.
- **Scales trivially.** Stateless requests sit behind any load balancer; any API replica can serve any request.
- **Simple and debuggable.** It's `curl`-able; every proxy, CDN, and tool understands HTTP. A junior can test it from a terminal.
- **Backpressure is natural.** If the server is overloaded it returns `503`; the client retries. No connection state to reconcile.

### Negative / Trade-offs
- **No server→client push.** We can't proactively send anything to the browser. We don't need to today — but if a future feature required live two-way comms, this transport wouldn't serve it.
- **Per-request overhead.** Each batch re-pays TCP/TLS setup. Batching every 5 seconds (not every click) keeps this overhead negligible — which is exactly why the collector batches.

### Hard-to-reverse aspects
- Low. The transport is an edge concern; switching the collector + endpoint later wouldn't ripple into the queue/worker/DB.

## Alternatives considered
- **WebSockets** — justified when you need low-latency, bidirectional, continuous streams (chat, live trading, multiplayer). Our traffic is one-directional periodic batches, so the persistent-connection cost buys us nothing.
- **gRPC** — excellent for *service-to-service* calls (strong typing, streaming, efficient binary). Overkill and awkward from a browser collector. Worth reconsidering later for *internal* communication if we add more services.
- **Raw TCP / UDP** — far too low-level; we'd be reinventing HTTP's reliability and tooling for no benefit.
