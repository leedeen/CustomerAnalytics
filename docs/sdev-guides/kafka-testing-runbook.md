# Kafka Testing Runbook

**Role:** SDEV reference · **Status:** Living — update it as the pipeline grows
**Origin:** written up from verifying `#006`; reused by `#007`, `#009`, `#013`

> Unlike `006-kafka-producer.md` (scaffolding, dead once its issue closed), this document is **meant to survive**. Every issue from here on needs to prove that bytes moved between real components, and these are the commands that show it.

---

## 0. The rule this whole document exists to serve

Almost every command below comes in a pair: **one that does a thing, one that shows you the result.**

| You ran | You must check |
|---------|----------------|
| `docker compose up` | `kafka-topics.sh --describe` |
| `kafka-configs.sh --alter` | `kafka-configs.sh --describe` |
| `curl` → `202` | the message in `kafka-console-consumer` |
| `go build` | `go test ./...` |
| `gofmt -w` | `gofmt -l` |

**The left column is the proxy. The right column is the thing.** Every "green over broken" incident in this project — five in `#005`, two in `#006` — was someone reading the left column and believing it.

Documented ways the left column has lied here:
- a Compose script that ran `set`, created nothing, and **exited 0**
- `docker compose up -d` succeeding while the topic did not exist
- a volume mounted on the wrong path, persisting nothing, erroring never
- `go build` green while the **test** package did not compile (test files aren't part of `go build`)
- `kafka-configs.sh --delete-config` printing `Invalid config(s)` while having **correctly applied** the change

Note the last two point opposite ways. Exit codes and error text are unreliable in *both* directions. Inspect the artefact.

---

## 1. Which port? (the thing that confuses everyone)

```bash
# Go app on the host connects to:
localhost:9094
# but our Kafka CLI commands use:
docker exec broker ... --bootstrap-server localhost:9092
```

Both are correct. `docker exec` runs **inside the broker container**, where `localhost` is the broker itself and 9092 is the `INTERNAL` listener. Your Go app runs on the **WSL host** and reaches the broker only through the published port, 9094 (`EXTERNAL`).

| Client location | Address |
|---|---|
| inside the container (`docker exec …`) | `localhost:9092` |
| on your machine (Go app, tests, probes) | `localhost:9094` |

See `glossary.md` → *bind vs. advertise*, and `#005`'s changelog for how this was learned the hard way.

---

## 2. Bring the stack up

```bash
docker compose up                      # broker + init-kafka (creates the topic, exits 0)
pkill -f 'exe/api'; go run ./cmd/api   # API on :8080
```

**`go run` does not hot-reload.** It compiles a fresh binary to `/tmp/go-build…/exe/api`; source edits require a restart. Killing the stale process first is not optional — during `#006` an API from 40 minutes earlier served requests with outdated code.

Confirm the API's startup log shows the broker list and topic it actually resolved. That line exists to make config drift loud; read it every time.

---

## 3. Inspect the topic

```bash
docker exec broker /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --topic click-events --describe
```

```
Topic: click-events  PartitionCount: 3  ReplicationFactor: 1  Configs:
  Partition: 0  Leader: 1  Replicas: 1  Isr: 1
```

| Field | Read it as |
|---|---|
| `PartitionCount: 3` | provisioned in `#005`; keys hash across these |
| `ReplicationFactor: 1` | one copy — no redundancy, and why `acks=all` can't be proven locally |
| `Isr: 1` | in-sync replicas, listed as **broker IDs** — this is "broker 1", not "one replica" |
| `Configs:` | **overrides only.** Empty = all defaults. This is how you confirm a config cleanup landed |

---

## 4. Watch messages arrive

```bash
docker exec -it broker /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic click-events \
  --property print.key=true --property print.timestamp=true
```

| Flag | Effect |
|---|---|
| *(no `--from-beginning`)* | only messages arriving from now on |
| `--from-beginning` | replays the topic from offset 0 |
| `--property print.key=true` | shows the partition key — **required to verify `session_id` keying** |
| `--property print.timestamp=true` | shows the envelope timestamp |
| `-it` | stays attached; `Ctrl+C` to exit |

Output is `CreateTime:<ms> ⇥ key ⇥ value`.

`CreateTime` means the *producer* chose that timestamp (see `glossary.md`). Decode it with:

```bash
date -u -d @<seconds>.<ms> +"%Y-%m-%dT%H:%M:%S.%3NZ"
```

---

## 5. Send traffic

```bash
curl -i -X POST http://localhost:8080/v1/events \
  -H 'Content-Type: application/json' \
  -d '[ … ]'
```

`-i` prints response headers — the status code *is* the acceptance criterion, so never omit it.

### Measure instead of guessing

```bash
curl -s -o /dev/null -w "status=%{http_code} time=%{time_total}s\n" ...
```

`-s` silent, `-o /dev/null` discards the body, `-w` prints chosen variables. This is what turned "it hung for a few seconds" into `status=503 time=7.426595s`. `curl --help` lists the rest; `time_connect` and `time_starttransfer` are the other useful ones.

---

## 6. Break it on purpose

```bash
docker compose stop broker    # simulate an outage
docker compose start broker   # restore
```

| Command | Effect |
|---|---|
| `stop` / `start` | container and data preserved |
| `down` | removes containers, **keeps** named volumes |
| `down -v` | **also deletes volumes** — topic and all messages gone |

Stopping the broker is the single highest-value test in the suite. During `#006` it proved three things at once: the real publisher was wired (not a stub), the publish sits inside the request path, and it is synchronous. **A `202` cannot distinguish a working producer from a stub — a `503` under outage can.**

---

## 7. Topic configuration

```bash
# read
docker exec broker /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name click-events --describe

# set / unset
... --alter --add-config    min.insync.replicas=2
... --alter --delete-config min.insync.replicas
```

Overrides apply immediately, no restart. **Always confirm with `--describe`** — during `#006` the delete printed an error while having worked.

⚠️ **Always revert experimental config.** A forgotten `min.insync.replicas=2` fails every subsequent publish and looks exactly like a broker bug.

---

## 8. Produce by hand (isolating the broker)

```bash
docker exec -it broker /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic click-events \
  --request-required-acks -1
```

Gives a `>>>` prompt where **every line you type becomes a message**. Use it to test the broker with your Go client removed from the picture.

Two warnings, both learned the hard way:
- Shell commands typed at `>>>` get **published to the topic**. That's how our poison-pill messages got there.
- `Ctrl+C` to exit before running anything else.

---

## 9. The Go gate

```bash
go build ./...   # compile errors — but NOT in _test.go files
gofmt -l .       # lists misformatted files; empty output = clean
go vet ./...     # suspicious-but-legal code
go test ./...    # compiles AND runs tests — the only one that sees test files
```

**Order matters.** Every Go tool parses before it does anything, so a syntax error blinds `gofmt`, `vet`, and your editor's auto-import at the same time. `go build` is the only one useful on broken code — fix the build first, then the rest become meaningful.

`go build ./...` passing while `go test ./...` fails to compile is a real state this project has been in. **`go test ./...` is the gate.**

### Who's actually running

```bash
ss -ltnp | grep 8080                # which process owns the port
ps -eo pid,lstart,cmd | grep api    # when it started
```

`lstart` catches the stale-binary trap: a process older than your last edit is not running your code.

---

## 10. Verifying the worker (consumer side)

Added after `#007`. These are the three tests that actually prove a consumer works; the first two need more than one run, which is why they get skipped.

### 10.1 Inspect the consumer group — the tool we should have used sooner

```bash
docker exec broker /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --list

docker exec broker /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe \
  --group customer-analytics-worker-group
```

`--describe` prints one row per partition:

| Column | Read it as |
|---|---|
| `CURRENT-OFFSET` | your committed bookmark |
| `LOG-END-OFFSET` | how far the topic goes |
| `LAG` | the gap — how far behind you are |
| `CONSUMER-ID` / `HOST` | **which instance owns this partition** |

This is the direct read of everything the tests below infer. If `CURRENT-OFFSET` doesn't advance, your commits aren't landing. If `LAG` grows, the worker can't keep up (see NFR §3.1). With two instances running, the `CONSUMER-ID` column *shows you the partition split* without needing to compare terminals.

### 10.2 Consumer-group split (needs two instances)

```bash
go run ./cmd/worker      # terminal A
go run ./cmd/worker      # terminal B, ~5s later — Kafka rebalances
```

Send a batch of 3 events across 2 sessions with **fresh** `event_id`s. The events must **split** across terminals with zero overlap. Both terminals showing all three means they aren't sharing a group and the criterion fails.

Expect terminal A to pause briefly when B joins — that's the rebalance.

⚠️ **Capped at the partition count.** `click-events` has 3 partitions, so a 4th instance sits idle. That's why `#005` provisioned 3.

### 10.3 Offsets survive a restart

```
Ctrl+C all workers  →  start one  →  watch the first few seconds
```

- **Quiet at "Waiting for events..."** → commits are landing ✅
- **Old messages replay** → they aren't ❌

You don't need to send anything; the silence *is* the result. A fresh group ID reads from the oldest offset (`StartOffset` default), which is what a broken-commit run looks like — don't confuse the two.

This is the mechanism `#010` assumes exists. **A bookmark you haven't closed and reopened the book on is a bookmark you haven't verified.**

### 10.4 Error branches — the topic already has fixtures

`click-events` contains junk from earlier testing, and it exercises *two different* paths:

| Message | Fails at | Branch |
|---|---|---|
| `sdasda` (raw text) | `json.Unmarshal` | unmarshal error — logs partition/offset/raw |
| `{"probe":"…"}` | **valid JSON**, decodes to a zero-value event | `Validate()` — handler error |

**Malformed bytes and well-formed-but-wrong are different failure classes.** Confirm both branches fire; `#009` will need to treat them differently.

---

## 11. What you cannot prove locally

Be honest in changelogs about which criteria are *observed* and which are *inspected*:

| Claim | Provable here? |
|---|---|
| message reached Kafka | ✅ console consumer |
| keyed by `session_id` | ✅ `print.key=true` |
| broker down → `503` | ✅ `compose stop broker` |
| publish is synchronous | ✅ implied by the `503` |
| consumer group splits partitions | ✅ two instances, §10.2 |
| offsets actually commit | ✅ restart, §10.3 |
| clean shutdown vs. crash are distinguishable | ✅ `Ctrl+C` → no `[FATAL]`; broker down → `[FATAL]`, exit 1 |
| **`acks=all` in effect** | ❌ **not at RF=1** — `acks=all` and `acks=1` behave identically with one replica. The `min.insync.replicas=2` experiment came back inconclusive in `#006`. Verify by tracing the setting to the wire and say so. |

A criterion verified by inspection is fine. A criterion verified by inspection and *recorded as observed* is a lie that outlives you.
