# AGENTS.md

Operational and usage guide for AI coding assistants working with or contributing to
`github.com/go-yaaf/yaaf-common-pubsub`. Human-facing overview lives in `README.md`; extended
narrative reference lives in `llms.txt`.

## What this library is for

`github.com/go-yaaf/yaaf-common-pubsub` is a Go middleware library that implements the
`messaging.IMessageBus`, `messaging.IMessageProducer`, and `messaging.IMessageConsumer` interfaces
from [`yaaf-common`](https://github.com/go-yaaf/yaaf-common) (v1.3+) on top of **Google Cloud
Pub/Sub** (`cloud.google.com/go/pubsub/v2`).

Use this library when building YAAF-based Go services that need:
- Interface-driven Pub/Sub messaging against GCP (`pubsub://<project-id>`).
- Local development and testing against the Pub/Sub emulator (`PUBSUB_EMULATOR_HOST`).
- A single URI-based factory (`gpubsub.StreamingFactory`) that connects to Pub/Sub for
  `pubsub://` URIs and falls back to `messaging.NewInMemoryMessageBus()` for any other scheme.

It is a **library**, not a standalone service (`examples/pubsub/` is a runnable demo inside the
root module).

- Language: Go (see `go.mod` for the toolchain version).
- Single library package: `gpubsub/`.
- Pub/Sub client: **`cloud.google.com/go/pubsub/v2`**.

## How to use it (v1.3 API)

All `IMessageBus`, `IMessageProducer`, and `IMessageConsumer` operations in `yaaf-common v1.3+`
accept `ctx context.Context` as their first parameter. Passing `nil` is normalized internally to
`context.Background()`, though callers should pass a real context for cancellation and timeouts.

### 1. Install and import

```bash
go get github.com/go-yaaf/yaaf-common-pubsub
```

```go
import (
    "github.com/go-yaaf/yaaf-common-pubsub/gpubsub"
    "github.com/go-yaaf/yaaf-common/messaging"
)
```

### 2. Connect and check connectivity

Entry points are `gpubsub.NewPubSubMessageBus(uri)` (strict `pubsub://<project-id>`) and
`gpubsub.StreamingFactory(uri)` (`pubsub://` → Pub/Sub; any other scheme → in-memory bus).

```go
// Optional for local emulator (must be set before creating the bus):
// _ = os.Setenv("PUBSUB_EMULATOR_HOST", "localhost:8681")

bus, err := gpubsub.NewPubSubMessageBus("pubsub://my-gcp-project")
// Or: bus, err := gpubsub.StreamingFactory(os.Getenv("STREAMING_URI"))
if err != nil {
    return err
}
defer bus.Close()

if err := bus.Ping(ctx, 3, 1); err != nil { // retries=3, intervalInSeconds=1
    return err
}
```

### 3. Define a message type and factory

Messages implement `messaging.IMessage` (usually by embedding `messaging.BaseMessage`) and must
provide a `messaging.MessageFactory` (`func() messaging.IMessage`) returning a non-nil pointer for
JSON unmarshaling.

```go
type OrderEvent struct {
    messaging.BaseMessage
    OrderID string `json:"orderId"`
}

func (m *OrderEvent) Payload() any { return m.OrderID }

func newOrderEvent() messaging.IMessage { return &OrderEvent{} }
```

### 4. Publish messages

**One-off or multi-topic batch** via `bus.Publish` (marshals all messages upfront, creates
per-topic publishers, enqueues all messages, then awaits all publish results for client batching,
and stops publishers on return):

```go
err := bus.Publish(ctx, &OrderEvent{
    BaseMessage: messaging.BaseMessage{MsgTopic: "orders", MsgSessionId: "s1"},
    OrderID:     "ord-123",
})
```

**High-throughput / long-lived publishing** via `CreateProducer` (reuses a single
`*pubsub.Publisher` for one topic; skips `nil` messages and messages whose `Topic()` does not match
the producer's topic; sets `OrderingKey = msg.Addressee()` when `ENABLE_MESSAGE_ORDERING=true`):

```go
producer, err := bus.CreateProducer(ctx, "orders")
if err != nil {
    return err
}
defer producer.Close()

if err := producer.Publish(ctx, msg1, msg2); err != nil {
    return err
}
```

### 5. Subscribe asynchronously (callback-driven)

`Subscribe` starts a background receive loop and invokes the callback per message. Return `true` to
ACK, `false` to NACK (trigger redelivery). Stop the loop by cancelling `ctx`, calling `Unsubscribe`
(which also deletes the subscription server-side), or calling `Close`.

```go
subCtx, cancel := context.WithCancel(ctx)
defer cancel()

subID, err := bus.Subscribe(subCtx, "order-worker", newOrderEvent, func(msg messaging.IMessage) bool {
    ev, ok := msg.(*OrderEvent)
    if !ok {
        return true // drop unexpected type
    }
    // process ev...
    return true // ACK (false = NACK / redeliver)
}, "orders")
if err != nil {
    return err
}
defer bus.Unsubscribe(context.Background(), subID) // deletes subscription server-side
```

### 6. Consume synchronously (pull-style `Read`)

`CreateConsumer` returns a consumer whose `Read(ctx, timeout)` blocks until one message arrives,
`ctx` is cancelled (returns `ctx.Err()`), or `timeout` expires (returns an error wrapping
`context.DeadlineExceeded`). Pass `timeout == 0` to block until `ctx` is cancelled.

```go
consumer, err := bus.CreateConsumer(ctx, "order-reader", newOrderEvent, "orders")
if err != nil {
    return err
}
defer consumer.Close()

msg, err := consumer.Read(ctx, 5*time.Second)
if errors.Is(err, context.DeadlineExceeded) {
    // no message arrived before timeout
} else if err != nil {
    return err
}
```

### Key usage constraints

- `Subscribe` and `CreateConsumer` accept **exactly one** topic (they error otherwise).
- `Push` and `Pop` are intentionally unsupported (Pub/Sub is not a queue); use `Publish` +
  `Subscribe`/`CreateConsumer`.
- In Pub/Sub, a subscription only receives messages published **after** the subscription exists.
- Connection URIs must **not** contain userinfo (`user:pass@`). Both project IDs and
  topic/subscription IDs are validated against strict regexes.
- `Close()` is idempotent; calling `Subscribe` after `Close()` returns an error.
- `Close()` on a `Consumer` is a no-op because subscription lifecycle is owned by the adapter.

## Configuration (env vars & `yaaf-common/config`)

`PUBSUB_AUTO_CREATE_RESOURCES` and `PUBSUB_MAX_MESSAGE_BYTES` are read via `getConfigValue`, which
checks `config.Get()` programmatic overrides first (e.g. `config.Get().AddConfigVar`) and falls back
to `os.LookupEnv` (because `BaseConfig.ScanEnvVariables` only scans keys pre-registered inside
`yaaf-common`).

| Key | Default | Effect |
|-----|---------|--------|
| `PUBSUB_EMULATOR_HOST` | unset | Google client env var; connects to a local emulator (no auth/TLS). Must be unset in production. |
| `PUBSUB_AUTO_CREATE_RESOURCES` | `true` | `false` → missing topics/subscriptions return an error instead of being created on demand. Constant: `cfgAutoCreateResources`. |
| `PUBSUB_MAX_MESSAGE_BYTES` | `10485760` (10 MiB) | Inbound payload cap in `rawToMessage`; `<= 0` disables. Constant: `cfgMaxMessageBytes`. |
| `ENABLE_MESSAGE_ORDERING` | `false` | `yaaf-common` key; enables ordering on publishers (using `msg.Addressee()`) and new subscriptions. |
| `PUBSUB_ACK_DEADLINE` | `10` | `yaaf-common` key; ack deadline in seconds for newly created subscriptions (clamped to `[0, math.MaxInt32]`). |
| `PUBSUB_NUM_OF_GOROUTINES` | `0` | `yaaf-common` key; `ReceiveSettings.NumGoroutines`. |
| `PUBSUB_MAX_OUTSTANDING_MESSAGES` | `0` | `yaaf-common` key; `ReceiveSettings.MaxOutstandingMessages`. |
| `PUBSUB_MAX_OUTSTANDING_BYTES` | `0` | `yaaf-common` key; `ReceiveSettings.MaxOutstandingBytes`. |

When adding a new knob in this repo, define a `cfg*` constant near the others in
`gpubsub/pubsub_adapter.go` and read it through a small helper using `getConfigValue`.

## Repository layout

| Path | Purpose |
|------|---------|
| `gpubsub/pubsub_adapter.go` | Adapter struct, `NewPubSubMessageBus`, `Ping`/`Close`/`CloneMessageBus`, compile-time interface assertions, path/URI/ID validation, `sanitizeURLError`, config helpers, `rawToMessage`/`messageToRaw`. |
| `gpubsub/pubsub_message_bus.go` | Data-plane + admin logic: `Publish`, `Subscribe`, `Unsubscribe`, `Push`/`Pop`, `CreateProducer`/`CreateConsumer`, `pubSubProducer`, `pubSubConsumer`, `buildPubSubMessage`, `getOrCreateTopic`/`getOrCreateSubscription`. |
| `gpubsub/streaming_factory.go` | `StreamingFactory(uri)` — dispatches on URI scheme (`pubsub://` → Pub/Sub, otherwise `messaging.NewInMemoryMessageBus`). |
| `gpubsub/validation_test.go` | Unit tests for `validateResourceName` and `validateProjectID`. |
| `gpubsub/pubsub_adapter_test.go` | Emulator-free unit tests + in-process `pstest` (over `bufconn`) integration tests covering config, URI/credential safety, serialization, guards, lifecycle, batching, ordering, auto-creation, and concurrency. |
| `test/` | Integration tests (`package test`) targeting a running Pub/Sub emulator (skipped when `CI` is set via `skipCI`). |
| `examples/pubsub/` | Runnable demo (publisher/logger/aggregator) inside the root module. |
| `.github/workflows/build.yml` | CI workflow: test + vuln scan + release. |
| `test/docker-compose.yml`, `examples/docker-compose.yml` | Local emulator + UI compose files. |

## Architecture & data flow

- `pubSubAdapter` (in `gpubsub/pubsub_adapter.go`) holds `*pubsub.Client`, validated `projectID`,
  `uri`, and a mutex-guarded `cancels` map + `closed` flag. Compile-time assertions guarantee
  `*pubSubAdapter`, `*pubSubProducer`, and `*pubSubConsumer` implement `yaaf-common/messaging`
  interfaces.
- **Serialization is JSON** via `yaaf-common/entity` (`Marshal`/`Unmarshal`). Outbound:
  `messageToRaw`. Inbound: `rawToMessage(factory, bytes)` — rejects `nil` factory, oversized bytes,
  `nil` factory return, invalid JSON, and JSON `"null"` payloads.
- **Admin vs data plane (v2 split):**
  - Admin (create/get/delete topics & subscriptions) → `client.TopicAdminClient` /
    `client.SubscriptionAdminClient` with `pubsubpb.*` types and **fully qualified names**.
  - Data plane → `client.Publisher(name)` (publish) and `client.Subscriber(name)` (receive).
- **Resource names:** admin calls require FQNs built by `topicPath`/`subscriptionPath`
  (`projects/{projectID}/topics/{id}` etc.).

## Build / test / lint commands

```bash
go build ./...                 # compile everything
go vet ./...                   # static checks
go test -race ./gpubsub/...    # unit + in-process pstest/bufconn tests (no emulator needed)
CI=true go test -race ./...    # full run; test/ skips via skipCI
go mod tidy                    # after changing imports/deps
```

- **External emulator tests** (`test/`) require a running emulator. Start one with
  `docker compose -f test/docker-compose.yml up`, unset `CI`, then `go test ./test/...`.
- Prefer adding emulator-free tests in `package gpubsub` using `pstest.Server` served over
  `google.golang.org/grpc/test/bufconn` (see `newTestServerAndBus` in
  `gpubsub/pubsub_adapter_test.go`) so they run reliably in sandboxed/CI environments with no TCP
  sockets or external emulator.

## Invariants an agent MUST preserve

**Pub/Sub v2 API**
- Import `cloud.google.com/go/pubsub/v2` and `.../v2/apiv1/pubsubpb`. There is **no** `Topic` /
  `Subscription` handle type and **no** `Exists()` in v2. Check existence with `GetTopic` /
  `GetSubscription` + `status.Code(err) == codes.NotFound`.
- Tolerate `status.Code(err) == codes.AlreadyExists` on `CreateTopic` / `CreateSubscription` so
  concurrent callers race cleanly.
- Publish via `*pubsub.Publisher`; receive via `*pubsub.Subscriber`. Message ordering is a
  publisher/subscription setting (`Publisher.EnableMessageOrdering`,
  `Subscription.EnableMessageOrdering`), **not** a topic-config field.

**Resource-name, project-ID, and secret safety**
- Every topic/subscription id reaching an admin call goes through `validateResourceName` first
  (`getOrCreateTopic`, `getOrCreateSubscription`, `Unsubscribe`).
- `projectID` from the URI host goes through `validateProjectID`.
- Reject URIs with userinfo (`parsedURI.User != nil`), and run `url.Parse` errors through
  `sanitizeURLError` so `*url.Error.URL` never leaks credentials into errors or logs.

**Subscription lifecycle (no goroutine leaks)**
- `Subscribe` derives `subCtx, cancel := context.WithCancel(ctx)` from the caller's context,
  checks `r.closed` under `r.mu` before registering `handle` in `r.cancels`, and cancels any
  replaced handle with the same subscription id.
- `Unsubscribe` cancels the local loop **before** deleting the subscription server-side.
- `Close` is idempotent: under `r.mu`, sets `r.closed = true`, cancels every handle, clears
  `r.cancels`, then closes `r.client` outside the lock.

**Publish batching & cleanup**
- `pubSubAdapter.Publish` marshals all non-nil messages upfront, registers `defer` `Stop()` on
  `publishersMap` **before** creating any publisher (preventing leaks on partial topic errors),
  enqueues all publishes before calling `result.Get(ctx)`, and stops all publishers on return.
- `pubSubProducer.Publish` keeps a zero-extra-slice fast path for single messages and batches
  multi-message calls via two-pass `Publish` + `Get(ctx)`.

**Malformed-message policy (deliberate)**
- On `rawToMessage` failure in `Subscribe` (invalid JSON, oversized payload, or JSON `"null"`),
  the message is **Ack'd (dropped) and logged at Error with its id** to prevent poison-message
  redelivery loops. Do not silently change this to Nack/DLQ without an explicit decision.

**`Read` concurrency**
- `Consumer.Read` creates a single derived context (`WithTimeout` when `timeout > 0`, otherwise
  `WithCancel`) with `defer cancel()`, hands the first message out via a buffered channel (size 1),
  Acks it and cancels, and Nacks any extra prefetched messages. Returns `parentCtx.Err()` on caller
  cancellation and wraps `context.DeadlineExceeded` on timeout.

## Conventions

- Match surrounding style: region banner comments (`// region ... ---`), doc comments on exported
  and unexported functions, package doc comment in `pubsub_adapter.go`.
- Wrap errors with **`%w`** (`fmt.Errorf("...: %w", err)`) to preserve `errors.Is` / `errors.As`
  chains; keep error messages lowercase without trailing punctuation.
- Use explicit imports (`entity`, `messaging`) — avoid dot imports.
- Keep compile-time interface assertions in `pubsub_adapter.go`.
- Follow Go initialism casing for unexported identifiers (`projectID`, `subscriptionID`, `subID`).
- Adapter methods use receiver name `r`; producers `p`; consumers `c`.
- Keep serialization JSON-only (that is what the framework and consumers expect).
- Do not commit secrets; auth uses Google Application Default Credentials (no keys in-repo).

## Security-sensitive areas (touch with care)

- `rawToMessage` — untrusted-input sink (inbound bytes, size guard, nil/JSON `"null"` guards).
- `validateResourceName` & `validateProjectID` — path-injection / traversal guards.
- `sanitizeURLError` & userinfo check — prevents leaking embedded credentials in error strings.
- `autoCreateResources` / `getConfigValue` — prevents resource exhaustion when disabled via env or
  config override.
- `Ping` — lightweight `ListTopics` (page size 1) probe bounded by `pingTimeout` and caller `ctx`.

## Gotchas

- `Subscriber.ID()` panics on a name without a `/`; always pass FQNs (the code does).
- `url.Parse` embeds the raw URL inside `*url.Error.Error()` — always sanitize with
  `sanitizeURLError` before returning or logging.
- `BaseConfig.ScanEnvVariables()` in `yaaf-common` ignores env vars it does not pre-register —
  always read repo-specific env vars through `getConfigValue`.
- `examples/pubsub/` is part of the **root module** (it has no separate `go.mod`), so `go build ./...`
  and `go vet ./...` include it automatically.
- In `gpubsub/pubsub_adapter_test.go`, `pstest.NewServer()` is served over `bufconn` because
  sandboxed environments may block loopback TCP dials.
