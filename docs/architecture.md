# Quantum Architecture

Quantum is a multi-protocol message broker composed as a graph of
cooperative `.fmod` modules on the fluxor runtime, atop the clustor
Raft replication substrate. A single process serves MQTT
3.1/3.1.1/5.0, Kafka, and AMQP 0-9-1 with durability-gated
acknowledgements, deterministic backpressure, and a uniform on-disk
format across all three protocols.

A deployed broker graph is **13 modules across six execution
domains**: the 7-module clustor substrate plus 6 quantum modules —
protocol codecs and routing, a unified session state machine, topic
and messaging infrastructure, flow control, governance. Graphs that want the HTTP diagnostic/admin surface add
wave's `http` module (`app` variant) on its own listener; bare-metal
deployments add the fluxor `tls` foundation module.

This document is the structural reference: the layering, the
execution model, every module and what it owns, the message graph,
and the durability cascade. Each concern (messaging entities,
partitioning, per-protocol adapters, security, and so on) has its own
document under [architecture/](architecture/); this document links to
them rather than restating their contracts. The canonical deployment
config is embedded in [the run guide](guides/running.md).

## System model

Three layers compose into one process:

| Layer | Provided by | Responsibility |
|-------|-------------|----------------|
| Foundation | fluxor | TCP/UDP transport (`linux_net` / `ip`), TLS 1.3 (`tls`), QUIC (`quic`), the module SDK/ABI, and the cooperative scheduler |
| Substrate | clustor | Raft consensus and replication, the WAL, durability proofs and snapshotting, admission control, the control-plane bridge, the admin surface — 7 modules |
| Application | quantum | Protocol codecs, session state, topic routing, messaging infrastructure, flow control, governance — 6 modules |

Every module exposes a `step()` function the scheduler calls on a
fixed tick (or in poll-mode). Modules never share memory or call each
other directly; they communicate only over declared **channel edges**
between named output and input ports. State lives in bounded,
statically-sized arenas declared in each module's `manifest.toml` —
no heap, no allocator, no async runtime. This is what makes step time
bounded and scheduling deterministic.

**Pipelining within a tick.** A module that consumed a record returns
`StepOutcome::Burst`, which re-runs the domain's exec rotation inside
the same tick up to the kernel's pass cap. Without it each edge
against the execution order — every reply path, and every tee/merge
the kernel inserts, since fan modules are ordered after all real ones
— costs a full tick, so a publish round-trip would pay one tick per
hop. Modules burst only when a record was actually consumed, so an
idle graph still costs exactly one pass per tick.

## Execution domains

Modules are grouped into **six execution domains**. Each domain runs
on one or more cores at a fixed tick rate (or poll-mode for the
hottest paths). Domain placement co-locates modules that exchange
messages on the hot path, so cross-core wakeups are reserved for
genuine domain boundaries.

| Domain | Tier / tick | Modules | Concern |
|--------|-------------|---------|---------|
| `network` | poll-mode | `linux_net` / `ip`, `tls`, `peer_router` | Transport I/O, TLS termination, peer and client demux |
| `consensus` | poll-mode | `consensus`, `durability` | Raft FSM, replication, commit and apply ordering, persistence; `durability` fsyncs inline |
| `apply` | 250µs | `gateway`, `admission`, `session_processor`, `flow` | Request admission, response framing, the session state machine |
| `ingest` | 500µs | `protocol` (router, mqtt, kafka, amqp), `topic_engine` | Protocol parsing/framing and subscription matching |
| `messaging` | 250µs | `messaging` | Store-and-forward state |
| `ops` | 1ms | `control_plane`, `operations`, `governance` | Control plane, governance, admin, observability |

**Core mapping.** On a 4-core Pi 5 the six domains fold onto four
cores: `ingest` co-locates with `apply` on core 3, and `messaging`
co-locates with `ops` on core 0. On systems with six or more cores
each domain takes its own core. Co-location changes only whether an
edge is intra-core or cross-core; it does not change wiring.

<p align="center">
  <img src="diagrams/core-layout.svg"
       alt="Core 0 runs ops on a 1 ms tick and messaging on 250 microseconds. Core 1 runs consensus and durability, poll-mode. Core 2 runs ip, tls and peer_router, poll-mode. Core 3 runs apply on 250 microseconds and ingest on 500."
       width="920">
</p>

## Module reference

### Foundation modules

Foundation modules come from fluxor. The transport endpoint is
supplied by the runtime rather than declared in the graph's
`modules:` list — `linux_net` under `fluxor-linux`, `ip` on bare
metal — so it does not count against the module totals above; graphs
simply wire to it.

| Module | Domain | Description |
|--------|--------|-------------|
| `linux_net` / `ip` | network | TCP + UDP transport with connection tracking, carrying all client and peer traffic. `linux_net` is served on Linux by the `fluxor-provider-net` host provider; `ip` is the bare-metal equivalent, wired directly to the NIC stack. |
| `tls` | network | TLS 1.3 termination. Instantiated in the bare-metal graph. |
| `quic` | network | QUIC server with ALPN. Instantiated only in the MQTT-over-QUIC graph, where `mqtt_quic_adapter` bridges its stream surface to `protocol`. |

### Clustor substrate (7 modules)

Quantum inherits the clustor module set; clustor's own documentation
is authoritative for their internals. The one-line roles, as quantum
consumes them:

| Module | Domain | Role in the quantum graph |
|--------|--------|---------------------------|
| `peer_router` | network | Wire demux between the peer path (→ `consensus`) and the client path (→ `protocol` and `gateway`); owns the TCP listener. |
| `consensus` | consensus | Raft FSM: proposal batching, replication, quorum commit, ordered and deduplicated apply delivery. Quantum's `session_processor` is the apply consumer. See [the propose/apply seam](architecture/apply_path.md). |
| `durability` | consensus | Segment WAL with per-entry or grouped fsync (`fsync_mode`, `group_window_ms`, `group_max_pending`), durability-proof emission on `quorum_durable`, snapshots. |
| `gateway` | apply | Generic request envelope and credit-gated admission: consumes tokens on `credit_supply`, emits over-envelope requests on `rejected`. |
| `admission` | apply | Control-plane proof cache FSM (Fresh/Cached/Stale/Expired) and the dual-token PID controller for proposal admission; emits `credits` and drives `consensus.cp_state`. See [architecture/flow_control.md](architecture/flow_control.md). |
| `control_plane` | ops | Control-plane bridge emitting proofs, tenant records, capability manifests, and routing epochs. See [architecture/control_plane.md](architecture/control_plane.md) for its current status. |
| `operations` | ops | The admin and diagnostic surface (`/readyz`, `/why`, `/status`, `/admin`) behind wave's `http` module; role-gated admin workflows. |

The single-node graph in the run guide also wires clustor's
standalone `partition_router` module, which fans untagged proposals
across partitions.

### Quantum application modules (7)

These modules implement the broker. They plug into the substrate via
`consensus` and extend the graph with protocol routing, codecs,
session management, messaging infrastructure, flow control, and
governance.

#### Protocol routing and codecs

| Module | Domain | Description |
|--------|--------|-------------|
| `protocol` | ingest | Composite of five components. Unlike the other composites these genuinely interact: **router** classifies each connection from its first byte, pins the verdict and has a connection that speaks none of the three closed, and the dispatch table hands the record straight to the owning codec rather than across a graph edge. **mqtt** — 3.1/3.1.1/5.0 parser and framer with MQTT 5 property support (subscription identifiers, topic aliases, user properties, reason strings). **kafka** — binary protocol codec with request/response correlation and API-version negotiation; it writes each connection's answers in request order, whichever component made them and when, with a bound on the requests in flight per connection ([architecture/kafka_adapter.md](architecture/kafka_adapter.md#response-order)). **amqp** — 0-9-1 frame parser: Connection/Channel/Queue/Basic/Confirm methods, content header/body reassembly. Responses arrive on one shared bus, are demuxed by the dispatch table on the session's protocol tag, and are encoded onto one shared `frames_out`. **anchor** is the Fluxor transport-anchor role: it mints a session id per connection, attaches it to a session worker, holds its envelopes across a worker swap and admits the worker's export by its delivery cursors ([architecture/session_continuity.md](architecture/session_continuity.md)). Variants `full` (default) / `mqtt` / `kafka` / `amqp` compile out the codecs a deployment does not serve. |

Adapter-level semantics are specified in
[architecture/mqtt_adapter.md](architecture/mqtt_adapter.md),
[architecture/kafka_adapter.md](architecture/kafka_adapter.md), and
[architecture/amqp_adapter.md](architecture/amqp_adapter.md).

#### Session processor

| Module | Domain | Description |
|--------|--------|-------------|
| `session_processor` | apply | The unified session state machine for all protocols — quantum's core application module and the Raft apply consumer that plugs into `consensus`. Decomposed into five components — **sessions** (the session arena and per-session QoS inflight), **store** (the protocol-neutral durable-publish and message-log primitive shared by Kafka and AMQP), **consumers** (consumer groups, offsets, AMQP push consumers), **correlate** (correlation tables and the commit-gating stash), and **worker** (the SessionCtrlV1 session-worker role behind the `protocol` anchor, [architecture/session_continuity.md](architecture/session_continuity.md)) — stepped in a fixed phase sequence; the component split and the rules each enforces are in [architecture/session_decomposition.md](architecture/session_decomposition.md). Variants `full` (default) / `mqtt` / `kafka` / `amqp` compile out the protocols a deployment does not serve. |

The session processor folds in three concerns that share state with
the session record: connection lifecycle (CONNECT/DISCONNECT/
keep-alive/Will/takeover), epoch fencing, and protocol credit
translation. It does **not** absorb ACK tracking, backpressure
propagation, or consumer prefetch — those have independent timers,
state shapes, and operational ownership and live in `flow`. Its step
function runs six phases:

1. **Inbound dispatch** — drain and classify codec inputs.
2. **Session lifecycle** — CONNECT binding, epoch fencing,
   clean/persistent sessions, keep-alive, Will scheduling, takeover.
3. **Publish processing** — dedup query, QoS 2 four-phase state,
   emission to `topic_engine`.
4. **Credit translation** — protocol-native flow hints derived from
   admission credit headroom.
5. **Apply loop** — apply committed entries deterministically.
6. **Proposal emission** — encode durable mutations as canonical
   proposals, emit to `consensus`.

Durable mutation happens only on the apply side (phase 5), so
followers and post-restart replay converge on the same state as the
leader. That seam is specified in
[architecture/apply_path.md](architecture/apply_path.md).

#### Flow control and acknowledgement

| Module | Domain | Description |
|--------|--------|-------------|
| `flow` | apply | Composite of three components, each closing a different flow-control loop around the session state machine. **ack** — per-message inflight keyed by `(partition_id, wal_index)`, with the entry's term, resolved against each partition's commit horizon (`consensus.durable_horizon`) and the applied term runs `session_processor` reports — an entry another term's entry superseded fails its operation for a retry instead — and mapping the verdicts to protocol ACKs (PUBACK, PUBREC/PUBCOMP, Kafka ProduceResponse, AMQP Basic.Ack); a timer scan detects timeouts and redelivers with backoff (base 1s, max 60s, 10 attempts). **backpressure** — maps substrate pressure to protocol-native responses (MQTT `0x97`, Kafka `THROTTLING_QUOTA_EXCEEDED`, AMQP flow control), tracking queue depths against thresholds (pause-ack at 10 000, drop-QoS-0 at 5 000). **prefetch** — per-session consumer prefetch (default 10-message window), adaptively scaled on apply-to-delivery lag. Each component emits telemetry under its own metric identity. See [architecture/flow_control.md](architecture/flow_control.md). |

#### Topic engine

| Module | Domain | Description |
|--------|--------|-------------|
| `topic_engine` | ingest | Subscription matching and publish-time fan-out. MQTT wildcards (`+`, `#`), shared-subscription distribution by stable hash modulo group size, and delivery filtered on session locality so exactly the node holding a subscriber's session writes to it. |

#### Messaging infrastructure

| Module | Domain | Description |
|--------|--------|-------------|
| `messaging` | messaging | Composite of three components sharing one request bus (`op_in`) and one reply bus (`result_out`), demuxed by frame type. **dedup** — session-scoped deduplication (16-shard map, 72h TTL, periodic GC); QoS 2 four-phase state for MQTT. **offline** — persistent FIFO for disconnected sessions, drain-on-reconnect in sequence order. **retained** — retained-message storage, topic-indexed and wildcard-matched for new-subscription delivery; payloads are stored inline. Each component emits telemetry under its own metric identity. |

#### Governance

| Module | Domain | Description |
|--------|--------|-------------|
| `governance` | ops | Composite of three components. **tenants** — tenant policy enforcement over the records `control_plane` emits: per-tenant token buckets, noisy-neighbour detection (sustained overage over 60s triggers disconnect events to `session_processor`), quota signals to `gateway.credit_supply`. **dr** — the disaster-recovery orchestration state machine (checkpoint scheduling, promotion gating); see [architecture/disaster_recovery.md](architecture/disaster_recovery.md) for its current status. **audit** — sequence-numbered, HMAC-SHA256-chained structured events. The tenants and dr components reach audit over an in-module seam ring rather than graph edges. See [architecture/multi_tenancy.md](architecture/multi_tenancy.md) and [architecture/observability.md](architecture/observability.md). |

### Present in the tree, not in any deployment graph

These modules build but no deployment config wires them. Listed here
so they are mistaken neither for dead code on one hand, nor for
shipped behaviour on the other.

| Module | Status |
|--------|--------|
| `mqtt_sink`, `kafka_sink`, `amqp_sink` | Outbound message sinks, each a provider of fluxor's exchange contract on `request_in`/`response_out`: a `PUBLISH` exchange's body is the record, its `target` the ordering key, and the sink answers 200 with an empty body only on durable acceptance by the remote broker (MQTT PUBACK, Kafka `acks=-1` ProduceResponse, AMQP publisher confirm). `mqtt_sink` speaks MQTT 5 (3.1.1 to a broker that refuses 5) and holds each record to the size the connected broker takes: the Maximum Packet Size its CONNACK advertises, or, failing that, the broker ending the connection for it, answered 413. Per-key order is preserved by serialised sends; losing the broker writes `LINK DOWN`, invalidating exactly the exchanges the requester re-issues after `LINK UP`. Composed by the graphs of the projects that publish — a chronicle pipeline, a lattice change feed — not by quantum's own deployment graphs. The shared provider logic is `modules/common/publish_exchange.rs`. |
| `quantum_mqtt_anchor` | The MQTT transport anchor for an MQTT-only front door: the MQTT codec plus the SessionCtrlV1 anchor role, which holds the client's connection open while the session worker behind it is drained or replaced. Delivery envelopes carry `(session_id, epoch, delivery_id)` to the worker, PINGREQ is answered under the route's liveness-only policy, reads pause before the hold fills, and an operator `QASW` record or `cmd_in` command starts a handoff. `protocol` mounts the same anchor. See [architecture/mqtt_anchor.md](architecture/mqtt_anchor.md). |
| `broker_front` | The broker's in-graph exchange fronts, composed by the `quantum_broker` stack ([packaging/stack/quantum_broker.yaml](../packaging/stack/quantum_broker.yaml)) that an application includes. The **publish front** (`publish_in`/`publish_out`) takes `mqtt_sink`'s exchange with `mqtt_sink`'s conventions: `PUBLISH`, `target` the ordering key, body the record on the configured topic, answered 200 with an empty body on durable acceptance by this broker, 400/413/503 refusals, `LINK DOWN`/`LINK UP`. The **subscription front** (`subscribe_in`/`subscribe_out`) serves a subscription as a held exchange: `GET` on a topic filter, a HEAD 200 `HOLD`\|`MORE`, then one BODY per message under the requester's credit, ended by `ABORT`; a `session` header makes it durable and resumable. It reaches `session_processor` through the codec envelope on the `front_in`/`front_out` pair, with no MQTT bytes and no socket. See [architecture/broker_front.md](architecture/broker_front.md). |
| `mqtt_client`, `kafka_client`, `amqp_client`, `nats_client` | Outbound connectors to *external* brokers — the mirror of the inbound broker surface, letting a quantum graph bridge to a foreign endpoint. Their protocol cores live at `modules/common/cores/`, reached the same way as `modules/common/wire.rs`; keeping them out of the fluxor SDK source avoids invalidating the ABI source pin. Kafka, AMQP, and NATS connectivity is owned here outright; MQTT is deliberately split, with fluxor keeping a thin reachability client and quantum keeping the broker. `kafka_client` in producer mode is a provider of the exchange contract on `request_in`/`response_out` — each `PUBLISH` exchange produced and answered once; the others publish one way (`mqtt_client.app_in` at QoS 0, `nats_client.publish_in` as core NATS `PUB`, neither of which the server answers) or only report status. Subscribed streams leave on `app_out` / `message_out`. `mqtt_client` takes an optional `topic_prefix` (a per-board `str`, typically `${provision:mqtt.topic_prefix}`): with it set, its subscribe topics and every `app_in` / `app_out` frame's topic (`[topic_len][topic][payload]`) are relative to the prefix, a relative publish topic holding `#`, `+` or a leading `/` is refused, and `publish_retain` sets RETAIN on its publishes. |
| `capability_registry` | Advertises this node's `(StorageSurface, FenceKind)` offering on `local_ad` and consumes peers' on `peer_ad`, so a deployment-time matcher can refuse a consumer whose fence requirement outranks what the node offers. Making it real needs a multi-node design decision: who consumes the advertisements, and when the match is enforced. |

## Message graph

The canonical deployment config is embedded in
[the run guide](guides/running.md); the wiring below is the *shape*
of that graph, and the embedded YAML is authoritative for exact ports
and channel parameters.

Simplified topology:

<p align="center">
  <img src="diagrams/request-path.svg"
       alt="A publish passes ip and tls, peer_router and protocol to session_processor, which proposes it to consensus. Consensus replicates it and durability fsyncs it. The committed entry returns to session_processor, which applies it with messaging and topic_engine and sends acknowledgements and deliveries back out."
       width="920">
</p>

The MQTT QoS 1 publish hot path crosses five domain boundaries on a
4-core Pi 5 (peer→ingest, apply→consensus, consensus→apply for
commit, consensus→apply for the durability proof, ingest→network for
the response). The crossings are small against fsync and network
round-trip time; placement is chosen so that the modules on the hot
path share a core.

## Architecture diagram

<p align="center">
  <img src="diagrams/module-graph.svg"
       alt="The module graph by core: ip, tls and peer_router on core 2; protocol, topic_engine, session_processor, gateway, flow and admission on core 3; consensus and durability on core 1; governance, control_plane, messaging, operations and http on core 0. session_processor and consensus are the two hubs."
       width="920">
</p>

An edge inside a frame stays on one core; an edge between frames crosses
cores. Labels in monospace are port names. The drawing leaves out the
audit, snapshot and cold-read edges. Metrics take no edge: every module
writes its own to the kernel's telemetry ring.

## Durability model

Every observable effect stems from a WAL entry or a snapshot
(**WAL-SOURCE**), and protocol ACKs emit only after quorum durability
(**ACK-DURABILITY**). These invariants and their siblings are defined
in [architecture/messaging_model.md](architecture/messaging_model.md);
the cascade that enforces them:

<p align="center">
  <img src="diagrams/durability-cascade.svg"
       alt="session_processor proposes to consensus, which appends to durability. Durability fsyncs the entry and reports the quorum durable. Consensus commits, then sends the committed entry to session_processor and the durable horizon to flow, which releases the acknowledgement to the client."
       width="920">
</p>

`durability` fsyncs inline, per entry or once per group window, and
its `quorum_durable` proof goes only to `consensus`. The path forks
there, at the commit: `consensus.durable_horizon` reaches `flow`'s ack
component for ACK emission, and `consensus.committed_entries` reaches
`session_processor` ordered and deduplicated. This is safe because ACK
emission is idempotent and an operation is complete only once its
entry is both durably acknowledged and applied. The apply half — how
committed entries drive every durable mutation so followers and replay
converge — is specified in
[architecture/apply_path.md](architecture/apply_path.md).

## QoS mapping across protocols

Each protocol's delivery guarantees map onto the same durability
cascade. Per-protocol semantics are specified in the adapter
documents; the cross-protocol view:

| Semantic | MQTT | Kafka | AMQP 0-9-1 |
|----------|------|-------|------------|
| Fire-and-forget | QoS 0 | `acks=0` | Non-confirm publish |
| At-least-once | QoS 1 (PUBACK after quorum) | `acks=1`/`acks=all` (both wait for quorum) | Basic.Ack after WAL durability (confirm mode) |
| Exactly-once | QoS 2 (four-phase, each quorum-durable) | Not offered — transactions are not implemented (see [architecture/kafka_adapter.md](architecture/kafka_adapter.md)) | Not offered — transactions are not implemented (see [architecture/amqp_adapter.md](architecture/amqp_adapter.md)) |

## Related documents

- [overview.md](overview.md) — documentation map and conventions
- [architecture/messaging_model.md](architecture/messaging_model.md) — entities, invariants, terminology
- [architecture/apply_path.md](architecture/apply_path.md) — the propose/apply seam and snapshot format
- [architecture/partitioning.md](architecture/partitioning.md) — PRG sharding, routing epochs, placement
- [architecture/session_decomposition.md](architecture/session_decomposition.md) — `session_processor`'s component split and its rules
- [architecture/mqtt_anchor.md](architecture/mqtt_anchor.md) — `quantum_mqtt_anchor`: what the anchor owns, delivery and production ids, liveness-only mode, backpressure and the operator swap trigger
- [architecture/session_continuity.md](architecture/session_continuity.md) — the Fluxor transport anchor and `session_processor` as the session worker: the identity rule, the seam and its cursors, the swap, and the gates
- [architecture/anchor_continuity.md](architecture/anchor_continuity.md) — the ingress host under an anchor replaced while the worker stays: production ids and the mirrored output horizon, the `QAC1` anchor record, the re-anchor exchange, and the `QSS1` record a session resumes from at a surviving site
- Adapter contracts: [mqtt](architecture/mqtt_adapter.md), [kafka](architecture/kafka_adapter.md), [amqp](architecture/amqp_adapter.md)
- [architecture/broker_front.md](architecture/broker_front.md) — the in-graph publish and subscription fronts, their conventions against the sinks', and the `quantum_broker` stack
- [architecture/limit_register.md](architecture/limit_register.md) — the ceilings of the broker's exchange surfaces
- Cross-cutting concerns: [control plane](architecture/control_plane.md), [multi-tenancy](architecture/multi_tenancy.md), [flow control](architecture/flow_control.md), [security](architecture/security.md), [observability](architecture/observability.md), [disaster recovery](architecture/disaster_recovery.md)
- Operating the broker: [guides/](guides/) — running, configuration, deployment, scaling
