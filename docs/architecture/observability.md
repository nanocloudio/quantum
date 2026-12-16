# Observability

Quantum's observability surface: metrics on the kernel's telemetry
ring, the diagnostic HTTP endpoints, and audit. Metrics are numbers
that may be sampled and dropped; audit is structured tamper-evident
logging that may not. They share no path and no retention.

## Metrics

Every module, Clustor's and Quantum's, writes its counters, gauges and
histograms to the kernel's telemetry ring, and only while something
reads it. Each module's `manifest.toml` declares them under
`[observability]`; an instrument's id is its place in that list, and
samples carry the numbers `(module, instrument)`, never a name.

A graph sends the ring off the node with a `platform.debug` block:

```yaml
platform:
  net: {}
  debug:
    to: net
    export_telemetry: udp
    export_dst_ip: 2130706433     # 127.0.0.1, as a number
    export_dst_port: 4317
```

`fluxor-collect` receives it, puts the names back from the graph's own
table (`fluxor id-table <graph>`) and serves Prometheus text;
`quantum-scrape` takes two readings of that as a baseline record.

A name missing at the collector means its table is of another build of
the graph, not that the node dropped anything. Missing samples mean the
ring overflowed, the network lost them, or the module has not yet
emitted.

## Diagnostic HTTP endpoints

`operations` owns what each request means; wave's `http` module
(`app` variant) owns the HTTP mechanics, on its own listener wired
to `operations`' `request`/`response` envelope ports. A graph that
needs no admin/debug surface omits the wave module entirely:

| Endpoint | Purpose |
|---|---|
| `GET /readyz` | 200 when the partitions this node hosts can serve, 503 otherwise. |
| `GET /why` | Why not, as a fixed record. |
| `GET /status` | A line of text per hosted partition. |
| `POST /admin/<op>` | Role-gated admin commands; 202 means the command reached the admin component. |

All three answer from `consensus.partition_state`, wired to
`operations.partition_state`. Without that edge a node is never ready.

## Audit

`governance`'s audit component is structurally distinct from metrics
— different consumers, different retention, different correctness
requirements.

- Events are structured, sequence-numbered, and chained with
  HMAC-SHA256 over `[seq][timestamp][event]`, so truncation and
  tampering are detectable given the key. The key is currently
  derived at boot; durable key material is part of the security
  design ([security.md](security.md)).
- Event sources: `operations` admin verdicts, `session_processor`
  lifecycle events, and `governance`'s tenants and dr components
  (over in-module seam rings rather than graph edges).
- Audit events do not go through the telemetry ring, which may drop a
  sample; audit must be preserved verbatim.

## Rate bounds

Observability surfaces are a classic source of self-inflicted
overload, so each is bounded: the telemetry ring has a fixed size and
is written on an interval, and the audit component's event table is
fixed. The bounds trade fidelity for safety under pathological
conditions.
