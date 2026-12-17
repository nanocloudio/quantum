# MQTT Adapter

The MQTT adapter (`protocol`'s mqtt component + the MQTT path through
`session_processor`, `topic_engine`, `messaging`) implements MQTT
3.1, 3.1.1, and 5.0 over TCP (TLS-terminated where the graph wires
the `tls` module) and QUIC. This document is the MQTT reference; the Kafka and AMQP
peers live in [kafka_adapter.md](kafka_adapter.md) and
[amqp_adapter.md](amqp_adapter.md).

MQTT is Quantum's reference adapter. Where Kafka or AMQP behaviour
differs from MQTT, those documents call out the override explicitly;
everything else inherits from here.

## Connection establishment

CONNECT binds to `client_id` scoped per tenant. The session-binding
rule:

| Connect flag | Behaviour |
|---|---|
| `clean_start=true` | Increment `session_generation`, purge prior inflight state, begin fresh session record. |
| `clean_start=false` | Reuse the stored session record if `session_generation` matches; resume inflight QoS 1/2 packets and drain the offline queue. |
| Same `client_id`, different connection | Fenced takeover: increment `session_generation`, drop the prior connection, begin a fresh apply context for the new connection. |

The keep-alive deadline is the client-proposed value × 1.5. A client
silent for longer is disconnected (MQTT 5: reason 0x8D) and its Will
processed.

The CONNACK is sent when the CONNECT commits
([apply_path.md](apply_path.md#answers-to-connect-subscribe-and-unsubscribe)).
A client may send more without waiting for it: the codec keeps those
packets, up to 16 KiB, and decodes them once the CONNACK is written.

The broker ends a connection that breaks the protocol: a first packet that
is not CONNECT, a second CONNECT, a malformed packet, a PUBLISH to a name
with a wildcard, a packet over 8 KiB. An MQTT 5 client is sent DISCONNECT
with the reason first. A CONNECT is refused with a CONNACK where its version
has a code for the reason, and by closing where it has none.

A client that brings no client id is given one. MQTT 5 clients are told it
(Assigned Client Identifier), except under
[anchor continuity](anchor_continuity.md).

## Authentication and authorisation

Client authentication and per-tenant ACL enforcement are not
implemented: the control plane emits a synthetic single-tenant record
today (see [multi_tenancy.md](multi_tenancy.md)), and CONNECT is
accepted without credential validation. The target model — mTLS
identity feeding tenant-scoped ACLs — is described in
[security.md](security.md), which states what is wired and what is
design.

## QoS semantics

| Level | Wire | Durability |
|---|---|---|
| **QoS 0** | PUBLISH | Fire-and-forget after syntax validation. No ACK. |
| **QoS 1** | PUBLISH → PUBACK | PUBACK after WAL entries reach quorum durability via `flow`'s ack component. |
| **QoS 2** | PUBLISH → PUBREC → PUBREL → PUBCOMP | Four-phase handshake; each phase transition persists in WAL and requires quorum durability before progressing. |

QoS 2's four-phase state is owned by `session_processor` and lives in
two records the apply path writes on every node: the publisher's
in-flight slot, which the state machine reads to decide the next
response, and the dedupe entry (`DedupeState.phase`), which is keyed
by message identity and outlives that slot. Both are rebuilt by
replaying the committed PUBLISH and PUBREL entries, so a node that
restarts, or a follower that is promoted mid-transaction, resumes the
phase the log proves rather than one the failed leader held in
memory. Transitions only advance, so a repeated PUBREL — from a
client whose PUBCOMP was lost, or from replay — is answered again
without republishing the message.

Exactly-once is scoped to that contract: the broker accepts each
message once and completes each transaction once. It says nothing
about side effects a subscriber performs on delivery.

A publish whose topic another PRG owns needs no idempotence key of its
own: there is no forwarding hop to duplicate. Every node applies the
publish from the shared log and only the node holding the subscriber's
session delivers it (see [partitioning.md](partitioning.md)).

## Subscriptions

A SUBSCRIBE is answered when its entry has committed and `topic_engine` has
filed it. The SUBACK carries one reason code per filter: the granted QoS, or
why the filter was refused. A filter `topic_engine` has no room for is
refused with 0x97 (Quota exceeded) for MQTT 5 and 0x80 for earlier versions,
and counted in `subscriptions_refused`. The packet's other filters stand.

The MQTT 5 options are kept with the subscription, in the log and in
snapshots:

- **No Local**: the session's own publishes are not delivered to it. Setting
  it on a shared subscription is a protocol error, which ends the connection.
- **Retain As Published**: a live delivery keeps the RETAIN flag the
  publisher set. Without it, only retained messages sent at SUBSCRIBE carry
  RETAIN.
- **Retain Handling**: retained messages are sent at every SUBSCRIBE (0),
  only when the subscription is new (1), or never (2).

Subscribing to a filter again replaces its options and its identifier.

## Shared subscriptions

`$share/<group>/<topic-filter>` groups distribute each delivery to
one member by a stable seeded hash modulo group size, so the
distribution is deterministic for a fixed member set. The group is the
name and the filter together: one name over two filters is two groups,
each with its own copy of a message. Ordering is
preserved within a PRG; cross-PRG ordering is not guaranteed (see
[partitioning.md](partitioning.md) Routing guarantees).

## Offline delivery

Sessions with `clean_start=false` accumulate deliveries in
`messaging`'s offline component while disconnected. On reconnect:

1. `session_processor` validates the resumed session against the
   stored record.
2. Offline-queue entries are drained in sequence order via
   `messaging.result_out` → `session_processor.messaging_in`.
3. Drained messages re-enter the inflight slots and obey the same
   QoS contract as live publishes.

Per-message expiry follows the offline-queue TTL (72h). Expired
entries are swept and the retention floor republished so WAL
compaction can advance.

## Will

CONNECT may include a Will message:

- Will is published when the connection ends without a normal DISCONNECT:
  its socket closes, its keep-alive runs out, another connection takes the
  session, or an MQTT 5 client disconnects with reason 0x04.
- A CONNECT whose Will is too large to keep is refused (0x95).
- MQTT 5 `Will Delay Interval` defers publication; if the client
  reconnects within the delay, the Will is cancelled.
- The Will payload is persisted with the session record so it
  survives session migration via leader transfer.

## Retained messages

Retained payloads live in `messaging`'s retained component, stored
inline and rebuilt from the log and its snapshots. New subscriptions receive the
current retained payload for matching topics immediately after
SUBACK, with RETAIN set. Setting an empty payload with `retain=true`
clears the retained record.

A topic of up to 256 bytes and a payload of up to 1024 are retained. A
longer message is delivered to current subscribers, clears what the topic
held, and counts in `retained_refused`.

## MQTT 5 features

| Feature | Status |
|---|---|
| Topic aliases | Implemented; the broker caps aliases at 16 per connection (`min(client topic_alias_maximum, 16)`, 0 for pre-5 clients). |
| Subscription identifiers | Implemented; kept with the subscription and carried on its deliveries, live, retained, offline and resent. A message matching several of a session's filters is delivered once per filter, each copy with that filter's identifier. |
| No Local, Retain As Published, Retain Handling | Implemented; see [Subscriptions](#subscriptions). |
| User properties | Decoded by `protocol`'s mqtt component and carried through the publish proposal (V2 body) to subscribers, order intact. |
| Receive Maximum | Implemented; caps concurrent unacked QoS 1+ deliveries per subscriber. |
| Session expiry interval | Implemented; drives the session-expiry sweep. |
| Will delay interval | Implemented; deferred fire, cancelled by reconnect within the delay. |

## Dirty epoch mapping

Status: design target, not wired — routing epochs today come from
the synthetic control plane and no rejection path fires. The target
mapping, per **ROUTING-EPOCH** in
[messaging_model.md](messaging_model.md):

- During CONNECT: reject with `0x9C` (Use another server) when the
  node should not handle this session.
- During PUBLISH: close the connection to force reconnect under the
  new epoch.

## QUIC

MQTT-over-QUIC is bridged by the `mqtt_quic_adapter` module, which
sits between fluxor's `quic` foundation module and `protocol`'s mqtt
component without changing either side; the QUIC graph wires it on
its own UDP listener. `protocol`'s router classifies the bridged
stream the same way as a TCP connection. Connection migration is a
QUIC-transport concern; the session record is unaffected.
