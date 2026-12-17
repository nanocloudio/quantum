# Apply Pipeline

Quantum drives every durable mutation through the Raft apply side, so
that follower replicas and post-restart replay converge on the same
state as the leader. This document defines the propose/apply seam: the
canonical proposal format, the apply-side dispatch, reset handling, the
snapshot payload, and the substrate primitives the seam rests on. The
invariants it protects are stated in
[messaging_model.md](messaging_model.md); the surrounding cascade
(propose → WAL → durable → ACK) is in
[../architecture.md](../architecture.md#durability-model).

## The seam

Propose-side handling is admission control, encoding, and proposing —
nothing durable. All durable state (session records, dedupe shards,
retained store, offline queues, topic subscriptions, forward counters)
mutates only when a committed entry arrives on
`session_processor.committed_in`. This is what makes the state machine
replicable: a follower that never sees a client proposal still
reconstructs identical state from the committed-entry stream, and a
restarted node rebuilds from the WAL.

`session_processor` is the sole apply-side translator. Downstream
consumers (`messaging`'s dedup / retained / offline components,
`topic_engine`) do not subscribe to committed entries; they consume the
apply-side emissions `session_processor` re-broadcasts on their
existing input ports. Centralising the
committed-entry framing in one module keeps the framing knowledge in one
place, preserves every other module's port budget, and narrows the
apply-pipeline contract to a single consumer.

## Canonical proposal format

Every proposal that mutates Quantum state is encoded as:

<p align="center">
  <img src="../diagrams/proposal-format.svg"
       alt="version u8 at byte 0, op u8 at 1, tenant u32 at 2, session_slot u32 at 6, then the op-specific body at 10. Little-endian."
       width="920">
</p>

The leading `version` byte is fixed from day one: once entries are
logged in a given format, replay must understand them for the life of
the WAL, and the version byte is what makes format evolution safe.
Two versions exist: V1, and V2, which changes the `QOP_PUBLISH` body (an
MQTT 5 user-property block between `topic` and `payload`) and those of
`QOP_SUBSCRIBE` and `QOP_UNSUBSCRIBE` (every filter of the packet).
The version is per-proposal, so callers keep emitting V1 for ops
whose shape has not changed, and apply-side parsers honour every
shipped version forever. Only additive body changes are permitted
without a version bump.

Opcodes are defined in `modules/common/wire.rs` (values reserved in the
`0x01`–`0x0F` range, distinct from `msg_type` constants); the docstrings
there are authoritative for body shape.

| Opcode | Name | Body |
|---|---|---|
| 0x01 | `QOP_CONNECT` | `[clean_start:u8][keep_alive_s:u16 BE][stream_hash:u64 LE][cid_len:u16 BE][cid][protocol:u8][will_flag:u8]` then, when `will_flag == 1`, the Will section `[will_qos:u8][will_retain:u8][will_delay_s:u32 LE][will_topic_len:u16 BE][will_topic][will_payload_len:u16 BE][will_payload]`; the trailer is `[session_expiry_s:u32 LE][receive_maximum:u16 LE][correlation:u64 LE][origin:u8]`, `origin` being the replica the client is connected to |
| 0x02 | `QOP_DISCONNECT` | `[reason:u8][stream_hash:u64 LE][connect_index:u64 LE][has_expiry:u8][session_expiry_s:u32 LE]` |
| 0x03 | `QOP_PUBLISH` | V1: `[pub_qos:u8][packet_id:u16 BE][stream_hash:u64 LE][session_generation:u32 LE][retain:u8][topic_len:u16 BE][topic][payload]`. V2 inserts `[user_props_count:u8][{key_len:u16 BE, key, val_len:u16 BE, val}…]` between `topic` and `payload` |
| 0x04 | `QOP_SUBSCRIBE` | V2: `[stream_hash:u64 LE][correlation:u64 LE]` then per filter `[options:u8][sub_id:u32 LE][len:u16 BE][filter]`. `options` is the MQTT 5 Subscription Options byte; `sub_id` is there only when its bit 6 is set; a value of 0x80 or more is the reason that filter was refused for. V1, one filter: `[req_qos:u8][stream_hash:u64 LE][topic_len:u16 BE][topic]` |
| 0x05 | `QOP_UNSUBSCRIBE` | V2: as `QOP_SUBSCRIBE`. V1, one filter: `[stream_hash:u64 LE][topic_len:u16 BE][topic]` |
| 0x06 | `QOP_PUBREL` | `[packet_id:u16 BE][stream_hash:u64 LE][session_generation:u32 LE]`. The generation is a trailing field, so an entry logged without one replays against the session's current generation |
| 0x07 | `QOP_RETAINED_CLEAR` | `[topic_len:u16 BE][topic]` |
| 0x08 | `QOP_KAFKA_PRODUCE` | `[origin:u8][origin_worker:u8][partition:u16 LE][topic_len:u16 LE][topic][records — the verbatim Kafka record batch]`; tagged when `acks != 0`, untagged for `acks == 0`. `origin` is the replica id and `origin_worker` the session worker that accepted the produce, so only that worker of that node stamps the offset back onto a waiting client — every worker applies the entry |
| 0x09 | `QOP_AMQP_PUBLISH` | `[rk_len:u16 LE][routing_key][payload]`; tagged when the channel is in confirm mode |
| 0x0A | `QOP_KAFKA_OFFSET` | `[group_len:u16 LE][group][topic_len:u16 LE][topic][partition:u16 LE][offset:i64 LE]` |
| 0x0B | `QOP_KAFKA_GROUP_GEN` | `[group_len:u16 LE][group][generation:i32 LE]`; applied as a maximum |
| 0x0C | `QOP_KAFKA_GROUP_MEMBER` | `[group_len:u16 LE][group][member_len:u8][member_id][assign_len:u16 LE][assignment]` |
| 0x0D | `QOP_DELIVER` | `[stream_hash:u64 LE][generation:u32 LE][packet_id:u16 BE][qos:u8][body_len:u16 LE][PUBLISH body]` |
| 0x0E | `QOP_DELIVER_ACK` | `[stream_hash:u64 LE][generation:u32 LE][packet_id:u16 BE][stage:u8]` |
| 0x0F | `QOP_NODE_PRESENT` | `[origin:u8]`; changes no durable state ([A node that does not come back](#a-node-that-does-not-come-back)) |

`QOP_CONNECT`'s Will section and expiry trailer are additive: a
parser written against the shorter shape stops at the last field it
understands and treats the missing fields as defaults, so no version
bump was needed. MQTT 3.1.1 connections are normalised propose-side
(`session_expiry_s = u32::MAX` for `clean_session=0`, `0` for
`clean_session=1`; `receive_maximum == 0` means no cap).

`stream_hash` is carried in every session-targeted body so that
followers and replay can locate the durable session record without the
`session_slot` field — that field is the leader's local slot index and
is not portable across nodes.

Tagged proposals (the
[substrate table](#substrate-primitives) lists them) arrive wrapped in `[correlation_id:u64 LE][body]`.
The substrate strips the `correlation_id` before storing the entry, so
the committed body is byte-identical to the untagged form. On the leader,
the `correlation_id` is recovered from the matching publisher inflight;
followers carry no inflight, so `correlation_id` stays 0 and QoS 1+
emits `MSG_TOPIC_PUBLISH` directly.

## Apply-side dispatch

`session_processor.committed_in` peels the discriminator and (for tagged
ops) the `correlation_id`, then dispatches on the canonical op:

| Op | Apply action |
|---|---|
| `QOP_CONNECT` | Allocate, resume or replace the session of this `(tenant, stream_hash)`; set `session_generation`, `keep_alive_ms`, `protocol`; end the connection it had, if any. The worker that proposed it sends the CONNACK. |
| `QOP_DISCONNECT` | If the session's connection is still the one the entry names, deactivate the slot and publish or drop the Will. A session that ends with its connection goes, and `MSG_SESSION_DROP` has `topic_engine` purge its subscriptions; any other is kept for its expiry. |
| `QOP_PUBLISH` | Emit `MSG_DEDUP_CHECK`, `MSG_RETAINED_WRITE` (if `retain`) on `out_messaging` and `MSG_TOPIC_PUBLISH` on `out_topic`. On the leader the publisher's PUBACK follows from `flow`'s ack component; on a follower the stash slot is allocated and released without a client-facing emit. For QoS 2, every node also opens the publisher's in-flight slot in the PUBLISH phase and records that phase on the dedupe entry, so the transaction is known to be live wherever it is replayed. |
| `QOP_SUBSCRIBE` | Emit one `MSG_TOPIC_SUBSCRIBE` with every filter of the entry, keyed to the apply-side slot. `topic_engine` answers `MSG_TOPIC_SUBSCRIBED` with what became of each; the worker that proposed the entry then sends the SUBACK and the retained messages. |
| `QOP_UNSUBSCRIBE` | Emit `MSG_TOPIC_UNSUBSCRIBE` for each filter. The worker that proposed it sends the UNSUBACK, with one reason per filter. |
| `QOP_PUBREL` | Drive the QoS 2 phase transition on both the in-flight slot and the dedupe entry, opening the slot if the flow has none; on the leader the durability proof then fires PUBCOMP and releases it, on a follower the transition applies with no client-facing emit. Advancing is monotone, so a replayed or repeated PUBREL is a no-op on state and still answerable. |
| `QOP_RETAINED_CLEAR` | Emit an explicit clear op on `out_messaging` keyed to `topic_hash`. |
| `QOP_KAFKA_PRODUCE` | Enforce the producer's `(producer_id, epoch, sequence)`, then append the record batch to the topic-partition's log and stamp the logical offset the append lands at as the batch's base offset. |
| `QOP_AMQP_PUBLISH` | Append the body to the routing key's message log (shared store with Kafka; entries are flagged raw so Kafka Fetch skips them and Basic.Get returns them verbatim). |
| `QOP_KAFKA_OFFSET` | Record the consumer-group offset commit. |
| `QOP_KAFKA_GROUP_GEN` / `QOP_KAFKA_GROUP_MEMBER` | Raise the group's generation; file the member and its assignment. |
| `QOP_DELIVER` / `QOP_DELIVER_ACK` | Update what the session is owed ([session_continuity.md](session_continuity.md#exact-replay)). |
| `QOP_NODE_PRESENT` | Note that the node is there. |

Apply-side handlers stay bounded per tick (a fixed inner-loop cap); the
substrate paces committed-entry emission, so replaying a large WAL is the
substrate's concern, not the handler's.

### Answers to CONNECT, SUBSCRIBE and UNSUBSCRIBE

CONNACK, SUBACK and UNSUBACK are sent when the entry applies, not when it
is proposed. A client told that its session or subscription exists
therefore never loses it to a change of leader, and `session_present` is
what the committed state says. The cost is one commit for each.

The entry carries the correlation it was proposed under. Only the worker
that proposed it holds that correlation, so every replica applies the same
entry and one of them answers. A proposal that is refused, or has not
committed after 10 s, fails its client: a CONNECT is refused, and a
SUBSCRIBE or UNSUBSCRIBE ends the connection so that the client asks again.

What a client sends behind its CONNECT waits in the MQTT codec until the
CONNACK is written ([mqtt_adapter.md](mqtt_adapter.md)).

### The end of a connection

A client's DISCONNECT, its socket closing and its keep-alive running out
each propose a `QOP_DISCONNECT`, which names the CONNECT it ends by log
index. One that commits after the client has connected again ends nothing.
It is owed until it commits and proposed again every 10 s if it does not.
Except after a normal DISCONNECT (reason 0x00), applying it publishes the
Will, at once or after its delay.

A node that restarts has lost its connections, and the log still says they
are open. `session_processor.self_id` is how it knows which were its own:
5 s after it applies a CONNECT from this node whose connection it does not
hold, it ends it. Set `self_id` in every graph, to the node's replica id as
in `consensus`. A graph that leaves it out keeps those sessions connected
until their clients return.

### A node that does not come back

Only the node a client is connected through proposes the end of that
connection, so a node that is lost for good would leave its sessions
connected for ever: no Will, no expiry. The other nodes end them.

While a partition has clients connected through another node, each node
proposes `QOP_NODE_PRESENT` to it every tenth of
`session_processor.absent_after_ms` (default 300000; 0 turns this off). A
node that has applied ten of its own since it last applied anything from
another takes that one as gone, and proposes the `QOP_DISCONNECT` of each
session connected through it. The Will and the expiry follow as for any lost
connection. Nothing is proposed while every client is on one node.

Absence is counted in applied entries, not in time, so a partition that
stalls finds nobody gone when it recovers. A node that was cut off and
returns applies those DISCONNECTs, and closes the connections it still holds
for them (MQTT 5: reason 0x88); the clients connect again. This needs
`self_id`.

## The committed stream

Each raft partition's entries are applied in order, with none left out.
`session_processor` keeps a cursor per partition and judges every entry
against it before it applies it: the next index is applied, one at or below
the cursor is a duplicate and dropped, and one past the next is a gap. A
partition's first entry is index 1, or the one after an installed snapshot.

Nothing is applied past a gap. Only a snapshot can fill one, so that
partition's stream waits for it, and the log says where it stopped:
`[sess] apply gap p= next= got=`. State already applied stays, and clients
of other partitions are served as before.

## Snapshots

A snapshot is the state a partition's entries left behind, so the log
before it can be deleted, and a replica that missed the deleted part can be
brought level. Quantum writes and reads its contents; `durability` stores
and transfers the bytes without reading them.

| Edge | Carries |
|---|---|
| `durability.app_snapshot_ctl` → `session_processor.snapshot_ctl` | Requests to capture a partition's state, and the images that replace it |
| `session_processor.snapshot_export` → `durability.app_snapshot_body` | The captured image, in chunks |
| `session_processor.retention_floor` → `durability.app_install_ack` | That an image is in |
| `durability.installed_local` → `consensus.snapshot_installed` | That a snapshot is stored. This edge is what starts log trimming |

A graph wires all four or none. With the last and not the others, the log
would be the only copy of the state; consensus then refuses to trim it and
logs `[raft] log kept: snapshot has no app state`. The two-worker graphs
(`co_located_workers`) wire none: neither worker holds the whole state, so
their log is kept whole and grows.

**What is in an image.** Every piece of state names the partition whose
entry produced it, and an image holds one partition's:

| State | Held by |
|---|---|
| Sessions, including the will and the time left to expiry | `session_processor` |
| Deliveries logged and not yet acknowledged | `session_processor` |
| Kafka and AMQP logs: positions, offset anchors and the entries in memory | `session_processor` |
| Consumer offsets, groups and their members, idempotent producers | `session_processor` |
| The latest of each control-plane record | `session_processor`, for `control_plane` |
| Subscriptions | `topic_engine` |
| Retained messages, dedupe entries, queued deliveries | `messaging` |

Not in it: connections, anything proposed and not yet committed, and an
AMQP queue's read position, which a restart has always reset.

**Capture.** `durability` asks when it closes a log segment. Apply stops
while the records are written into a 1 MiB buffer, so the image is the
state at one index, and goes on while the buffer drains. `topic_engine` and
`messaging` send their parts when a mark reaches them behind everything
already sent on the same channel (`MSG_SNAP_MARK`, `MSG_SNAP_RECORD`,
`MSG_SNAP_END`). A capture that moves nothing for 5 s is given up and the
log kept.

**Install.** At boot, and on a follower too far behind for the log. What
came from the partition is marked stale, each record replaces or renews
what it names, and what is still stale at the end is dropped. A client
connected through it stays connected.

**Kafka records outlive snapshots.** The raft log is also the Kafka log, and
memory holds only its newest 16 KiB per partition. `retention_floor`
therefore tells `durability` the oldest entry a consumer can still read, and
no segment from there on is deleted. With `kafka_retention_ms` at 0, its
default, every Kafka record is kept: set it, or size the disk for the log.
A replica brought level by a snapshot holds only what was in memory; a
consumer reading further back is told the offset is out of range there.

`[sess] snapshot out` and `[sess] snapshot in` mark each one. `[sess]
snapshot: no room for a record` means the image held more than this node's
tables do.

## Substrate primitives

Every durable Quantum op lands on the substrate via exactly one
primitive below. The substrate contract is clustor's; operational
signals (PID credits, lag, prefetch) are not durable and are not in
this surface.

| Substrate primitive | Quantum op(s) | Consumer |
|---|---|---|
| `proposals` (untagged): at most once, and nobody is told of a loss. A partition that has taken nothing for two election timeouts has its untagged proposals dropped and counted by Clustor (`raft_proposals_dropped_stalled`) | QoS 0 `QOP_PUBLISH`, `acks=0` `QOP_KAFKA_PRODUCE`, non-confirm `QOP_AMQP_PUBLISH` | `session_processor` |
| `proposals_tagged`: a refusal is answered | Every other op | `session_processor` |
| `proposal_assigned` (echo) | Binds `correlation_id → (session_slot, packet_id, op)`; emits `MSG_ACK_REGISTER`. A `MSG_PROPOSAL_REFUSED` `[correlation_id][status][leader]` instead frees the correlation at once and fails the operation (MQTT: DISCONNECT with the mapped reason, the client resends; Kafka: the partition's error; AMQP: Basic.Nack; OffsetCommit: every partition `REQUEST_TIMED_OUT`), counted as `proposals_refused_raft` | `session_processor` → `flow`'s ack component (assignments only) |
| `committed_entries` | Sole apply-side translation of session / dedup / retained / offline / topic state | `session_processor.committed_in` — the stream's ONLY consumer |
| `session_processor.cp_out` | Every committed entry that is not a Quantum op: Clustor's own (epoch, migration, tenant, shard map, admin, config), which all begin `0xFF`, and the anchor swap record; re-emitted verbatim as `MSG_COMMITTED_ENTRY` | `control_plane.committed_entries` |
| `durable_horizon` (commit horizon) | With the applied term runs `session_processor` reports (`MSG_ACK_APPLIED`), resolves each registration's `(wal_index, term)`: drives `MSG_ACK_EMIT` → PUBACK / PUBREC / PUBCOMP, or a failure status when another term's entry committed at the index | `flow`'s ack component |
| Snapshot capture / install | The state of one partition ([Snapshots](#snapshots)) | `session_processor`, with `topic_engine` and `messaging` |

**One consumer per committed stream.** `control_plane` does not read
`consensus.committed_entries` alongside `session_processor`. A kernel
fan-out on that edge can drop an entry under load, and a missing entry
stops the partition's apply. So the module that owns the apply cursor
forwards the records the control plane needs on `cp_out`, and the entries
that reach it are exactly the ones that reached apply.

The apply cursor is keyed on `(partition_id, index)`, never on the
index alone. One engine hosts K raft groups whose logs each number from
1 and all feed this one stream, so a single cursor sees partition 1's
index 1 arrive after partition 0's and discards it as a duplicate — or
reads a partition running ahead as a gap and stops.

### Multi-PRG proof keying

A single Quantum process hosts multiple PRGs (see
[partitioning.md](partitioning.md)), and `wal_index` is per-PRG — two
proposals on different PRGs can share a `wal_index`. `flow`'s ack component
therefore matches durability proofs by the `(partition_id, wal_index)`
tuple — and with the entry's term, which `MSG_PROPOSAL_ASSIGNED` also
carries, since one index can name different entries across a leader
change. Both `MSG_PROPOSAL_ASSIGNED` and `MSG_DURABILITY_PROOF` carry the
partition id for this reason; it is the one place Quantum's contract is
strictly wider than the single-PRG primitive description.
