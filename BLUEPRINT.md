# BLUEPRINT — kafka-visibly

This document is the specification. It is written to be implemented by an agent
or developer who was not present for the design discussion. Everything needed
is here or in the scaffold files it references. When this document and your own
judgement disagree about a **contract** (§3) or an **invariant** (§8), this
document wins; if you believe it is actually wrong, stop and write the problem
into `HANDOVER-QUESTIONS.md` at the repo root instead of improvising around it.

## §0 What this is

A Kafka learning lab. The program being run is deliberately trivial — an
elementary cellular automaton (Rule 110 by default) — so that the *machinery*
is the only interesting thing in the picture. One cell of the automaton is one
Kafka record. The full space-time history of the automaton **is** a Kafka
topic, and the browser canvas is just a consumer of it.

**The design law, which every feature must obey:** every lesson is a config
knob whose change has a *visible* effect on output *produced by the real
system*. Nothing on screen is ever animated from a script or a mock. If a
rebalance appears in the picture, it is because a real consumer group actually
rebalanced. This is what separates the project from every "Kafka explained
with cartoons" page: the picture cannot lie, because it is not authored.

Three effects carry most of the teaching value and must be protected in every
design decision:

1. **Partition striping.** Every cell is tinted by which Streams instance and
   task computed it, so the picture is also a map of partition assignment.
2. **Rebalance tears.** Killing an instance mid-run leaves a visible seam where
   the consumer group reassigned work.
3. **Changelog resurrection.** Wiping an instance's local state and restarting
   shows the state store rebuilding from the changelog topic — history
   re-deriving itself.

## §1 System overview

```
                 ┌──────────────────────────────────────────────┐
                 │                Redpanda broker               │
                 │                                              │
  seed.ts ──────▶│  cells (8 partitions)  ◀──────────────┐      │
                 │     │                                 │      │
                 │     │                            (feedback)  │
                 │     ▼                                 │      │
                 │  [streams-app: "life"]                │      │
                 │   flatMap → repartition →             │      │
                 │   NeighbourhoodProcessor → Governor ──┘      │
                 │     ▲                                        │
                 │  control (1 partition, compacted) ◀── knobs  │
                 │     │                                        │
                 └─────┼────────────────────────────────────────┘
                       │
                 [bridge: Node/TS]
                  consumes cells (group "renderer")
                  polls admin metadata every 2s
                  serves web/ and a WebSocket on :8080
                       │
                 [browser canvas + knob panel + gauges]
```

Components:

- **`streams-app/`** — Java 21, real Kafka Streams. The only place automaton
  logic lives. Runs as 1..N containers (`docker compose up --scale streams=3`).
- **`bridge/`** — Node ≥ 22.18, TypeScript run directly (no build step),
  `kafkajs` + `ws`. Renderer-agnostic: it forwards records and metadata, it
  does not interpret them. This neutrality is a requirement — a second
  visualization skin (see §9) will consume the same two feeds later.
- **`web/`** — one static HTML page, one canvas, no framework.
- **`scripts/`** — topic creation and other `rpk` one-liners.
- **`docs/`** — the chapters. Each chapter is one knob, written to the
  template in `docs/TEMPLATE.md`.

Why Java for the streams app: the lessons are about the actual Kafka Streams
machinery — state stores, changelogs, punctuators, `processing.guarantee`,
rebalance protocol. A JavaScript imitation would fake exactly the parts the
project exists to show. Do not port it to kafkajs.

## §2 Repository layout

```
kafka-visibly/
├── BLUEPRINT.md            this file — the spec
├── CLAUDE.md               working rules for implementing agents
├── README.md               user-facing intro and quickstart
├── docker-compose.yml      redpanda + console + streams + bridge
├── scripts/topics.sh       creates cells + control with correct configs
├── streams-app/            Java: the topology (skeleton, see §4)
├── bridge/                 TS: seed.ts, server.ts, verify.ts (skeletons)
├── web/index.html          canvas + knob panel (skeleton)
└── docs/                   chapter stubs, one per knob
```

## §3 Frozen contracts

These names and shapes are load-bearing across three languages and the docs.
Changing any of them requires human sign-off, not an agent's judgement call.

### §3.1 Topics

| Topic | Partitions | cleanup.policy | Key | Value |
|---|---|---|---|---|
| `cells` | 8 | delete (retention unlimited by default; chapter 06 changes it) | cell index as decimal string, `"0"`..`"1023"` | cell JSON, §3.2 |
| `control` | 1 | compact | knob name string | `{"v": <number>}` |

Internal topics created by Streams (do not create manually; names follow from
`application.id` = `life` and the names given in §4):
`life-neighbourhood-repartition`, `life-slots-changelog`,
`life-holding-changelog`.

Grid width `W = 1024` (env `GRID_WIDTH`, same value everywhere). Boundary is
cyclic: cell 0's left neighbour is cell 1023.

### §3.2 The cell record (value on `cells`)

```json
{"g": 123, "i": 456, "s": 1, "by": "life-a:StreamThread-2", "task": "1_5"}
```

- `g` — generation, starts at 0 (the seeded row).
- `i` — cell index, `0 ≤ i < W`. Always equals the record key as a number.
- `s` — state, `0` or `1`.
- `by` — instance id (`INSTANCE` env var) + `:` + stream thread name. This is
  what the canvas tints by. Genesis rows (g=0) use `"seed"`.
- `task` — Streams task id that computed it (e.g. `"1_5"`), `"seed"` for g=0.

The *partition* a record sits in is deliberately **not** in the payload — the
bridge reads it from consumer record metadata, which cannot drift from the
truth.

Serialization everywhere is plain UTF-8 JSON via string serdes (Java: Jackson
over `Serdes.String()`; TS: `JSON.parse`/`stringify`). No schema registry in
v1.

### §3.3 The WebSocket protocol (bridge ⇄ browser)

Server → client, batched at most every 50 ms:

```json
{"t":"cells","rows":[{"g":123,"i":456,"s":1,"by":"life-a:StreamThread-2","p":5}, ...]}
{"t":"meta","topics":{"cells":{"partitions":8,"endOffsets":["1024", ...]}},
 "groups":{"life":{"state":"Stable","members":[{"id":"...","partitions":[0,3]}]},
           "renderer":{"lag":"1234"}}}
```

(`p` is the partition, added by the bridge from record metadata.) `meta` is
sent every 2 s and immediately after a group state change is observed.

Client → server:

```json
{"t":"knob","k":"rule","v":30}
```

The bridge produces that as key `rule`, value `{"v":30}` to `control`. The
bridge performs no validation beyond "k is a known live knob" (§3.4) — the
streams app is the authority on ranges.

### §3.4 The knob registry

**Live knobs** (flow through the `control` topic; take effect without restart):

| Knob key | Default | Meaning | Visible effect |
|---|---|---|---|
| `rule` | 110 | ECA rule number 0–255 | texture changes at a clean horizontal boundary (110 gliders → 30 chaos → 90 Sierpinski) |
| `tickMs` | 250 | governor release interval | universe speeds up / slows down |
| `jitterMs` | 0 | random per-record release delay in governor | rows land ragged instead of as clean lines; feeds chapter 07 |

**Restart knobs** (env vars / broker configs; the panel displays them with the
command to apply, it does not pretend they are live):

| Knob | Where | Visible effect |
|---|---|---|
| `--scale streams=N` | compose | stripe count changes; killing one leaves a rebalance tear |
| `NUM_STREAM_THREADS` | streams env | striping within one instance |
| `PROCESSING_GUARANTEE` (`at_least_once` / `exactly_once_v2`) | streams env | crash lab: duplicate band vs clean continuation; rows/sec gauge shows the cost |
| `COMMIT_INTERVAL_MS`, `CACHE_MAX_BYTES` | streams env | bursty vs smooth output; how much replays after a crash |
| `retention.ms` / `cleanup.policy` on `cells` | rpk alter | the past erodes; compaction collapses history to the present row |
| partition count on `cells` | recreate topic | stripe geometry; chapter 09 breaks co-partitioning on purpose |

The panel must label every knob **live** or **restart** — which of Kafka's
settings can change in flight is itself a lesson.

### §3.5 Names

- Streams `application.id`: `life`. Bridge consumer group: `renderer`.
- Streams instances get `INSTANCE` env: `life-a`, `life-b`, ... (compose sets
  it; under `--scale`, derive from hostname).
- State store names: `slots` (neighbourhood assembly), `holding` (governor).

## §4 The streams topology (specification)

Build with the DSL for plumbing and the Processor API for the two stateful
nodes. All in `streams-app/src/main/java/dev/kafkavisibly/`.

### §4.1 Physics

`Rule.next(rule, left, centre, right)` is already implemented in `Rule.java`
and is the only physics in the project:
`nextState = (rule >> (left<<2 | centre<<1 | right)) & 1`.

### §4.2 Step 1 — contributions (stateless flatMap)

Source: `cells`. Each record `(key=i, {g, i, s})` emits **three** records,
because cell `i`'s state is needed by three cells of generation `g+1`:

- key `(i-1+W) % W`, value `{"g": g, "pos": "R", "s": s}` — *I am your right neighbour*
- key `i`,           value `{"g": g, "pos": "C", "s": s}`
- key `(i+1) % W`,   value `{"g": g, "pos": "L", "s": s}`

Then `.repartition(Repartitioned.as("neighbourhood"))` so contributions land
on the partition that owns the *target* cell. Use the default partitioner —
never a custom one (invariant P5).

### §4.3 Step 2 — `NeighbourhoodProcessor` (stateful, store `slots`)

KeyValueStore `slots`: key = cell index string; value = JSON
`{"<g>": {"L": 0|1|null, "C": ..., "R": ...}, ...}` plus `"done": <highest g
already emitted>`.

On each contribution for `(i, g, pos, s)`:

1. If `g <= done`, drop it (late duplicate — invariant P1).
2. Set slot `pos` for generation `g` — **overwrite, never count**. Under
   at-least-once delivery the same contribution can arrive twice; a set is
   idempotent where a counter would corrupt the universe (invariant P1).
3. If all of L, C, R for `g` are now non-null: compute
   `s' = Rule.next(currentRule, L, C, R)`, forward
   `(i, {g: g+1, i, s: s', by, task})` downstream, set `done = g`, delete the
   `g` entry from the map (invariant P4: state must not grow with history).

`currentRule` comes from `Knobs` (§4.5). `by`/`task` come from `INSTANCE` +
`context.taskId()`.

### §4.4 Step 3 — `Governor` (stateful, store `holding`, punctuator)

Without a governor the feedback loop runs as fast as the broker allows and the
canvas is a blur (invariant P2). The Governor:

- buffers incoming next-generation cells in store `holding`, key `"<g>|<i>"`;
- on a wall-clock punctuator every `tickMs`: find the lowest `g` with all `W`
  rows present, forward all of them to the sink (`.to("cells")`), delete them
  from the store. If `jitterMs > 0`, delay each row by a uniform random
  0..jitterMs before forwarding (schedule via smaller punctuation ticks, or
  forward in shuffled order with per-row sleep — keep it simple, it only needs
  to *look* ragged).

The feedback edge is simply writing to `cells`, which is also the source — the
loop closes through the broker, on purpose: every generation is durably in the
log, which is what makes replay/retention/resurrection demos possible.

### §4.5 Knobs consumption

A plain `KafkaConsumer` on `control` in its own thread, reading from the
beginning (it is compacted, so that yields current values), updating a `Knobs`
object holding `AtomicInteger rule, tickMs, jitterMs`. Processors read it at
use time. A mid-run rule change takes effect at whatever generation is being
computed — the visible horizontal texture boundary is the proof the plumbing
is live. This is deliberately *not* a GlobalKTable: one fewer Streams concept
in the critical path, and restart-safety comes free from compaction.

### §4.6 Config surface (all via env, defaults in code)

`BOOTSTRAP_SERVERS` (default `redpanda:9092`), `GRID_WIDTH` (1024),
`INSTANCE`, `NUM_STREAM_THREADS` (2), `PROCESSING_GUARANTEE`
(`at_least_once`), `COMMIT_INTERVAL_MS` (1000), `CACHE_MAX_BYTES` (0 —
caching off by default so the picture streams smoothly; chapter 03 turns it
up), `STATE_DIR` (`/tmp/kstreams` inside the container, ephemeral on purpose —
that ephemerality is the resurrection demo).

## §5 The bridge (specification)

`bridge/src/server.ts`, run with `node src/server.ts` (Node ≥ 22.18 strips
types natively; no build step, erasable-syntax TypeScript only — no `enum`,
no `namespace`, and relative imports carry `.ts` extensions).

1. HTTP server on `:8080` serving `web/` statically.
2. WebSocket endpoint on the same port.
3. `kafkajs` consumer, group `renderer`, topic `cells`, `fromBeginning:
   true`; annotate each record with its partition; batch to clients per §3.3.
4. `kafkajs` admin: every 2 s, fetch topic offsets for `cells` and describe
   groups `life` and `renderer`; compute renderer lag (end offsets minus
   committed); push a `meta` message.
5. Inbound `knob` messages → produce to `control` (§3.3).
6. `bridge/src/seed.ts` — writes generation 0: all cells `s: 0` except
   `i = W/2` with `s: 1`; `--random 0.5` seeds Bernoulli instead. `by`/`task`
   are `"seed"`.
7. `bridge/src/verify.ts` — the correctness gate for M1: consumes `cells`
   until it has generations 0..200, computes the same 200 generations from the
   seeded row with an *independent* in-file implementation of the rule, and
   compares **every cell**. Prints the first mismatching row verbatim on
   failure, `OK 200 generations, 1024 cells wide, 0 mismatches` on success.
   Verification means comparing actual rows, never counting them.

## §6 The web renderer (specification)

One `<canvas>`, `W` columns wide. Each generation is one pixel row; the
picture scrolls up when full. Cell with `s=1` is painted in a colour derived
from hashing `by` (stable per instance/thread); `s=0` is the background. This
single choice implements both the automaton view *and* partition striping —
the tint boundaries **are** the task assignment map, and after a kill+rebalance
the tints reassign mid-picture: the tear.

Also on the page: the knob panel (§3.4, live knobs as controls, restart knobs
as labelled read-only rows showing the command), a rows/sec gauge, renderer
lag, and a one-line consumer-group status strip (member count + state, from
`meta`), which flickers through `PreparingRebalance` when an instance dies —
narrating the tear as it happens.

No framework, no build step, no external network requests. Keep it one file.

## §7 Milestones

Do them in order. A milestone is done when its **Done when** is *observed and
quoted* — actual rows, actual pixels. Not when the code compiles, not when a
count looks right. If a Done-when cannot be met, that is a finding to report,
not to paper over.

### M0 — substrate

Fill in: nothing (all scaffolded). Verify `docker compose up -d redpanda
console`, run `scripts/topics.sh`, run `node bridge/src/seed.ts`.

**Done when:** `docker exec redpanda rpk topic consume cells -n 3` prints
three genesis rows and they match §3.2 (quote them), and the Redpanda console
at `localhost:8090` shows `cells` with 8 partitions.

### M1 — physics

Implement §4 in `streams-app` (`App.java` has the skeleton and TODO markers
referencing sections of this file). Add the compose `streams` service (the
Dockerfile is scaffolded). Implement `verify.ts`.

**Done when:** `verify.ts` prints `OK 200 generations ... 0 mismatches`, AND
you have manually read ~10 rows of generation 1 next to generation 0 and they
obey Rule 110. Both quoted.

### M2 — the picture

Implement `server.ts` (§5, feeds 1–3 only) and the canvas (§6, no gauges yet).

**Done when:** the browser shows the Rule 110 texture growing downward from a
single seeded cell — the classic irregular triangles. Screenshot it.

### M3 — Kafka leaks into the picture

Add the `meta` feed, `by`-tinting, and the group status strip. Run
`docker compose up -d --scale streams=3`, then `docker stop` one instance
mid-run.

**Done when:** a screenshot shows (a) vertical tint stripes while 3 instances
run and (b) the horizontal tear where the stripes reassign after the kill,
with the status strip having reported the rebalance.

### M4 — live knobs

Implement §4.5 and the knob panel. Change `rule` 110 → 30 → 90 mid-run.

**Done when:** a screenshot shows two clean horizontal texture boundaries
(gliders → chaos → Sierpinski) in one continuous picture.

### M5 — the lessons

Gauges (rows/sec, lag); then write chapters 01–08 against `docs/TEMPLATE.md`,
each with a real screenshot from this cluster. The already-buildable demos:
resurrection (`docker compose rm -sf` one streams instance and restart it —
state restores from `life-*-changelog`), crash lab (kill -9 under
`at_least_once` vs `exactly_once_v2`), retention erosion, compaction collapse.

**Done when:** each chapter's *What you should see* is backed by its own
screenshot, produced by following the chapter's own steps verbatim.

### M6 — stretch (any order, each optional)

Chapter 09 co-partitioning demolition (recreate `cells` with 12 partitions
but leave the repartition topic at 8 — watch the universe dissolve; then
explain why Streams normally protects you from this). Chapter 10 replication
(3-broker compose variant, kill a broker). Offset scrub bar (`seek` message,
bridge seeks the renderer group by generation). Topology side-pane rendered
from `Topology#describe()` + live `meta`.

## §8 Invariants (referenced from code TODOs as P-numbers)

- **P1 — correct under at-least-once.** Every stateful step must tolerate
  duplicate delivery: slot writes are idempotent sets, completion is guarded
  by the `done` watermark, the Governor overwrites by key. Never count.
- **P2 — the loop never runs ungoverned.** All writes back to `cells` pass
  through the Governor.
- **P3 — generations never mix.** Every value carries `g`; assembly is per-`g`;
  a contribution for `g ≤ done` is dropped, not applied.
- **P4 — state is O(in-flight), not O(history).** Emitting a generation
  deletes it from both stores. The *topic* is the history; the stores are not.
- **P5 — co-partitioning by default partitioner only.** No custom partitioners
  anywhere (chapter 09 breaks co-partitioning deliberately, at the topic
  level, and that only teaches if everything else used the defaults).
- **P6 — metadata comes from metadata.** Partition, offsets, group membership
  are read from consumer/admin APIs, never duplicated into payloads.
- **P7 — one serde.** UTF-8 JSON over string serdes, everywhere.
- **P8 — Streams local state is ephemeral on purpose.** Never mount a volume
  for `STATE_DIR`; losing it is the resurrection demo.
- **P9 — nothing on screen without a record behind it.** No mocked frames, no
  scripted animations, no interpolation that invents rows.

## §9 Flavour two (context, not current work)

A second skin — a postal-sorting-room metaphor rendered from the *same* two
WebSocket feeds (pigeonholes = real partitions, carriers = real group members,
a rebalance animates because one happened) — is planned but out of scope.
Its only requirement on you: the bridge stays renderer-agnostic (§1). Do not
move interpretation, layout, or automaton knowledge into the bridge.

## §10 Decisions already made — do not relitigate

Java + real Kafka Streams (not kafkajs imitation); Redpanda single node as the
default broker (one container, `rpk` built in; multi-broker only in ch. 10);
plain JSON, no schema registry in v1; no frontend framework; Rule 110 (not 2-D
Life — 1-D keeps the topology honest and the space-time diagram *is* the
history); grid width 1024; feedback through the broker (not in-process);
knobs via a compacted `control` topic read by a plain consumer (not a
GlobalKTable); the repo is standalone and stays free of references to any
other project.
