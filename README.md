# kafka-visibly

A Kafka learning lab where **every config knob has a visible effect**.

The program is deliberately trivial — a Rule 110 cellular automaton, one cell
per Kafka record, computed by a real Kafka Streams topology whose feedback
loop closes through the broker. The full space-time history of the automaton
*is* a Kafka topic; the browser canvas is just a consumer of it. Because the
picture is produced by the real system rather than animated from a script, the
infrastructure leaks into it: partition assignment shows up as colour stripes,
a killed instance leaves a rebalance tear, wiping local state replays history
out of the changelog before your eyes.

Each chapter in `docs/` is one knob: predict what the picture will do, turn
it, watch, then read why. Partitions and keys, consumer groups, batching and
caching, state stores and changelogs, exactly-once vs at-least-once, retention
vs compaction, event time and grace, offsets as time travel.

## Status

**Scaffold.** The spec is complete — see [`BLUEPRINT.md`](BLUEPRINT.md) — and
the skeletons compile-shaped but unimplemented. Milestones M0–M6 in the
blueprint are the build order. Implementing agents: read `CLAUDE.md` first.

## Quickstart (target state — M2 and beyond)

```bash
docker compose up -d redpanda console
./scripts/topics.sh
node bridge/src/seed.ts            # generation 0
docker compose up -d --build streams bridge
open http://localhost:8080         # the universe, live
open http://localhost:8090         # Redpanda console: the same universe as offsets
```

Requirements: Docker, Node ≥ 22.18 (runs TypeScript directly; no build step
anywhere in this repo — the Java app builds inside its own container).
