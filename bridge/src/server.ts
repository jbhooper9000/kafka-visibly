// The bridge (BLUEPRINT §5). Renderer-agnostic on purpose: it forwards
// records and cluster metadata, it does not interpret them (§9).
//
// Responsibilities, implemented at M2 (1-3) and M3 (4-5):
//   1. HTTP on :8080 serving ../web statically (node:http, no framework).
//   2. WebSocket endpoint on the same port ("ws" package).
//   3. kafkajs consumer, group "renderer", topic "cells", fromBeginning: true.
//      Annotate each record with its partition (from record metadata, never
//      from the payload - invariant P6) and batch to all clients at most
//      every 50ms as {"t":"cells","rows":[...]} (§3.3).
//   4. kafkajs admin, every 2s: end offsets for "cells", describeGroups for
//      "life" and "renderer", renderer lag = end offsets - committed. Push
//      as {"t":"meta",...} (§3.3), and immediately when group state changes.
//   5. Inbound {"t":"knob","k","v"}: if k is a live knob (rule|tickMs|jitterMs,
//      §3.4), produce key=k value={"v":v} to "control". Otherwise ignore.
//
// Config: BOOTSTRAP_SERVERS (default "localhost:19092" when run on the host,
// compose overrides it), GRID_WIDTH (1024).

throw new Error('Not implemented yet - see BLUEPRINT.md §5, milestones M2/M3');
