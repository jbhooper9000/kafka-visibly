# Working rules for this repo

`BLUEPRINT.md` is the specification and the build order. Read it before
touching anything. §3 (contracts) and §8 (invariants) are frozen: if you
believe one is wrong, stop and write the problem into `HANDOVER-QUESTIONS.md`
at the repo root — do not improvise around it. §10 lists decisions already
made; do not relitigate them.

## Discipline

- **One milestone at a time**, in order (BLUEPRINT §7). A milestone is done
  when its *Done when* has been observed and quoted — actual consumed rows,
  actual screenshots. Compiling is not done. A passing count is not done.
- **Read rows, not counts.** Any claim about data needs a quoted row behind
  it. `verify.ts` compares every cell against an independent implementation
  and prints the first mismatch verbatim; that is the standard everywhere.
- **Nothing on screen without a record behind it** (invariant P9). If a demo
  seems to need a mocked frame or scripted animation, the demo is wrong.
- Keep fixes minimal; do not widen scope, add frameworks, or add dependencies
  beyond those already named in the blueprint and skeleton manifests.

## Language rules

- `bridge/`: TypeScript run directly by Node ≥ 22.18 — erasable syntax only
  (no `enum`, no `namespace`, no constructor parameter properties), relative
  imports carry `.ts` extensions, no build step.
- `streams-app/`: Java 21, builds only inside its Dockerfile; don't introduce
  a host-side build requirement.
- `web/`: one static HTML file, no framework, no external requests.
