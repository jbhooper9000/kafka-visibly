// The correctness gate for M1 (BLUEPRINT §5.7). Consumes "cells" from the
// beginning until generations 0..200 are complete, then compares EVERY cell
// against an independent reimplementation of the automaton evolved from the
// consumed generation-0 row.
//
// The reference implementation lives in this file and must not import or
// share code with anything else - it is only a check if it is independent:
//
//   nextState = (rule >> ((l << 2) | (c << 1) | r)) & 1, cyclic boundary.
//
// On mismatch: print the first mismatching row VERBATIM (the consumed JSON
// next to the expected value) and exit 1. On success print:
//   OK 200 generations, 1024 cells wide, 0 mismatches
// and exit 0. Read rows, never counts: the comparison is cell by cell.
//
// Caveat for the implementer: if the "rule" knob was changed mid-run the
// comparison is invalid - run verify against a fresh seed with knobs at
// defaults, and say so in the M1 report.

throw new Error('Not implemented yet - see BLUEPRINT.md §5.7, milestone M1');
