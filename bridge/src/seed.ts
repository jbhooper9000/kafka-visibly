// Writes generation 0 to "cells" (BLUEPRINT §5.6): W records, key "<i>",
// value {"g":0,"i":i,"s":0|1,"by":"seed","task":"seed"} (§3.2).
// Default: all zeros except i = W/2 which is 1.
// --random <p>: instead seed each cell Bernoulli(p).
//
// Config: BOOTSTRAP_SERVERS (default "localhost:19092"), GRID_WIDTH (1024).
// Runs on the host at M0, before the streams app exists.

throw new Error('Not implemented yet - see BLUEPRINT.md §5.6, milestone M0');
