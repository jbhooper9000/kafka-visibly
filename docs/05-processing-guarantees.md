# Chapter 05 — Processing guarantees

*Stub — write against `TEMPLATE.md` at milestone M5 (M6 for 09/10), with a
real screenshot from this cluster.*

**The knob:** `PROCESSING_GUARANTEE`, then kill -9 mid-generation — **restart** (BLUEPRINT §3.4)

**The visible effect to capture:** at_least_once leaves a band of duplicated work; exactly_once_v2 continues clean; the rows/sec gauge shows what EOS costs
