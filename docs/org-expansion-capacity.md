---
title: Estimating expansion capacity offline
permalink: /org-expansion-capacity/
---

# Estimating expansion capacity offline

A 20,000-point GraphQL limit with 19,800 remaining does **not** give expansion
19,800 points. Even if the rolling dispatch guard agrees, the hard 50% floor
leaves at most 9,800; a higher configured fixed/percentage reserve or a lower
local reservation can reduce this to zero. REST core is an independent gate.
A `last_decision` measures spendable **above** that floor; don't deduct it twice.
A quota-only probe or a full rolling guard alone is not evidence of a completed
content reservation. Count positive planning evidence only after the selected writer
has saved a nonempty discovery page or applied a complete history batch. A
measured charge (including zero), empty result or actor read is not that proof. Include the pinned probe’s raw reset and original freshness
expiry even when the rolling guard retains a later boundary.
The scheduler's 32-point extension quantum is not the price of a hydrated item.

Use the following scenario model with captured observations only. It is not a
scheduler or permission to spend. For each *required* bucket supply:

1. Fresh after-floor spendable points and seconds until **that bucket's own**
   reset (and end the scheduling horizon at `headroom.valid_until` if earlier); don't pool resources, credentials, periods, or assume a refill.
2. A recent measured decline and sample duration for the same scope and reset
   window. An aggregate balance decline is shared demand, not a named external
   user's cost. Projecting all of it forward reserves for ongoing traffic;
   expansion capacity here means **additional** work on top of that baseline.
   Don't also charge the same traffic as a separate forecast. Exclude known
   expansion only with matched complete costs over the exact sample interval.
3. A measured positive per-unit cost for this work in this resource. Include
   any independently evidenced external limit that gates the *same* work (with
   its own balance, floor, demand, reset, and cost); don't invent external
   buckets or sum overlapping balances. External users of the same installation
   are reflected in its shared observations, not automatically separate gates.
4. A measured sustainable throughput for this ready workload and the seconds to
   its safe cadence cutoff. The horizon ends at the **first** required reset
   or cutoff. Re-evaluate after a reset, never borrow from the next window.

This is a conditional estimate: it reserves projected shared demand through each
bucket's reset, not just through the cadence cutoff. A quiet past interval is no
guarantee about future consumers. Spikes, provider throttles, unmeasured demand,
metadata gaps, or expiring grants can make actual throughput lower. Missing or
incomparable evidence yields unknown, not zero. A changed credential or a
cross-window delta is not a sample. For GraphQL the cycle meter exposes `shared_window_span_ms` only when its
`shared_window_delta` has comparable endpoints separated by at least a
millisecond. Do not substitute cycle elapsed time for that interval.

Executable examples (synthetic fixtures only): `python3 -m doctest docs/org-expansion-capacity.md`.
Tuple fields: `(spendable, seconds_to_reset, shared_decline, sample_seconds, points_per_unit)`.
Integers here use points, whole seconds, and completed units. Use a conservative
per-unit cost for a mixed workload, not an unqualified mean.

```pycon
>>> def capacity(safe_seconds, units_completed, measured_seconds, buckets):
...     if (None in (safe_seconds, units_completed, measured_seconds) or
...         min(safe_seconds, units_completed) < 0 or measured_seconds <= 0 or not buckets):
...         return None
...     horizon, limits = safe_seconds, []
...     for spend, until, decline, span, cost in buckets:
...         if (None in (spend, until, decline, span, cost) or min(spend, decline) < 0
...                 or min(until, span, cost) <= 0):
...             return None
...         horizon = min(horizon, until)
...         projected = (decline * until + span - 1) // span
...         limits.append(max(0, spend - projected) // cost)
...     return min(horizon * units_completed // measured_seconds, *limits)
>>> gql = (9800, 1200, 50, 10, 10)  # reserve 6000 for continued shared demand
>>> core = (2000, 600, 20, 10, 5)   # reserve 1200; at most 160 extra units
>>> capacity(60, 40, 10, [gql, core])
160
>>> capacity(15, 40, 10, [gql, core])  # cadence, not quota, binds
60
>>> external = (150, 20, 5, 10, 4)  # different window, if independently verified
>>> capacity(60, 40, 10, [gql, core, external])
35
>>> capacity(60, 40, 10, [gql, core, (1500, 5, 0, 10, 1)])  # no refill credit
20
>>> capacity(60, 40, 10, [gql, (0, 600, 20, 10, 5)])  # measured at floor
0
>>> capacity(60, 40, 10, [gql, (None, 600, 20, 10, 5)]) is None
True

```
