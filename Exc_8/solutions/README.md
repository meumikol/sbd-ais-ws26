# Exercise 8: The crash report, live — solution

**Architecture: B — alert early, correct later.** One Spark Structured Streaming query with a
30-second watermark, writing in output mode `update`:

```python
def start_query():
    records = read_stream().withWatermark("event_time", "30 seconds")   # wait up to 30 s for late records
    return write_alerts(crash_report(records), mode="update")           # first version early, then updates
```

`read_stream()`, `crash_report()`, `write_alerts()`, `pager()` and `ops_view()` are unchanged from
the notebook (sections 1–4).

---

## 1. Our decision

### What the example got wrong
The example uses a watermark of 5 s and output mode `append`. It pages the on-call engineer about 7 s
after an interval ends: the 5 s watermark plus one micro-batch. Records that arrive more than about
5 s late are dropped, though. 5 % of the records are late by up to 30 s, so many intervals get a
count that is too low, or are never reported at all. **The operations team is not served.**

### The three options

| | On-call (p95 ≤ 20 s) | Operations (≥ 99 % correct) | Cost |
|---|---|---|---|
| **A** watermark 30 s, `append` | ✗ an interval is written only once the watermark passes its end, about 30 s + one micro-batch after the end | ✓ | everyone waits for the slowest record |
| **B** watermark 30 s, `update` | ✓ first version when the 3rd crash arrives, often *before* the interval ends | ✓ the last version of each key is final | readers must handle several messages per key |
| **C** fast stream + batch on the lake | ✓ | ✓ once the batch has run | two code paths and two jobs, and the alerts and report disagree in the meantime |

A cannot meet the 20 s requirement, because the late records alone take up to 30 s. C meets both
needs but runs two systems, and its pages and report do not match. **B meets both needs with one query
and one topic**, so we chose B.

### What B costs
- **Nobody waits, but the topic holds several versions.** `crash_alerts` is a *changelog*. A key
  (*interval + user*) can appear several times:
  - an **update**, with a new, higher count when another (possibly late) crash arrives;
  - a **repeat**, with the same count, when a micro-batch is written again after a crash.
- **Every reader must handle that by key.** The on-call engineer keeps the *first* message per key
  (one page per problem). The operations team keeps the *last* message per key, which is final once
  the watermark has passed the interval's end, about 30 s after it. In Kafka terms this is a
  **compacted topic**: the latest value per key wins. A reader that counts messages, or that takes
  the first count as final, gets it wrong.
- **The page can show a lower count than the final report.** The page says "3 crashes", but the
  report may later say 4 or 5. The two still agree on *which* problems exist. A problem is paged as
  soon as its count exceeds 2, and counts only grow.
- **More state.** Spark has to keep every (interval, user) count for 30 s past the interval's end,
  not 5 s (see section 2).
- **Records later than 30 s would still be lost.** The watermark is a promise about lateness. Here
  the promise holds, because no record is more than 30 s late.

---

## 2. Our query in Spark

**Micro-batches.** Spark starts a new micro-batch as soon as the previous one is done. Each one:
1. reads the new offsets of the 4 partitions of `logs`;
2. writes them to `checkpoint/offsets/<id>`, *before* processing (a write-ahead log);
3. updates the counts in the state store;
4. writes the changed rows with `count > 2` to `crash_alerts`;
5. writes `checkpoint/commits/<id>` once `write_batch` returns.

**State and watermark.** `groupBy(window, user_id)` keeps one count per open 10-second interval and
user, including users with only 1 or 2 crashes, because those might still reach 3. After each
micro-batch, Spark sets the watermark to *the highest event time seen minus 30 s*. An interval whose
end is behind the watermark is complete. Its state rows are dropped, and any later record for it
would be dropped too (*late rows dropped*).

**Screenshot `ui-delay.png`** (newest run → statistics):
- *Batch Duration*: about **0.64 s** per micro-batch (median 640 ms, max 756 ms; last 100 batches).
  This is the delay from a record arriving to its alert being in Kafka.
- *Global Watermark Gap*: flat at **30.4–31.0 s**: the 30 s watermark plus less than one batch.
  In the example it is about 5 s.
- **Why our alert delay is what it is.** With `update`, the first alert does **not** wait for the
  watermark. It is written in the micro-batch that sees the 3rd crash. Most problems reach 3 crashes
  before or right at the end of their interval, so p50 is around 0 s or even negative (paged before
  the interval was over). p95 is set by the problems whose 3rd crash came *late* (up to 30 s), plus
  one batch duration. The watermark only decides when an interval becomes *final*: about 30 s after
  its end, which is when `ops_view`'s value for it stops changing.

**Screenshot `ui-state.png`:**
- *Aggregated Number Of Total State Rows*: a saw-tooth between **1,915 and 2,559** (median 2,289),
  using about 0.5–0.7 MB of state memory. That is about 3–4 intervals (the current one plus 30 s of
  closed ones still waiting for late records) × about 640 users per interval. Every 10 s, the
  *Removed State Rows* chart spikes by about 640 (max 649): one whole interval passes the watermark
  and is dropped at once. The example keeps about 1–2 intervals, so roughly 3× fewer rows. **What we
  keep:** every open count, for 30 s after its interval ends.
- *Aggregated Number Of Late Rows Dropped By Watermark*: **0** in every micro-batch. The example
  (5 s watermark) drops late crash records here. **What we lose:** nothing, as long as no record is
  more than 30 s late.

**Screenshot `ui-runs.png`** (the query list). Our check made two runs of `crash_alerts`. The other
pair in the list, ID `ea623acd…`, is the example from section 5.

| Status | ID | Run ID | Start (UTC) | Duration | Latest batch |
|---|---|---|---|---|---|
| FAILED | `ecd2e81b-2c8e-43fe-8071-b32124f5950b` | `ccc38f52-…` | 16:30:44 | 44.6 s | 78 |
| FINISHED | `ecd2e81b-2c8e-43fe-8071-b32124f5950b` | `ab402db2-…` | 16:31:32 | 1 min 23 s | 216 |

- **Same *ID*, different *Run ID*.** The ID is stored in `checkpoint/metadata`. It names the
  *query*, and stays the same across restarts. Each start gets a new Run ID. The first run is
  FAILED, and its *Error* column shows the Python exception raised by `crash_point`
  (`SimulatedStop`).
- **The batch numbering continued.** The failed run stopped at batch 78, and the restart carried on
  to batch 216 instead of starting again at 0. Its batch ids, like its offsets, came from the
  checkpoint. Both runs read about 2,000 records/s, which is the rate of the feed.
- **What the restart reused from the checkpoint:**
  - the **offsets** (`offsets/`): where to continue in `logs`. `startingOffsets = "latest"` only
    applies to a brand-new query;
  - the **state** (`state/`): the open counts. Intervals that were half counted continue, and do
    not start again at 0;
  - the **watermark** (stored with the offsets).
  - The last micro-batch had `offsets/<n>` but no `commits/<n>`, because it was stopped by
    `crash_point` after writing to Kafka. Spark **re-ran that micro-batch with the same offsets**
    and wrote its alerts a second time. These are the *repeats* in the `check_all` output.

**Which architecture of Exercise 7 the checkpoint behaves like.** It behaves like the **state file**
variant (`save_state` after `write_files`). The position is stored *separately from the output* and
*after* writing it. A crash between "written" and "noted as done" means the next run writes the same
records again. The output stays complete, with no record missing, but it gets **duplicates**:
*at-least-once*. That is situation 5 of Exercise 7 ("run stops AFTER writing"). The Kafka sink
cannot be rolled back. So, as with Exercise 7's `DEDUP_SQL`, the readers must remove duplicates:
`pager` and `ops_view` do this by key.

---

## 3. The pager

**What it ignored in our run** (from `check_all`):
- **191 updates.** A key was written again with a higher count, because `update`
  re-emits a row whenever its count changes: a 4th or 5th crash arrived, on time or late.
  In this architecture that is intended. It is how the operations team gets the correct count.
- **5 repeats.** The same key with the same count, written again after the restart.
  Spark replayed the last micro-batch, which had not been committed (see section 2). At-least-once
  output always produces these after a crash.

**Without its `if`**, the pager would page on *every* message. The on-call engineer would get a second
or third page for a problem they are already handling each time its count grows, and a duplicate
page for every problem in the replayed micro-batch after a restart. That is
**830 pages instead of 634**, about 1.3 pages per problem. In the dictionary this would
also keep the *last* count, not the first. In `check_all`'s measurement, a problem would then count
as paged only when its final count arrived, so the delay would grow by up to 30 s.

---

## 4. The output of `check_all`

```
   1 s  query started; writing 2,000 live records/s into `logs`
         watch it in the Spark UI (http://localhost:4040 -> Structured Streaming) and the topic crash_alerts in Kafka UI
   46 s  the query stopped right after writing alerts (simulated crash)
   48 s  query restarted from its checkpoint
  131 s  260,000 records written (13,015 late); waiting until the query has processed them

THE CHECK: 260,000 log records in 130 s, 13,015 of them late (by up to 30 s);
           your query was stopped once and restarted from its checkpoint.
THE TRUTH: 634 problems (a user with more than 2 severe crashes in one 10-second interval) in 8 intervals,
           counted over every record written, late ones included.

ON-CALL ENGINEER: a page at most 20 s after the interval ends, for 95 % of the problems
  delay of the page after the interval ends             p50 -1.5 s · p95 15.0 s       MET
    (negative: paged before the interval was over)
  problems paged                                        634 of 634 (100.0 %)
  messages in crash_alerts → pages                      830 → 634
    ignored: repeats (written again after the restart)  5
    ignored: updates (a new count, same problem)        191

OPERATIONS TEAM: a correct report, at least 99 % of the rows right, late records included
  rows correct (right problem, right count)             634 of 634 (100.0 %)          MET
    missing: a problem not in the report                0
    wrong count                                         0
    extra: in the report, but not a problem             0
  read from                                             ops_view(messages)

RESULT: on-call engineer served (p95 15.0 s, needs ≤ 20 s) · operations team served (100.0 % correct, needs ≥ 99 %)
```

**Both teams are served by one query.**
- **On-call engineer:** p50 is **−1.5 s**, so half of the problems were paged *before* their interval
  ended. p95 is **15.0 s**, below the 20 s limit. All 634 problems were paged. The slowest pages are
  the problems whose 3rd crash arrived late.
- **Operations team:** **634 of 634** rows are correct, with 0 missing, 0 wrong counts and 0 extra.
  This matches the 0 late rows dropped in `ui-state.png`: the 30 s watermark waited for every late
  crash.
- **The pager ignored 196 of 830 messages:** 191 updates and 5 repeats from the restart.

**For comparison, the example** (watermark 5 s, `append`) pages about 7 s after an interval ends, but
does not serve the operations team. Crashes more than about 5 s late are dropped, so rows are missing
or have the wrong count.

---

Files in this folder: `exercise8.ipynb`, `ui-runs.png`, `ui-delay.png`, `ui-state.png`.
