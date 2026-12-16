# Exercise 9: The dashboard, on demand (solution)

## 1. My design

### The two panels are different problems

The example's *SCALES* output shows that the two panels spend their work in different places:

| Panel | Example's work | What kind of problem |
|---|---|---|
| crash report | scans `content` of **every** record with a regex (`numEntriesScannedInFilter` ≈ all records) to find the few severe crashes, then reads only those | **finding** (search) |
| error rate | no `WHERE`: reads and counts **every** record (`numDocsScanned` ≈ all records) | **counting** |

With the example, `check_all` gave **NOT fast · NOT scales** (fresh, correct and the new questions were fine):
- **Fast:** under the 50 screens, the queries piled up after 8 s. 76 of 81 crash-report answers and 53 of 81 error-rate answers failed or took over 5 s. Alone, the crash report took 755 ms and the error rate 62 ms.
- **Scales:** the crash report scanned 2,033,411 values to find 6,586 rows, and the error rate read all 2,000,000 records.

Both panels have **many rows that become few groups**. Each 10-second interval of the generator's data holds 200,000 records, and they collapse into:
- **3 rows** for the error rate, one per status;
- **a few dozen rows** for the crash report, one per user with severe crashes.

The live feed puts 20,000 records into each interval, and the same collapse happens. This is the case where precomputing pays (lecture: *"Precomputing pays when many rows become few"*).

### Where the work happens: at write time, in a rollup table (architecture C, for both panels)

| | Crash report | Error rate |
|---|---|---|
| **Work happens** | write time, when Pinot reads a record from Kafka | write time, when Pinot reads a record from Kafka |
| **Table** | `logs_rollup` | `logs_rollup` |
| **Pinot features** | ingestion transforms `interval_start` and `crash_user` (the regex runs **once per record**, not once per refresh); ingestion aggregation `COUNT(*) → records` | ingestion transform `interval_start`; the same ingestion aggregation |
| **Query** | `SUM(records) … WHERE crash_user <> '' GROUP BY interval_start, crash_user HAVING SUM(records) > 2` | `SUM(records) … GROUP BY interval_start, status` |

`logs_rollup` reads the same topic as `logs`. It stores one row per *(interval_start, status, crash_user)* together with the number of records that row stands for:
- `crash_user` is the user id for a severe crash and `''` for every other record;
- adding up all rows of an interval and status gives the error rate;
- the rows with `crash_user <> ''` give the crash report.

One table therefore serves both panels.

The aggregation happens **as records arrive**, even in the consuming segment. A screen never reads a raw record, only a few thousand pre-counted rows.

`logs` keeps the raw records for the new questions. It gets an inverted index on `severity`, `status` and `user_id`, so ad-hoc filters on those columns do not need a full scan. The dashboard never queries `logs`, so the 50 screens do not compete with the new questions for its CPU.

Why it meets the requirements:
- **Fast and Scales:** a query touches only aggregated rows. That is a few rows per interval, status and crash user in each segment, and the number grows with **time**, not with the number of records.
- **Fresh:** the consuming segment of `logs_rollup` can be queried right away, so a record counts as soon as Pinot has read it from Kafka.
- **Correct, late records included:** a late record still gets its own `interval_start`, computed from its event time. It adds 1 to that interval's row in the current consuming segment, and `SUM(records)` adds up the rows of all segments.

### An alternative I rejected

**B, a star-tree index inside `logs`** (`interval_start`, `severe_crash`, `STAR_TREE`).

It precomputes the same counts, but only when a segment is **sealed**. The 4 consuming segments are still read record by record on every refresh. After my check they held 63,149 + 50,834 + 82,924 + 43,093 ≈ 240,000 records (`segments("logs")`), and they can hold up to 4 × 100,000. That is at 20 queries/s (10 refreshes × 2 panels), all on 2 cores.

This makes the panel's cost depend on how full the consuming segments happen to be. The rollup table also aggregates while consuming: its whole content, consuming segments included, was **13,850 rows** for 2,240,000 records. I did not measure B; this is an argument from the segment sizes.

I also rejected **A, indexes only**. A text or inverted index helps the crash report, which has to find rows, but not the error rate, which has to count them. An index finds rows; it does not count them. The error rate would still touch every record and fail *Scales* as the log grows.

### What it costs

- **Storage:**
  - `logs` stores every raw record: 2,240,000 rows and 429 MB of sealed segments, plus the inverted indexes;
  - `logs_rollup` stores only **13,850 rows**, about 0.6 % of `logs`. They are so few that none of its segments has reached the 100,000-row seal threshold yet: everything is still in memory, in 4 consuming segments.
- **Ingestion:** Pinot reads and parses the topic **twice**, once per table. The regex runs once per record in `logs_rollup`, instead of on every refresh of every screen.
- **Rigidity:** the rollup only answers the questions it was built for. Its transforms are fixed, and a record that was already read keeps its old value.

**A new panel next month, for example crashes of *any* severity:**
1. Add a new column to `ROLLUP_SCHEMA` (e.g. `any_crash_user`, the same `CASE` without the severity check), or create a second rollup table.
2. Recreate the table so that it reads the topic again from the start (`auto.offset.reset: smallest`). Records already read do not get the new column, and this only works while Kafka still holds the records.
3. Until then, the panel can be answered ad hoc from `logs`, slowly but correctly.

## 2. Inside Pinot

### Less work (`ui-stats.png`)

The panel that gained more is the **error rate**. Both versions were run on the same data right after my check (2,240,000 records):

| Error rate | example (`logs`) | mine (`logs_rollup`) | factor |
|---|---|---|---|
| `timeUsedMs` | 271 | 2 | ~135× faster |
| `numDocsScanned` (records read) | 2,240,000 | 13,850 | ~160× fewer |
| `numEntriesScannedInFilter` (values scanned to find rows) | 0 | 0 | |
| `numEntriesScannedPostFilter` (values read to aggregate) | 4,480,000 | 41,550 | ~108× fewer |
| `numSegmentsQueried` | 24 | 4 | |

The crash report gained less work but more time:
- **Time:** 408 ms → 8 ms. Alone in `check_all`, the example took 755 ms and mine 17 ms.
- **Records touched:** 2,039,997 → 19,872 (from the two `check_all` runs).

The work does not grow with the log any more: it grows with the number of intervals × statuses × crash users.

### The plan (`ui-plan.png`)

Read the plan from the bottom up:
- The **example's error rate** uses `FILTER_MATCH_ENTIRE_SEGMENT` on `logs`: every record of every segment is read.
- The **example's crash report** uses `FILTER_FULL_SCAN` (the regex on `content`).
- **My queries** run on **another table**, `logs_rollup`. The leaf operators are the same kind (`FILTER_MATCH_ENTIRE_SEGMENT`, or a scan on `crash_user`), but they run over a few thousand pre-aggregated rows.

My error rate's plan:

```
BROKER_REDUCE(limit:100000)
COMBINE_GROUP_BY
PLAN_START(numSegmentsForThisPlan:1)
GROUP_BY(groupKeys:interval_start, status, aggregations:sum(records))
PROJECT(records, interval_start, status)
DOC_ID_SET
FILTER_MATCH_ENTIRE_SEGMENT(docs:3584)
```

In my design, the operator that "counts" is therefore not in the plan at all. The counting happened at ingestion, in the `aggregationConfigs` of `logs_rollup`. At query time, `GROUP_BY` with `sum(records)` only adds up partial counts: 3,584 rows in this segment, instead of the 100,000 records of a `logs` segment.

My crash report's plan ends the same way, with a `FILTER_FULL_SCAN` on `crash_user != ''` over the 13,850 rollup rows. The `HAVING` is applied in `BROKER_REDUCE`.

### Where Pinot remembers how far it has read (`ui-segment.png`)

Each segment's metadata holds the Kafka offsets it contains: `segment.realtime.startOffset` and `segment.realtime.endOffset`. They are stored in ZooKeeper, next to the segment.

Pinot uses no consumer group and no separate state file. After a restart, each partition continues at the `endOffset` of its last sealed segment, and the consuming part is read again. The position is stored **with the data itself**: the output is its own checkpoint. A segment and its offset range are committed together, so a record is in exactly one sealed segment.

This is the Exercise 7 architecture in which the **lake (the output) records which offsets it holds** and the next run continues from there. It is not the variant with a separate state file.

A side effect of my design: `logs_rollup` has **no sealed segment yet**, so it has no stored offsets. After a Pinot restart, it would read its partitions again from the start (`smallest`). This is correct, because no counts have been committed yet, but it is slower.

### Late records without a watermark, and what it costs compared with Exercise 8

Pinot computes each panel **when a screen asks** (pull), over every record it has read so far. A late record is just one more row. In `logs_rollup` it is a +1 in the row of its old interval, in the current consuming segment. The next query adds it in. Nothing has to wait for an interval to be "complete", and nothing is dropped as too late.

What this costs compared with Exercise 8 (stream with a watermark, push):
- **Results are never final.** An interval's count can still change for up to 30 s, the maximum delay of a late record. A screen may show a crash report that grows afterwards. Exercise 8 emitted each interval **once, final**, after the watermark had passed. It was later, but it never changed, which is what alerts need.
- **Work on every read.** Each refresh of each screen computes the panel again: 10 refreshes/s, whether or not anything changed. Exercise 8 computed each result once. The rollup keeps this cheap, but it does not remove it.
- **Storage instead of bounded state.** Pinot keeps every record, and every partial-count row, forever. Exercise 8 could forget an interval once the watermark had passed. In the rollup, late records also spread an interval's rows over several segments.
- **Nothing is dropped.** Exercise 8 discarded records later than the watermark. Pinot counts them all, which is why it is *Correct, late records included*.

## 3. Output of `check_all`

```
tables logs, logs_rollup created; Pinot reads the topic `logs` (2,120,000 records) into them
  ...   0 s  records read: logs: 25,405, logs_rollup: starting
  ...  15 s  records read: logs: 800,000, logs_rollup: 1,963,504
  ... all of the topic read after 33 s
   37 s  writing 2,000 live records/s into `logs` for 60 s; from 5 s on, 50 screens refresh the dashboard every 5 s (10 refreshes/s, both panels)
   87 s  450 dashboard refreshes done; waiting for the last answers
   97 s  120,000 live records written (6,018 late); waiting until Pinot has read them
THE CHECK: Pinot read the topic (2,120,000 records before the check) into logs, logs_rollup in 33 s;
           then 120,000 live records in 60 s, 6,018 of them late (by up to 30 s),
           while 50 screens refreshed the dashboard every 5 s (10 refreshes/s, both panels).
THE TRUTH: counted over every live record written, late ones included, in 5 complete 10-second intervals:
           149 problems (crash report) and 15 rows (error rate).
FAST: each panel answers in at most 100 ms (p95), at 10 refreshes/s
  crash report: time per answer, 50 screens refreshing      p50 11 ms · p95 21 ms             MET
    time per answer alone (one query, nothing else running) 17 ms
  error rate: time per answer, 50 screens refreshing        p50 7 ms · p95 16 ms              MET
    time per answer alone (one query, nothing else running) 3 ms
SCALES: each panel touches at most 1,000,000 records per query (scanned to find the rows + read),
        so that it stays fast when the log grows
  crash report: records touched per query                   19,872                            MET
    values scanned to find the rows (filter)                10,044
    records read (the rows found)                           9,828
    values read to count them (aggregate)                   29,484
  error rate: records touched per query                     10,044                            MET
    values scanned to find the rows (filter)                0
    records read (the rows found)                           10,044
    values read to count them (aggregate)                   30,132
FRESH: a record counts on the dashboard at most 5 s after it was written (p95)
  delay until a live record counts (error rate)             p50 0.1 s · p95 0.1 s             MET
CORRECT: at least 99 % of the rows of each panel right, late records included
  crash report: rows right                                  149 of 149 (100.0 %)              MET
  error rate: rows right                                    15 of 15 (100.0 %)                MET
NEW QUESTIONS: answered from the table `logs` within 5 s, without changing any table
  what happened to one user? (their last 20 failures)       3 ms                              MET
  which IP addresses caused the most vulnerability alerts?  196 ms                            MET
COST: what the tables store
  logs: rows                                                2,240,000
  logs: size of its sealed segments                         429 MB
  logs_rollup: rows                                         13,850
  logs_rollup: size of its sealed segments                  none sealed yet
RESULT: fast · scales · fresh · correct · new questions answered
```
