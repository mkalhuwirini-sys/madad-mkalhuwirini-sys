# Madad: Order Events Mini-Lakehouse

**Author:** Muhammad Khalid Alhuwirini (محمد خالد الهويريني)

My project for the Madad workshop ([@SDAIAAcademy](https://github.com/SDAIAAcademy) · AE-306). I build a small data lakehouse for order events using **PySpark** and **Delta Lake**.

📓 **Notebook:** [`notebooks/Madad.ipynb`](notebooks/Madad.ipynb)

[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/mkalhuwirini-sys/madad-mkalhuwirini-sys/blob/main/notebooks/Madad.ipynb)

> **Status:** Day 1 ✅, Day 2 ✅ and Day 3 ✅ done. The full notebook was run from Setup to the end in a fresh Colab CPU session.

## The problem
The fulfilment team wants to track each order: created, shipped, delivered. Later, another team wants to use this data to predict late shipments.

The raw data is messy. Some events are sent twice, some arrive late, and some are broken. My pipeline cleans the data step by step, and it keeps a record of where every line came from.

- **Who uses it:** the fulfilment team, and later a modelling team.
- **Scope:** I only prepare the data. I do **not** train a model.
- **Data:** all fake (synthetic). No real customers.

**Words I use:**
- **Order** (O1, O2, …): one customer order.
- **Event** (E01, E02, …): something that happened to an order (CREATED, SHIPPED or DELIVERED).
- **Arrival** (A01, A02, …): one line that reached the pipeline. The same event can arrive twice.
- `event_time` = when it happened. `arrival_time` = when we received it.

## How the data flows
```
initial.jsonl (12 lines, batch)    arrivals_01/02.jsonl (2 + 3 lines, streaming)
      │                                   │
      └──────────────┬────────────────────┘
                     ▼
BRONZE   raw lines exactly as received + file name       ← Day 1 ✅, Day 3 ✅
      │
      ▼
SILVER       good events only, one per event ID          ← Day 2 ✅
QUARANTINE   bad lines + the reason                      ← Day 2 ✅
AUDIT        exact resends of an event we already have   ← Day 2 ✅
      │  safety check: delivery cannot be before shipment
      ▼
GOLD     one row per order per day, as known at 09:00 UTC  ← Day 2 ✅
+ batch vs streaming comparison and quality report       ← Day 3 ✅
```
- **Bronze** keeps the original line (`payload`) and the file name (`source_file`). Nothing is changed or deleted, so we can always trace any line back to its source. Bronze is a Delta table saved on disk, so it is still there in a new Spark session.
- **Silver** keeps one good event per event ID: the first good arrival. A bad record goes to **quarantine** with a reason. An exact resend goes to the **audit** table and is not counted again.
- **Streaming** (Day 3): Spark Structured Streaming reads new files from an `inbox` folder into the same Bronze table. Its **checkpoint** remembers which files were already read, so a rerun does not add them again.
- **Gold** has one row per order per day. An event counts only if **both** its event time and its arrival time are **before 09:00 UTC** (exactly 09:00 does not count). Before writing Gold, a safety check makes sure no order is delivered before it was shipped.

## How to run it
1. Click the **Open in Colab** button above (it opens [`notebooks/Madad.ipynb`](notebooks/Madad.ipynb) in Google Colab).
2. Go to **Runtime → Change runtime type → CPU**.
3. Run the two Setup cells (`env` and `spark`). Wait for **Setup OK • Spark 4.0.1 • Delta 4.0.0 • UTC**. You need internet the first time. You do not need an API key, a GPU or anything paid.
4. Run the Day 1 cells in order: `fixture`, then `query`.
5. Run the Day 2 cells in order: `contract`, `gold`, then `failtest`.
6. Run the Day 3 cells in order: `watch`, then `reconcile`.
7. Run the self-check cell at the end (`selfcheck-code`).

Or just use **Runtime → Run all**, which runs everything in the right order.

**Fresh runtime vs running again:** if the runtime restarts, the tables and the stream checkpoint are deleted, so run Setup again and then all the days in order. If you run `watch` again in the same runtime, the checkpoint is still there and it reads 0 new rows.

## Day 1 results (from my run)
| Check | My result | Cell |
| --- | --- | --- |
| Lines in `initial.jsonl` | 12 | `fixture` |
| Rows in Bronze (original text + file name kept) | 12 ✅ | `fixture` |
| Orders created on 10 Nov, ETL | O1, O2, O3 ✅ | `query` |
| Orders created on 10 Nov, ELT | O1, O2, O3 ✅ | `query` |
| Bronze still readable from a new Spark session | yes ✅ | `query` |

These lines are printed in the notebook output:
- `PASS | 12 initial arrivals landed, original JSON text retained.`
- `PASS | both paths match the independent answer: O1, O2, O3 on 10 Nov.`

**ETL vs ELT:** I answered the same question in two ways. ETL cleans the data first and then saves the answer. ELT saves the raw data first (Bronze) and cleans it after. Both gave O1, O2, O3.
- O6 is not counted because its line (A11) has no event ID.
- O4 and O5 were created on 11 Nov.

**Where do we trace a bad record?** In Bronze. It keeps the original line, the file name and the arrival ID. Bronze also still has the bad lines on purpose: A10 (sent twice), A11 (no event ID) and A12 (unknown type). On Day 2 they go to quarantine with a reason.

## Day 2 results (from my run)
| Check | My result | Cell |
| --- | --- | --- |
| Arrivals = good events + quarantined + exact replays | 12 = 9 + 2 + 1 ✅ | `contract` |
| Quarantine reasons | A11 `missing_key`, A12 `unknown_event_type` ✅ | `contract` |
| Exact replay (not counted twice) | A10, a resend of E02 ✅ | `contract` |
| Gold rows (one per order per day, no duplicates) | 5 ✅ | `gold` |
| Strict 09:00 cutoff | O3 has 1 event, because E06 arrived at exactly 09:00 ✅ | `gold` |
| Broken batch rejected | `delivery_before_shipment: O1` ✅ | `failtest` |
| Gold unchanged after the rejection, then only 10 Nov rebuilt, 11 Nov unchanged | yes ✅ | `failtest` |

These lines are printed in the notebook output:
- `PASS | raw, unique Silver, quarantine, exact replay: (12, 9, 2, 1)`
- `PASS | unique grain, strict cutoff, and exact bulk/single-order parity.`
- `Expected failure: delivery_before_shipment: O1`
- `PASS | rejected write preserved Gold; targeted backfill, previous version and unaffected day verified.`

**Gold at 09:00 UTC:**

| Day | Order | Known events | Shipped |
| --- | --- | --- | --- |
| 10 Nov | O1 | 2 | yes |
| 10 Nov | O2 | 2 | yes |
| 10 Nov | O3 | 1 | no |
| 11 Nov | O4 | 2 | yes |
| 11 Nov | O5 | 1 | no |

**The safety check test:** I added a fake event on purpose: O1 delivered at 07:55, before it was shipped at 08:10. The check stopped it with `delivery_before_shipment: O1` before anything was written, so the Gold version did not change. Then I rebuilt **only 10 Nov** from clean Silver data, and 11 Nov stayed exactly the same. The error message is expected, because it shows the check works. It is not a failed run.

**Why is exactly 09:00 not counted?** The snapshot shows what we knew **before** 09:00. Something that arrived at 09:00 was not known before 09:00, so counting it would use information from the future.

## Day 3 results (from my run)
| Check | My result | Cell |
| --- | --- | --- |
| Rows read by the stream from the two new files | 2 and 3 ✅ | `watch` |
| Rows read when I ran the stream again with the same checkpoint | 0 ✅ (Bronze stayed at 17) | `watch` |
| Arrivals = good events + quarantined + exact replays | 17 = 12 + 3 + 2 ✅ | `reconcile` |
| Quarantine reasons | A11 `missing_key`, A12 `unknown_event_type`, A17 `unknown_warehouse` ✅ | `reconcile` |
| Exact replays | A10 (resend of E02), A16 (resend of E04) ✅ | `reconcile` |
| Batch vs streaming (same event keys and same Gold values) | match ✅ | `reconcile` |
| Bulk Gold row vs single-order request (O2 and O5) | match ✅ | `reconcile` |
| Gold rows | 5 ✅ | `reconcile` |
| Course self-check (r2) | **65 / 65** automatic points, all checks PASS (report pasted in the last notebook cell) | `selfcheck-code`, `selfcheck-report` |

These lines are printed in the notebook output:
- `PASS | streamed input rows [2, 3]; same checkpoint reread 0; 17 Bronze arrivals.`
- The quality report (also saved as `run_report.json` in the runtime) shows `"bronze": 17, "silver_unique": 12, "quarantined": 3, "replays": 2, "gold_rows": 5, "batch_stream_match": true, "bulk_single_match": true`.

**Gold at 09:00 UTC after Day 3:** O1 = 2, O2 = 2, O3 = 1, O4 = 2, **O5 = 2**. Only O5 changed, because E14 happened at 08:57 and arrived at 08:59, both before 09:00.

**Why A16 is not a second Silver event:** A16 has event ID E04, which Silver already has from A04. All its details are the same (order O2, warehouse S, SHIPPED at 08:50); only the arrival time is later. It is the same shipment sent again, so it goes to the audit table as `exact_replay` and is not counted twice.

**Why E15 is in Silver but not in the 09:00 Gold row:** E15 (O2 delivered) is valid, so it is in Silver. It happened at 08:55 but arrived at 10:05. At 09:00 we did not know about it yet, and the rule needs **both** times before 09:00. So the 09:00 row for O2 still shows 2 events and not delivered. At 11:00, O2 has 3 events and is delivered.

**What the checkpoint remembers:** which files the stream has already read. When I ran the stream again with the same checkpoint, it read 0 rows. A restarted runtime deletes the checkpoint, so you have to run everything again from Setup.

## Limitations
- The data is very small and fake, so the run times mean nothing.
- Spark runs on a temporary Colab machine. The tables and the checkpoint are deleted when it restarts, so I do not upload them.
- The stream reads local files with `availableNow`. It is not a real message broker and is not always running.
- Only one business rule is checked before publishing (delivery before shipment). The warehouse list is fixed to two warehouses, and the cutoff is always 09:00 UTC. The test does not cover many writers at the same time.

## Files
```
README.md               this file
notebooks/Madad.ipynb   my one project notebook
```

## Credits
Starter notebook and fake data: [Madad workshop labs](https://github.com/almiyead-rgb/madad-ae306-data-engineering-labs). Course: [SDAIA Academy AE-306](https://sdaiaacademy.github.io/ae-306/) by [@SDAIAAcademy](https://github.com/SDAIAAcademy).
