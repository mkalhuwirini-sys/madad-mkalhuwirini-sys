# Madad: Order Events Mini-Lakehouse

**Author:** Muhammad Khalid Alhuwirini

My project for the Madad workshop (SDAIA Academy AE-306). I build a small data lakehouse for order events using **PySpark** and **Delta Lake**.

📓 **Notebook:** [`notebooks/Madad.ipynb`](notebooks/Madad.ipynb)

[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/mkalhuwirini-sys/madad-mkalhuwirini-sys/blob/main/notebooks/Madad.ipynb)

> **Status:** Day 1 ✅ and Day 2 ✅ done. Day 3 will be added to the same notebook.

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
initial.jsonl (12 lines)
      │
      ▼
BRONZE   raw lines exactly as received + file name       ← Day 1 ✅
      │
      ▼
SILVER       good events only, one per event ID          ← Day 2 ✅
QUARANTINE   bad lines + the reason                      ← Day 2 ✅
AUDIT        exact resends of an event we already have   ← Day 2 ✅
      │  safety check: delivery cannot be before shipment
      ▼
GOLD     one row per order per day, as known at 09:00 UTC  ← Day 2 ✅
+ new files with streaming, compared with batch            ← Day 3
```
- **Bronze** keeps the original line (`payload`) and the file name (`source_file`). Nothing is changed or deleted, so we can always trace any line back to its source. Bronze is a Delta table saved on disk, so it is still there in a new Spark session.
- **Silver** keeps one good event per event ID: the first good arrival. A bad record goes to **quarantine** with a reason. An exact resend goes to the **audit** table and is not counted again.
- **Gold** has one row per order per day. An event counts only if **both** its event time and its arrival time are **before 09:00 UTC** (exactly 09:00 does not count). Before writing Gold, a safety check makes sure no order is delivered before it was shipped.

## How to run it
1. Click the **Open in Colab** button above (it opens [`notebooks/Madad.ipynb`](notebooks/Madad.ipynb) in Google Colab).
2. Go to **Runtime → Change runtime type → CPU**.
3. Run the two Setup cells (`env` and `spark`). Wait for **Setup OK • Spark 4.0.1 • Delta 4.0.0 • UTC**. You need internet the first time. You do not need an API key, a GPU or anything paid.
4. Run the Day 1 cells in order: `fixture`, then `query`.
5. Run the Day 2 cells in order: `contract`, `gold`, then `failtest`.

Or just use **Runtime → Run all**, which runs everything in the right order.

If the runtime restarts, the tables are deleted. Run Setup again, then all the earlier days in order.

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

## Limitations
- The data is very small and fake, so the run times mean nothing.
- Spark runs on a temporary Colab machine. The tables are deleted when it restarts, so I do not upload them.
- Only one business rule is checked before publishing (delivery before shipment). The warehouse list is fixed to two warehouses, and the cutoff is always 09:00 UTC.
- Streaming and the final batch vs streaming check come on Day 3.

## Files
```
README.md               this file
notebooks/Madad.ipynb   my one project notebook
```

## Credits
Starter notebook and fake data: [Madad workshop labs](https://github.com/almiyead-rgb/madad-ae306-data-engineering-labs). Course: [SDAIA Academy AE-306](https://sdaiaacademy.github.io/ae-306/).
