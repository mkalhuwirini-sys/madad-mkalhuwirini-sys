# Madad: Order Events Mini-Lakehouse

**Author:** Muhammad Khalid Alhuwirini

My project for the Madad workshop (SDAIA Academy AE-306). I build a small data lakehouse for order events using **PySpark** and **Delta Lake**.

📓 **Notebook:** [`notebooks/Madad.ipynb`](notebooks/Madad.ipynb)

[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/mkalhuwirini-sys/madad-mkalhuwirini-sys/blob/main/notebooks/Madad.ipynb)

> **Status:** Day 1 done ✅. Day 2 and Day 3 will be added to the same notebook.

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
SILVER   good events only, one per event ID               ← Day 2
QUARANTINE   bad lines + the reason
      │
      ▼
GOLD     one row per order per day, as known at 09:00 UTC  ← Day 2
+ new files with streaming, compared with batch            ← Day 3
```
**Bronze** keeps the original line (`payload`) and the file name (`source_file`). Nothing is changed or deleted, so we can always trace any line back to its source. Bronze is a Delta table saved on disk, so it is still there in a new Spark session.

## How to run it
1. Click the **Open in Colab** button above (it opens [`notebooks/Madad.ipynb`](notebooks/Madad.ipynb) in Google Colab).
2. Go to **Runtime → Change runtime type → CPU**.
3. Run the two Setup cells (`env` and `spark`). Wait for **Setup OK • Spark 4.0.1 • Delta 4.0.0 • UTC**. You need internet the first time. You do not need an API key, a GPU or anything paid.
4. Run the Day 1 cells in order: `fixture`, then `query`.

If the runtime restarts, the tables are deleted. Run Setup again, then the Day 1 cells.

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

## Limitations
- The data is very small and fake, so the run times mean nothing.
- Spark runs on a temporary Colab machine. The tables are deleted when it restarts, so I do not upload them.
- Day 1 only loads the data. Cleaning, Gold and streaming come on Day 2 and Day 3.

## Files
```
README.md               this file
notebooks/Madad.ipynb   my one project notebook
```

## Credits
Starter notebook and fake data: [Madad workshop labs](https://github.com/almiyead-rgb/madad-ae306-data-engineering-labs). Course: [SDAIA Academy AE-306](https://sdaiaacademy.github.io/ae-306/).
