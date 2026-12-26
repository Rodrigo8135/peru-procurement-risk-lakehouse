# Peru Procurement Risk Lakehouse

[![CI](https://github.com/Rodrigo8135/peru-procurement-risk-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Rodrigo8135/peru-procurement-risk-lakehouse/actions/workflows/ci.yml)

**Does the Peruvian State award contracts to companies whose tax status was already a warning sign on the day they won?**

This project answers that question with public data. A daily pipeline keeps the full history of Peru's company taxpayer registry (about 2.4 million companies) and matches each award won by a company with the status the supplier had **on the award date**, not the status it has today.

**Stack:** PySpark 4.3 · Delta Lake 4.5 · Python 3.12 · pytest · GitHub Actions

## Results so far

Awards to companies dated 16–24 December 2026 (data as of 26 December 2026):

| | PEN | USD |
|---|---:|---:|
| Awards | 1,194 | 13 |
| Total amount | 2,114.1 M | 42.0 M |
| Awards with a warning sign **on the award date** | 2 | 1 |
| Amount of those awards | 541,780 | 14,500 |

- **3 of 1,207 awards** went to a company with a warning sign that day: two whose address SUNAT could not verify (`NO HALLADO`) and one with an inactive tax ID.
- **Two of those three companies had left that status two days later.** A check against today's registry would find only one of the three cases. This is why the history matters.
- One more company was clean when it won a PEN 16.0 M award and showed a warning sign in the 20 December snapshot, two days after the award. It was clean again in the 22 December snapshot.

These are few cases over a few days, so they describe this period only. A warning sign is a reason to look closer, **not evidence of wrongdoing**.

![Dashboard with the results: 1,207 awards, 3 with a warning sign on the award date, 2 of them missed by the current registry](docs/dashboard.png)

## How it works

```mermaid
flowchart LR
    S[SUNAT<br/>taxpayer registry<br/>daily ZIP] --> BS[Bronze<br/>daily snapshots]
    O[OECE<br/>public awards<br/>monthly OCDS files] --> BO[Bronze<br/>awards, suppliers,<br/>contracts]
    BS --> SS[Silver<br/>dim_supplier<br/>SCD type 2]
    BO --> SO[Silver<br/>oece_award<br/>one row per award]
    SS --> G[Gold<br/>award_risk<br/>point-in-time join]
    SO --> G
```

| Layer | What it does |
|---|---|
| **Bronze** | Stores the source data almost as received. Malformed SUNAT lines go to a quarantine table. |
| **Silver** | `dim_supplier` keeps every version of each company (SCD type 2). `oece_award` has one clean, typed row per award. |
| **Gold** | `award_risk` joins each award with the company version that was valid on that date. |

The pipeline runs 22 data quality rules along the way. An `error` stops the pipeline, a `warn` is only recorded, and every result is saved in a Delta table.

### What counts as a warning sign

| `risk_reason` | Meaning |
|---|---|
| `inactive_ruc` | The tax ID (RUC) was not `ACTIVO`: deregistered, suspended, etc. |
| `no_habido` | The company did not confirm its tax address within the period given by SUNAT |
| `no_hallado` | SUNAT could not locate the company at its registered address: an earlier, less serious stage |

The address conditions are defined in [Supreme Decree 041-2006-EF](https://www.sunat.gob.pe/legislacion/codigo/conexas/ds041_06.htm).

## Databricks demo

The full pipeline runs locally. To check that the logic is portable, a small subset (the awards and the history of the companies that won them, without company names) was loaded into Databricks Free Edition. [This notebook](notebooks/databricks_demo.py) repeats the point-in-time join there in SQL and gives the same results. The dashboard above was built on that table.

## Design decisions

- **Point-in-time join.** `risk_at_award` and `risk_after_award` are separate columns, so a later problem is never presented as something the buyer could have known.
- **Unknown is not "no risk".** A company missing from the registry gets `NULL`, never `false`.
- **Late data.** A monthly OECE file keeps receiving awards long after its month. In the 2026 data 5.7% arrived 3 to 11 months later, so the pipeline refreshes the last 12 months every day.
- **One row per key before joining.** Some awards have up to 30 contracts and a few rows are repeated in the source. Joining them directly would multiply the amounts.
- **Safe to re-run.** Every step is idempotent: running it twice gives the same result.
- **History can be rebuilt.** If a past day was processed with a bug, the SCD2 dimension can be rewound to that date and replayed from bronze. A test checks that the result equals a full rebuild.
- **No invented data.** Currencies are never added together, and wrong or missing supplier IDs are labelled, not corrected.

## Limitations

- **Short history.** SUNAT publishes only the current registry, so the history starts on 16 December 2026, when this project began collecting it.
- **Missing days.** The 19 and 23 December snapshots were not collected and cannot be recovered. A change on those days appears in the next snapshot.
- **Publication date, not change date.** SUNAT can publish the same content on two consecutive days, so a change may appear late.
- **Companies only.** About 58% of the 2026 awards go to suppliers with a company tax ID. Most consortia, individuals and foreign suppliers cannot be matched.
- **Tax status is not a ban.** This project does not cover suppliers disqualified from contracting with the State, which is a different legal concept.
- **Runs on a local machine.** If the computer is off all day, that day's snapshot is lost.

## Run it

Requirements: Linux or WSL2, Python 3.12, Java 17 and about 8 GB of RAM.

```bash
mkdir -p ~/projects && cd ~/projects
git clone https://github.com/Rodrigo8135/peru-procurement-risk-lakehouse.git
cd peru-procurement-risk-lakehouse
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

pytest                        # tests use small invented data, no downloads from SUNAT or OECE
bash scripts/daily_sunat.sh   # full pipeline with real data
```

The daily script expects the repository in `~/projects` and writes its data and logs to `~/data`, outside the repository. Optional settings are listed in `.env.example`; export them as environment variables to change the defaults.

To rebuild the supplier history from a date:

```bash
python -m lakehouse.silver.reprocess_supplier --from-date 2026-12-21
python -m lakehouse.gold.award_risk
```

## Project structure

```
src/lakehouse/
  spark.py       Spark session with Delta Lake
  control.py     watermarks: last snapshot processed
  bronze/        SUNAT and OECE ingestion
  silver/        supplier history, awards, reprocessing
  gold/          award risk table
  quality/       data quality rules
notebooks/       Databricks demo
scripts/         daily job and data export for the demo
tests/           67 tests, run on every push
```

## Data sources

- **SUNAT**, Peru's tax authority: [reduced taxpayer registry](http://www2.sunat.gob.pe/padron_reducido_ruc.zip) (large ZIP file, direct download).
- **OECE**, Peru's public procurement agency: [open contracting portal](https://contratacionesabiertas.oece.gob.pe), in the Open Contracting Data Standard (OCDS).

This is an independent portfolio project, not affiliated with SUNAT or OECE.
