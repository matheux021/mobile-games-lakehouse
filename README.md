# Mobile Games Lakehouse Pipeline

An end-to-end data pipeline built with **PySpark, SQL and Delta Lake** on **Databricks**, using the Medallion architecture (Bronze → Silver → Gold) and automated **data-quality checks**.

The dataset is **synthetic** (500K mobile-game events: sessions, level completions, purchases, ad views) and is generated with deliberately dirty records, so the pipeline has real quality problems to detect and handle.

## Why this project
Operations and analytics teams depend on trustworthy data. This project shows how raw, messy event data becomes reliable, business-ready tables, and how to prove it is reliable.

## Architecture
```
raw_events.csv ──► BRONZE (raw, as strings)
                      │  type casting, trimming, normalization,
                      │  deduplication, validation rules
                      ├──► QUARANTINE (invalid records kept for audit)
                      ▼
                   SILVER (clean, typed, unique)
                      │  aggregations
                      ▼
                   GOLD: daily_revenue · daily_active_users · player_value
                      │
                      ▼
              Data-quality report + SQL analysis
```

## Data problems injected and how they are handled
| Problem | Handling |
|---|---|
| Missing `player_id` | Sent to quarantine |
| Negative `revenue_usd` | Sent to quarantine |
| Corrupted timestamps (`not-a-date`) | Parsed with `try_to_timestamp`, sent to quarantine |
| Duplicate `event_id` rows | Deduplicated with a window function (`row_number`) |
| Inconsistent `platform` casing (`iOS`, `ios`) | Normalized to lowercase |
| Missing `country` | Filled with `UNKNOWN` |

## Data-quality checks (run at the end of the pipeline)
- No null `player_id` in Silver
- No negative revenue in Silver
- `event_id` is unique in Silver
- `platform` values are normalized
- Row reconciliation: Silver + quarantine ≤ Bronze

The pipeline **fails loudly** (`assert`) if any check fails.

## Results (sample run)
| Layer | Rows |
|---|---|
| Bronze | 500,000 |
| Silver | 488,456 |
| Quarantine | 6,563 |
| Duplicates removed | 4,981 |

## How to run

### On Databricks (Free Edition)
1. Generate the data locally: `python generate_data.py` (standard library only).
2. In Databricks, create a Volume (e.g. `workspace.default.lakehouse`) and upload `data/raw_events.csv`.
3. Import `pipeline.py` as a notebook and set `RAW_PATH` to your Volume path.
4. Run all cells. Tables are saved as Delta tables.

### Locally
```bash
pip install -r requirements.txt   # needs Java 17+
python generate_data.py
python pipeline.py
```

## Tech stack
Python · PySpark · Spark SQL · Delta Lake · Databricks · Git

## Possible next steps
- Schedule the notebook as a Databricks Job
- Add incremental ingestion (Auto Loader)
- Build a dashboard on the Gold tables

## Development notes
Built using AI-assisted development (Claude) for code generation, debugging and documentation, with all logic reviewed and tested by me.

## Screenshots (Databricks Free Edition)
![Catalog](docs/catalog.png)
![Data quality checks](docs/quality-checks.png)
![Analysis](docs/analysis.png)
![Gold table sample](docs/gold-sample.png)
