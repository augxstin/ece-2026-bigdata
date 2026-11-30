# ece-2026-bigdata

Big Data labs repository (ECE 2026), done on Onyxia with the `vscode-pyspark` service (Spark 4.1.1).
Bucket: `user-a-polette-ece`.

## Dataset generator (uv)

```bash
uv run dataset-users -o csv > users.csv
uv run dataset-orders -o csv > orders.csv
uv run orders-report -p cookie
```

## Labs

| Lab | Location | Result |
| --- | --- | --- |
| S3 | `job-upload-bronze.yaml` | `bronze/users.csv` and `bronze/orders.csv` uploaded by a Kubernetes Job |
| DuckDB | `src/ece_2026_bigdata/orders_report.py` | monthly report with the DuckDB Python API |
| dbt | `lab_medallion/` | silver models `stg_users`, `stg_orders`, generic and singular tests |
| Spark DataFrames | `warehouse/silver/*/metadata` | Iceberg tables `lab.silver.users` (50) and `lab.silver.orders` (2829) |
| Polaris | `polaris/deployment`, `warehouse/silver/*/metadata` | `orders` registered, `users` created by `dev` with a `country` column, `analyst` writes denied |
| Trino | `trino/deployment`, `lab_trino_*.py`, `lab_trino/gold` | gold tables and star schema: `fact_orders` 2829 rows, 8615 units |
| Hop | `lab_hop/` | Hop Web on Kubernetes, `silver-users` (50 users, 44 with a city) and `silver-orders` (2829 orders) |

## Notes

- The bronze `orders.csv` holds 2829 orders, not 5000 as in the statement: every engine (dbt, Spark, Trino, Hop) gives 2829 orders and 8615 units.
- The namespace quota (1 Gi of memory requests) does not fit Polaris, Trino and Hop at the same time: Trino was removed and Polaris scaled down before deploying Hop.
- Only Iceberg metadata is committed, never the data files.
