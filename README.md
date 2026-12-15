# PayFlow Data Platform: Global Fintech Analytics Pipeline

[![CI](https://github.com/DaveYan22/payflow-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/DaveYan22/payflow-data-platform/actions/workflows/ci.yml)

An ELT pipeline that moves core-banking data from MySQL (OLTP) into a ClickHouse warehouse and models it in
bronze, silver and gold layers with dbt. Airflow orchestrates the loads. See `source_data/Data Architecture.jpg`
and `source_data/ERD_core_banking.pdf`.

```
MySQL core_banking_prod ─┐
                         ├─ Airflow (Python + clickhouse-connect) ─► ClickHouse bronze ─► dbt silver ─► dbt gold ─► Superset
country_risk_tiers.xlsx ─┘
```

## Dashboard

The **PayFlow Overview** dashboard in Superset covers transaction volume, net cash flow, risk profiles and FX rates.
See a snapshot: [docs/dashboard/payflow-overview.pdf](docs/dashboard/payflow-overview.pdf).

Full project documentation, including design decisions and the issues met along the way, is in
[docs/payflow_course.md](docs/payflow_course.md), a step-by-step course from setup to dashboard.

## Data lineage

Interactive lineage graph, with every model, column and test: **[dbt docs](https://daveyan22.github.io/payflow-data-platform/)**
(published from `main` by `.github/workflows/docs.yml`; open the graph with the button at the bottom right).

```mermaid
flowchart LR
  subgraph Bronze["Bronze (Airflow)"]
    b_cust[raw_customers]
    b_acc[raw_accounts]
    b_tx[raw_transactions]
    b_evt[raw_app_events]
    b_fx[raw_fx_rates]
    b_risk[risk_tiers]
  end
  subgraph Silver["Silver (dbt)"]
    s_cust_h[customers_history]
    s_cust_c([customers_current])
    s_acc_h[accounts_history]
    s_acc_c([accounts_current])
    s_tx[transactions]
    s_evt[app_events]
    s_fx[fx_rates]
    s_risk[risk_tiers]
  end
  subgraph Gold["Gold (dbt)"]
    g_dc[dim_customers]
    g_da[dim_accounts]
    g_ft[fact_transactions]
    g_fe[fact_app_events]
    g_fb[fact_daily_balances]
  end
  b_cust --> s_cust_h --> s_cust_c
  b_acc --> s_acc_h --> s_acc_c
  b_tx --> s_tx
  b_evt --> s_evt
  b_fx --> s_fx
  b_risk --> s_risk
  s_cust_c --> g_dc
  s_risk --> g_dc
  s_acc_c --> g_da
  s_fx --> g_da
  s_tx --> g_ft
  s_acc_c --> g_ft
  s_fx --> g_ft
  s_evt --> g_fe
  g_ft --> g_fb
  s_acc_h --> g_fb
  s_acc_c --> g_fb
  s_fx --> g_fb
  g_dc & g_da & g_ft & g_fe & s_fx --> superset[[Superset dashboard]]
```

Rounded boxes are views; everything else in silver and gold is a table.

## Layout

| Path | Purpose |
|---|---|
| `docker-compose.yml` | ClickHouse, Airflow (standalone), dbt Core, Superset. MySQL runs on the host (MySQL80 service) |
| `.env.example` | Template for `.env`, which holds every login and password and is never committed |
| `mock_data/generate_mock_data.py` | Creates the `core_banking_prod` schema and loads the initial data set |
| `source_data/data_generator.py` | Adds 3-5% new rows to each MySQL table, dated after the existing ones |
| `source_data/country_risk_tiers.xlsx` | Manually managed reference data: `country_code`, `region`, `compliance_risk_level` |
| `airflow/dags/extract_incremental_loads.py` | Hourly watermark loads: customers, accounts (`updated_at`), transactions, app events (`created_at`) |
| `airflow/dags/generate_daily_data.py` | Daily 01:00 UTC: runs `data_generator.py`, then starts the incremental load |
| `airflow/dags/extract_full_loads.py` | Daily replace loads: FX rates and risk tiers (no change-tracking column) |
| `airflow/plugins/fintech_el.py` | Shared MySQL/ClickHouse connections, bronze DDL and chunked copy |
| `dbt_transform/` | dbt project (ClickHouse adapter): `models/bronze`, `silver`, `gold`, plus `tests/` and `macros/` |
| `superset/build_dashboard.py` | Builds or updates the PayFlow Overview dashboard through the Superset API |
| `docs/` | Project documentation and a PDF snapshot of the dashboard |
| `.github/workflows/ci.yml` | CI on every pull request: Python syntax, Airflow DAG import, `dbt parse`, full `dbt build` on a temporary ClickHouse, secret scan |
| `ci/` | CI scripts: DAG import check, bronze sample data for the `dbt build` job |
| `.github/workflows/docs.yml` | Builds the dbt docs site (lineage graph) and publishes it to GitHub Pages |

## Quick start

```powershell
# 1. Create your own .env from the template and fill in the passwords
copy .env.example .env

# 2. In MySQL, create the database and a read-only login for Airflow (values from .env)
#    CREATE DATABASE core_banking_prod;
#    CREATE USER 'banking_user'@'%' IDENTIFIED BY '<MYSQL_PASSWORD>';
#    GRANT SELECT ON core_banking_prod.* TO 'banking_user'@'%';
#    CREATE USER 'generator_user'@'%' IDENTIFIED BY '<MYSQL_GENERATOR_PASSWORD>';
#    GRANT SELECT, INSERT, UPDATE ON core_banking_prod.* TO 'generator_user'@'%';

# 3. Start the stack: Airflow http://localhost:8080, Superset http://localhost:8088 (logins from .env)
docker compose up -d

# 4. Local Python env for the data generators
py -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# 5. Initial data set, then add 3-5% new rows whenever you want fresh data
python mock_data/generate_mock_data.py
python source_data/data_generator.py

# 6. In Airflow, unpause and trigger extract_incremental_loads and extract_full_loads

# 7. Run dbt against ClickHouse (inside the dbt container). extract_incremental_loads also runs dbt build after each load
docker compose exec dbt dbt debug
docker compose exec dbt dbt build
```

## Load strategy

- **Incremental loads** read the max watermark (`updated_at` or `created_at`) already in bronze and pull only
  newer rows from MySQL, in chunks of 10,000 rows. A changed customer or account lands again as a new version,
  which silver uses for SCD2 history.
- **Replace loads** empty and reload FX rates and risk tiers on every run, because they have no column that
  tracks changes.
- Bronze tables use plain `MergeTree`, tagged with `_batch_id` and `_loaded_at`.
- Timestamps are stored as `DateTime('UTC')`.
- Rows deleted in MySQL stay in bronze: watermark loads cannot see deletes.
