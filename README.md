# Hospital Data Pipeline

End-to-end ETL pipeline that transforms raw hospital admission records into a dimensional data warehouse and KPI data marts for operational analytics.

---

## Architecture

```
CSV (raw)
  └─► stg.healthcare_raw          Staging — load as-is
        └─► dw.dim_*              Dimensions (date, patient, condition,
            dw.fact_kunjungan       admission type, insurance)
              └─► mart.kpi_*      Aggregated KPI tables
```

**Stack:** PostgreSQL 16 · Pentaho PDI · Python (pandas, SQLAlchemy) · Docker · Looker Studio · **Prefect 3 (Orchestration)**

See [docs/database-inventory.md](docs/database-inventory.md) for the database, schema, table, column, row-count, and sample-row inventory.

---

## Prefect Orchestration

Pipeline diorkestrasi oleh **Prefect 3** melalui `orchestration/hospital_flow.py`:

- **Graph view** 7 task berurutan di UI
- **Auto-retry** per task: validasi source 2x, DB health 3x, staging/DW 1x, mart 2x, DQ 1x
- **Artifact** Markdown `hospital-pipeline-summary` berisi ringkasan tiap run
- **Scheduling** harian `0 2 * * *` lewat `flow.serve(name="daily-hospital-etl")`
- **Fail-fast**: source tidak valid atau DB mati menghentikan flow sebelum menyentuh warehouse

### Flow Utama

Flow: `hospital-data-pipeline`

| # | Task | Fungsi |
|---|---|---|
| 1 | Pre-flight Source CSV Validation | cek file, schema, baris corrupt, billing negatif |
| 2 | Database Health Check | tes koneksi + schema |
| 3 | Pentaho Load Staging (Pan) | jalankan `01_load_staging.ktr` |
| 4 | Pentaho Load DW Job (Kitchen) | jalankan `00_main.kjb` (transformasi `02` + `03`) |
| 5 | Build KPI Mart & Looker CSVs | jalankan `etl/build_mart.py` |
| 6 | Data Quality Gate (16 Checks) | jalankan `dq_checks_pg.py` |
| 7 | Record Pipeline Telemetry | tulis `logs/pipeline_runs.jsonl` |

---

## ETL Flow (Pentaho)

The pipeline is orchestrated by a single PDI job (`00_main.kjb`) that runs **two** transformations in sequence (`02_load_dimensions` → `03_load_fact`). Staging (`01_load_staging.ktr`) is run separately by Prefect via `Pan.bat` before the job starts.

### `00_main.kjb`
![PDI Main Job](docs/screenshots/pdi_00_main_job.png)

### `01_load_staging.ktr` — Raw load
Reads `healthcare_dataset.csv` and loads all 55,500 rows into `stg.healthcare_raw` without transformation. Dirty data is preserved for auditability.

![PDI Load Staging](docs/screenshots/pdi_01_load_staging.png)

### `02_load_dimensions.ktr` — Dimension population
Deduplicates records (534 excess copies removed) and populates five dimension tables using Lookup + Insert/Update steps (SCD Type 1). Dimension loads are re-runnable — duplicate keys are prevented at the DB level via unique indexes.

![PDI Load Dimensions](docs/screenshots/pdi_02_load_dimensions.png)

### `03_load_fact.ktr` — Fact load
Joins all dimension keys, removes the 106 negative-billing rows that remain after deduplication, computes `length_of_stay`, and inserts into `fact_kunjungan`. Net result: 55,500 → 54,860 rows (640 removed: 534 duplicates + 108 negative billing − 2 that overlap).

![PDI Load Fact](docs/screenshots/pdi_03_load_fact.png)

---

## Schema

```sql
-- Dimensions
dw.dim_date            (date_key, full_date, year, quarter, month, ...)
dw.dim_patient         (patient_key, name, age, gender, blood_type)
dw.dim_condition       (condition_key, medical_condition)
dw.dim_admission_type  (admission_type_key, admission_type)
dw.dim_insurance       (insurance_key, insurance_provider)

-- Fact
dw.fact_kunjungan      (admission_id, patient_key, admission_date_key,
                         discharge_date_key, condition_key, admission_type_key,
                         insurance_key, length_of_stay, wait_minutes, billing_amount, ...)

-- Mart (built by etl/build_mart.py)
mart.kpi_kunjungan_bulanan    -- visits by month / type / condition
mart.kpi_pendapatan_bulanan   -- revenue by month / insurance provider
mart.kpi_waktu_tunggu         -- wait time aggregates by month / type
mart.kpi_okupansi_harian      -- daily bed occupancy
```

---

## Data Summary

| Layer | Table | Rows |
|---|---|---|
| Staging | `stg.healthcare_raw` | 55,500 |
| DW | `dw.fact_kunjungan` | 54,860 |
| DW | `dw.dim_patient` | 54,944 |
| DW | `dw.dim_date` | 1,888 |
| DW | `dw.dim_condition` | 6 |
| DW | `dw.dim_admission_type` | 3 |
| DW | `dw.dim_insurance` | 5 |
| Mart | `kpi_kunjungan_bulanan` | 1,098 |
| Mart | `kpi_pendapatan_bulanan` | 305 |
| Mart | `kpi_waktu_tunggu` | 183 |
| Mart | `kpi_okupansi_harian` | 1,797 |

**Period:** May 2019 – Aug 2024  
**Removed:** 640 rows total — 534 duplicates + 108 negative billing − 2 overlap (55,500 → 54,860)  
**Total billing:** $1,404,121,599.97  
**Avg wait time:** 60.06 min · **Avg bed occupancy:** 77.58% (assumed capacity: 600 beds)

> `dim_patient` (54,944) > `fact_kunjungan` (54,860) because dimensions are populated from staging before the fact-load filter runs.

---

## Validation

All four headline KPIs were reconciled directly against the database after pipeline completion:

| KPI | Dashboard | DB Query | Match |
|---|---|---|---|
| Total visits | 54,860 | `SELECT COUNT(*) FROM dw.fact_kunjungan` | ✓ |
| Total billing | $1,404,121,599.97 | `SELECT ROUND(SUM(billing_amount)::numeric,2)` | ✓ |
| Avg wait time | 60.06 min | `SELECT ROUND(AVG(wait_minutes)::numeric,2)` | ✓ |
| Avg occupancy | 77.58% | `SELECT ROUND(AVG(okupansi_pct)::numeric,2) FROM mart.kpi_okupansi_harian` | ✓ |

**Known issue — locale decimal parsing:** Google Sheets parsed `60.06` as `6,006` under an `id-ID` locale, producing an incorrect weighted average of 53.72 in an early version. Fixed by storing `total_menit_tunggu` (integer) in the mart and computing the weighted average inside Looker Studio instead of in Sheets.

---

## Dashboard

> Live: [Looker Studio](https://datastudio.google.com/reporting/1e04f2d2-1527-4adc-93f4-0ef93bd0f93a/page/tuTAG)

![Dashboard Overview](docs/screenshots/dashboard_overview.png)

---

## Running Locally

**Prerequisites:** Docker Desktop, Python 3.10+, Pentaho Spoon 9.x

For the full Windows setup, including the Pentaho path adjustments, see [docs/database-setup.md](docs/database-setup.md).

```powershell
# 1. Start database (local dev only — credentials below are not for production)
docker compose up -d

# 2. Init schema (schema mart wajib ada sebelum build_mart.py)
Get-Content etl/schema.sql -Raw | docker exec -i hospital-pg psql -U postgres -d hospital_dw
docker exec hospital-pg psql -U postgres -d hospital_dw -c "CREATE SCHEMA IF NOT EXISTS mart;"

# 3. Run the full pipeline with Prefect (staging -> DW -> mart -> DQ -> telemetry)
#    Terminal 1:
prefect server start
#    Terminal 2:
$env:PREFECT_API_URL = "http://127.0.0.1:4200/api"
python orchestration/hospital_flow.py
#    Manual alternative: run 01_load_staging.ktr with Pan, then 00_main.kjb with Kitchen.

# 4. Build KPI mart manually (optional; already done by the Prefect flow)
pip install -r requirements.txt
python etl/build_mart.py

# 5. Configure and run data quality checks (Python reads settings from .env)
Copy-Item .env.example .env
# Edit .env with the database credentials. Use an account that can read stg/dw
# and create/replace mart.dq_results; do not use the dashboard's u_manajemen account.
python dq_checks_pg.py
# Or run the SQL script with psql (it will prompt for a password if needed):
psql -h localhost -p 5433 -U postgres -d hospital_dw -f dq_checks_pg.sql
```

Database: `localhost:5433` · user `postgres` · password `postgres123` · db `hospital_dw`

The SQL and Python runners use the same 16 checks and replace the previous snapshot in `mart.dq_results`. They do not update or delete records in `stg` or `dw`, and return a non-zero exit status if any check fails. The fixed row-count targets and synthetic `wait_minutes` ranges are specific to this project dataset.

For Neon, set the connection values in `.env` and use `DB_SSLMODE=require`. Note: `02_load_dimensions.ktr` and `03_load_fact.ktr` currently store their own hardcoded `localhost:5433` connection, so update the `hospital_dw` connection in Spoon first or run the demo against the local Docker database.

---

## Notes

- `wait_minutes` is synthetically generated — the source dataset has no wait time field.
- Bed capacity (600) is assumed; the dataset does not include real capacity data.
- Occupancy is computed as cumulative daily census: Σ admissions − Σ discharges. The first 30 days of data are excluded because the census starts from zero and is artificially low before the first discharges occur.

---

## Author

Yanuar Arifin — Data Engineering
