# Hospital Data Pipeline — Complete Project Documentation

**Mata Kuliah:** Data Engineering — Milestone 5  
**Author:** Yanuar Arifin  
**Dataset:** 55.500 baris data rumah sakit (May 2019 – Aug 2024)  
**Repo Root:** `hospital-pipeline/`

---

## 1. Ringkasan Eksekutif

Pipeline end-to-end yang mengubah **CSV raw 55.500 rows** → **Dimensional Data Warehouse (5 dimensi + 1 fact)** → **4 KPI Mart** → **Dashboard Looker Studio**, diorkestrasi otomatis oleh **Prefect 3** dengan fitur:
- Visual DAG & real-time logging
- Auto-retry & caching per task
- Multimedia Artifacts (video/PDF di UI)
- Deployment scheduling (Cron, Work Pools)
- Error handling & alerting

**Output Utama:**
- `dw.fact_kunjungan`: **54.860 rows** (bersih, 640 rows buang: 534 duplikat + 108 billing negatif)
- 4 KPI Mart tables → CSV di `docs/looker/` untuk Looker Studio
- 16 Data Quality checks otomatis
- Stress test hingga 277k rows (throughput ~46k rows/sec, RAM <100 MB)

---

## 2. Arsitektur & Alur Data

```
CSV (healthcare_dataset.csv, 8 MB)
    │
    ▼
┌─────────────────────────────────────┐
│  PREFECT ORCHESTRATION              │
│  Flow: hospital-data-pipeline       │
│  Tasks:                             │
│  1. Validate Source CSV (circuit    │
│     breaker)                        │
│  2. DB Health Check (PostgreSQL)    │
│  3. Pentaho Staging (Pan)           │
│  4. Pentaho DW Job (Kitchen)        │
│  5. Build KPI Mart (Python/SQL)     │
│  6. Data Quality Gate (16 checks)   │
│  7. Telemetry & Markdown Artifact   │
└─────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────┐
│  DATABASE LAYERS (PostgreSQL 16)    │
│  stg.healthcare_raw      → 55.500   │
│  dw.dim_date             → 1.888    │
│  dw.dim_patient          → 54.944   │
│  dw.dim_condition        → 6        │
│  dw.dim_admission_type   → 3        │
│  dw.dim_insurance        → 5        │
│  dw.fact_kunjungan       → 54.860   │
│  mart.kpi_*              → 4 tables │
└─────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────┐
│  OUTPUT & VISUALISASI               │
│  - docs/looker/*.csv (4 KPI files)  │
│  - Looker Studio Dashboard (live)   │
│  - Prefect UI: Graph, Logs, Artifacts│
└─────────────────────────────────────┘
```

---

## 3. Stack Teknologi

| Layer | Teknologi | Versi | Fungsi |
|-------|-----------|-------|--------|
| **Database** | PostgreSQL | 16 (Neon / Docker) | DW & Mart storage |
| **ETL Heavy** | Pentaho PDI (Pan/Kitchen) | 9.x | Staging → Dimension → Fact |
| **Orchestration** | **Prefect 3** | 3.9.6 | DAG, scheduling, retry, artifacts |
| **Mart & DQ** | Python | 3.12 | pandas, SQLAlchemy, psycopg2 |
| **Data Quality** | Custom SQL + Python | - | 16 checks otomatis |
| **Dashboard** | Looker Studio | - | 4 KPI charts + scorecards |
| **Container** | Docker Compose | - | Local PostgreSQL dev |
| **Config** | .env + python-dotenv | - | Credential management |

---

## 4. Detail ETL (Pentaho)

### File Pentaho (di root project)
| File | Tipe | Fungsi |
|------|------|--------|
| `00_main.kjb` | Job | Orchestrator utama (jalankan 3 transformasi berurutan) |
| `01_load_staging.ktr` | Transform | Load CSV raw → `stg.healthcare_raw` (tanpa transformasi) |
| `02_load_dimensions.ktr` | Transform | SCD Type 1: dedup & populate 5 dimensi via Lookup + Insert/Update |
| `03_load_fact.ktr` | Transform | Join dimension keys, filter billing negatif, hitung `length_of_stay`, insert `dw.fact_kunjungan` |

### Logika Cleansing (di `03_load_fact.ktr`)
- Hapus 108 rows `billing_amount < 0`
- Hapus 534 duplikat (berdasarkan composite key)
- Hitung `length_of_stay` = `discharge_date - admission_date`
- `wait_minutes` → synthetic (dataset asli tidak punya kolom ini)

---

## 5. Prefect Orchestration Detail

### Flow Utama: `hospital-data-pipeline` (`orchestration/hospital_flow.py`)

```python
@flow(name="hospital-data-pipeline")
def hospital_pipeline_flow(
    csv_path: str = DEFAULT_RAW_CSV,
    dry_run: bool = False,
    skip_pentaho: bool = False
):
    1. task_validate_source()      # Circuit breaker: schema, corrupt ratio < 5%
    2. task_check_db_connection()  # SSL, schema stg/dw/mart, latency
    3. task_run_pentaho_staging()  # Pan.bat → 01_load_staging.ktr
    4. task_run_pentaho_dw()       # Kitchen.bat → 00_main.kjb
    5. task_build_mart()           # Python → 4 KPI tables + CSV export
    6. task_run_dq_checks()        # 16 SQL checks → mart.dq_results
    7. task_record_telemetry()     # JSONL log + Markdown Artifact
```

### Task Configuration Highlights
| Task | Retries | Retry Delay | Cache | Artifact |
|------|---------|-------------|-------|----------|
| Validate Source | 2 | 3s | - | - |
| DB Health Check | 3 | 5s | - | - |
| Pentaho Staging | 1 | 5s | - | - |
| Pentaho DW Job | 1 | 5s | - | - |
| Build Mart | 2 | 5s | - | CSV export |
| DQ Gate | 1 | 3s | - | `mart.dq_results` |
| Telemetry | - | - | - | **Markdown Artifact** |

### Deployment & Scheduling
```bash
# Serve dengan cron daily 02:00 WIB
python -m orchestration.hospital_flow --serve

# Deployment CLI
prefect deploy orchestration/hospital_flow.py:hospital_pipeline_flow \
  -n daily-hospital-etl -q default-agent \
  -p '{"dry_run": false}' -t production
```

---

## 6. Data Quality (16 Checks)

File: `dq_checks_pg.py` — menjalankan 16 query SQL, simpan hasil ke `mart.dq_results`.

| # | Check Name | Layer | Expected |
|---|------------|-------|----------|
| 1 | Jumlah baris staging | stg | 55.500 |
| 2 | Jumlah baris fact | dw | 54.860 |
| 3 | Baris dibuang (staging - fact) | dw | 640 |
| 4 | FK kosong di fact | dw | 0 |
| 5 | Orphan FK (fact tanpa dimensi) | dw | 0 |
| 6 | Duplikat di fact | dw | 0 |
| 7 | Billing negatif di fact | dw | 0 |
| 8 | wait_minutes kosong | dw | 0 |
| 9 | wait_minutes di luar rentang tipe admisi | dw | 0 |
| 10 | length_of_stay 1-30 hari | dw | 0 |
| 11 | Tanggal keluar < tanggal masuk | dw | 0 |
| 12 | Total kunjungan mart = fact | mart | match |
| 13 | Total pendapatan mart = fact | mart | match |
| 14 | Rata-rata waktu tunggu mart = fact | mart | match |
| 15 | Okupansi 0-100% | mart | 0 |
| 16 | Billing negatif di staging (raw) | stg | 108 |

**Output:** Tabel `mart.dq_results` (replace each run) + console print PASS/FAIL.

---

## 7. KPI Mart & Dashboard

### 4 Tabel Mart (di schema `mart`)
| Tabel | Dimensi | Ukuran | KPI Utama |
|-------|---------|--------|-----------|
| `kpi_kunjungan_bulanan` | bulan, admission_type, condition | 1.098 rows | Volume kunjungan per bulan/tipe/penyakit |
| `kpi_pendapatan_bulanan` | bulan, insurance_provider | 305 rows | Revenue bulanan per provider |
| `kpi_waktu_tunggu` | bulan, admission_type | 183 rows | Total menit tunggu (weighted avg di dashboard) |
| `kpi_okupansi_harian` | tanggal (PK) | 1.797 rows | Daily census & occupancy % (kapasitas 600 bed) |

### Looker Studio Dashboard
- **Source:** 4 CSV di `docs/looker/` (auto-generated by `build_mart.py`)
- **Charts:** 4 scorecards + 4 time-series charts
- **Validated KPIs:**
  - Total Visits: **54.860**
  - Total Billing: **$1.404.121.599,97**
  - Avg Wait Time: **60,06 min**
  - Avg Occupancy: **77,58%**

---

## 8. Error Handling & Stress Test

### 5 Skenario Fault Injection (di `orchestration/stress_test.py`)
| Skenario | Error Dicatat | Status |
|----------|---------------|--------|
| Source missing | `DataSourceError` | PASS |
| Source empty | `DataSourceError` | PASS |
| Corrupt schema | `DataCorruptionError` | PASS |
| Corrupt rows spike (>5%) | `DataCorruptionError` | PASS |
| DB unreachable | `psycopg2.OperationalError` | PASS |

### Stress Benchmark (3 Skala)
| Rows | CSV Size | Validate (s) | Transform (s) | Total (s) | Throughput | Peak RAM |
|------|----------|--------------|---------------|-----------|------------|----------|
| 55.500 | 8.0 MB | 1.18 | 0.19 | 1.37 | 40.451 rows/s | 19.9 MB |
| 111.000 | 16.0 MB | 1.97 | 0.31 | 2.28 | 48.663 rows/s | 38.1 MB |
| 277.500 | 40.0 MB | 4.96 | 0.98 | 5.94 | 46.709 rows/s | 92.6 MB |

**Report:** `logs/stress_and_error_report.json`

---

## 9. Struktur File Penting

```
hospital-pipeline/
├── .env                      # Credentials (DB_HOST, DB_USER, DB_PASS, etc)
├── .env.example              # Template
├── docker-compose.yml        # Local PostgreSQL
├── requirements.txt          # Python deps
├── README.md                 # Overview & run guide
├── DEMO_SCRIPT.md            # Video demo script (3:45 menit)
├── setup_demo.py             # Script isi Prefect UI untuk demo
│
├── orchestration/
│   ├── hospital_flow.py      # Main Prefect flow (300+ lines)
│   ├── validators.py         # Source CSV validation (circuit breaker)
│   ├── stress_test.py        # Fault injection + benchmark
│   └── validators.py         # Schema & integrity checks
│
├── etl/
│   ├── build_mart.py         # Python → 4 KPI tables + CSV export
│   └── (Pentaho .ktr/.kjb di root)
│
├── docs/
│   ├── looker/               # 4 CSV untuk Looker Studio
│   │   ├── kpi_kunjungan_bulanan.csv
│   │   ├── kpi_pendapatan_bulanan.csv
│   │   ├── kpi_waktu_tunggu.csv
│   │   └── kpi_okupansi_harian.csv
│   └── screenshots/          # (opsional) UI screenshots
│
├── logs/
│   ├── stress_and_error_report.json  # Stress + error test result
│   ├── pipeline_runs.jsonl           # Telemetry per run
│   ├── pdi_staging.log               # Pentaho staging log
│   └── pdi_dw.log                    # Pentaho DW log
│
├── sql/
│   ├── schema.sql            # DDL stg/dw/mart
│   └── *.sql                 # Backup & analysis queries
│
└── data/
    └── raw/
        └── healthcare_dataset.csv  # Source (55.500 rows, 8 MB)
```

---

## 10. Cara Menjalankan (Local Development)

### Prerequisites
- Docker Desktop
- Python 3.10+ (venv)
- Pentaho PDI 9.x (opsional, ada flag `--skip-pentaho`)
- Prefect 3 (`pip install prefect`)

### 1. Setup Environment
```bash
cd hospital-pipeline
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
prefect server start          # Terminal 1: UI di http://127.0.0.1:4200
prefect worker start -p default-agent  # Terminal 2
```

### 2. Konfigurasi Database
```bash
cp .env.example .env
# Edit .env isi:
# DB_HOST=localhost
# DB_PORT=5433
# DB_NAME=hospital_dw
# DB_USER=postgres
# DB_PASS=postgres123
# DB_SSLMODE=prefer
# PENTAHO_HOME=D:\Software\data-integration
# RAW_CSV_PATH=data/raw/healthcare_dataset.csv
```

### 3. Init Database & Run
```bash
# Start PostgreSQL (Docker)
docker compose up -d

# Init schema
docker exec -i hospital-pg psql -U postgres -d hospital_dw < sql/schema.sql

# Opsi A: Dry-run (validasi saja, cepat, tidak perlu Pentaho/DB)
python -m orchestration.hospital_flow --dry-run

# Opsi B: Full run (butuh Pentaho & DB)
python -m orchestration.hospital_flow

# Opsi C: Skip Pentaho, hanya Mart + DQ
python -m orchestration.hospital_flow --skip-pentaho

# Opsi D: Stress test & error handling
python -m orchestration.stress_test
```

### 4. Cek Hasil
- **Prefect UI:** `http://127.0.0.1:4200` → Flow Runs, Graph, Artifacts
- **Database:** Query `mart.dq_results`, `mart.kpi_*`
- **CSV Looker:** `docs/looker/*.csv`
- **Dashboard:** Buka Looker Studio, connect CSV

---

## 11. Catatan Teknis & Known Issues

| Issue | Deskripsi | Solusi |
|-------|-----------|--------|
| **wait_minutes synthetic** | Dataset asli tidak punya kolom wait time | Dibangkitkan sintetis per admission_type di `03_load_fact.ktr` |
| **Kapacitas bed (600)** | Dataset tidak punya data kapasitas | Asumsi konstan 600 bed untuk okupansi |
| **Locale decimal parsing** | Google Sheets baca `60.06` jadi `6,006` (id-ID) | Simpan `total_menit_tunggu` (int) di mart, hitung weighted avg di Looker Studio |
| **First 30 days occupancy** | Census mulai dari 0, artifisial rendah | Exclude 30 hari pertama dari analisis okupansi |
| **Pentaho path Windows** | Backslash di path butuh escape | Gunakan `Path()` di Python, set `PENTAHO_HOME` di .env |

---

## 12. Referensi Cepat (Cheatsheet)

```bash
# Dry-run (cepat, validasi saja)
python -m orchestration.hospital_flow --dry-run

# Full run (butuh Pentaho & DB)
python -m orchestration.hospital_flow

# Skip Pentaho, hanya Mart + DQ
python -m orchestration.hospital_flow --skip-pentaho

# Stress test & error handling suite
python -m orchestration.stress_test

# DQ checks manual
python dq_checks_pg.py

# Build mart manual
python etl/build_mart.py

# Prefect deployment
prefect deploy orchestration/hospital_flow.py:hospital_pipeline_flow \
  -n daily-hospital-etl -q default-agent -t production

# Prefect serve (cron 02:00)
python -m orchestration.hospital_flow --serve
```

---

## 13. Video Demo Reference

File: **`DEMO_SCRIPT.md`** — Script lengkap 3:45 menit:
1. **0:00-0:30** Dashboard Prefect UI (Flow Runs hijau/merah)
2. **0:30-1:15** Visual DAG & Task Logs (klik node extract→transform→load)
3. **1:15-2:00** Error Handling (run merah, retry 2x, traceback)
4. **2:00-2:45** Video Artifact (tab Artifacts, play/download MP4)
5. **2:45-3:30** Deployment & Work Pool (cron, worker, code `@flow`/`@task`)
6. **3:30-3:45** Closing

**Asset Demo:** Jalankan `python setup_demo.py` → isi UI 5 run (2 sukses, 1 video, 1 gagal, 1 deployment).

---

**— End of Documentation —**  
*Generated for Milestone 5 Data Engineering. Semua file siap di `hospital-pipeline/`.*