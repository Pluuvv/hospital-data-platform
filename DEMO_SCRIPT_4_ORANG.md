# Script Demo 4 Orang — Hospital Data Pipeline (Milestone 5)

> **Run-of-show ini mengikuti kode aktual di repo:** flow `hospital-data-pipeline` (7 task), Prefect 3.9.6, PostgreSQL 16, Pentaho PDI, Python, dan Looker Studio.
>
> **File lama sudah dihapus.** `DEMO_SCRIPT.md`, `DEMO_CHEATSHEET.md`, dan `setup_demo.py` versi lama memakai nama flow fiktif (`ETL_RSUD_Harian`, `SIMRS`, `Render_Video_Rekap`) yang tidak ada di kode utama, jadi sudah dibuang dari repo. Kalau masih ada salinan di laptop, jangan dipakai. File ini yang dipakai.

> **Update 13 Des 2026 (setelah uji E2E penuh):** ada 4 tambahan penting —
> 1. Runner **wajib** meng-export `$env:PREFECT_API_URL`; tanpa itu run masuk ke temporary server dan **tidak muncul di UI 4200**.
> 2. Tab Flow Runs masih menyimpan 3 run **FAILED** dari 7 Des; urutkan terbaru atau jelaskan itu run uji kegagalan.
> 3. Satu layar, satu pembicara: P1 share → P2 → P3 → P4 → P1. Serahkan remote saat handoff.
> 4. Q&A sekarang punya pembagian penjawab (Bagian 7).

---

## ✅ Verifikasi KTR (Sudah Diperbaiki)

`02_load_dimensions.ktr` dan `03_load_fact.ktr` sebelumnya membaca **`stg.simrs_kunjungan`** (0 baris), sedangkan `01_load_staging.ktr` menulis ke **`stg.healthcare_raw`** (55.500 baris). Per 13 Desember 2026, kelima query di `02`/`03` sudah diubah ke `stg.healthcare_raw`. Cek sekali lagi sebelum demo:

```powershell
Select-String -Path 02_load_dimensions.ktr,03_load_fact.ktr -Pattern "simrs_kunjungan"
```

**Target: tidak ada output.** Kalau masih muncul, jangan jalankan full flow; lihat Plan B di Bagian 8.

**Verifikasi data sebelum rekam:**

```powershell
docker exec hospital-pg psql -U postgres -d hospital_dw -c "SELECT (SELECT count(*) FROM stg.healthcare_raw) AS raw, (SELECT count(*) FROM dw.fact_kunjungan) AS fact;"
```

Target: `raw = 55500`, `fact = 54860`.

> **Kenapa ini penting:** `00_main.kjb` menjalankan `TRUNCATE` ke DW lebih dulu. Kalau sumber yang dibaca kosong, fact ikut kosong dan DQ gagal di tengah demo.

---

## 1. Gambaran Demo

| Item | Keterangan |
|---|---|
| Durasi live | 12–15 menit + Q&A |
| Durasi video | 5 menit (potongan, lihat Bagian 6) |
| Jumlah orang | 4 |
| Output yang dibuktikan | 55.500 raw -> 54.860 fact; 4 mart KPI; 16/16 DQ PASS; 5/5 fault injection PASS; stress 277.500 baris |

### Pembagian peran

| Waktu | Orang | Peran | Fokus | Bukti utama |
|---|---|---|---|---|
| 0:00–2:00 | **P1** | Arsitek / Pembuka | Masalah, dataset, arsitektur, peta repo | Diagram arsitektur + struktur folder |
| 2:00–5:30 | **P2** | Ingestion & Warehouse Engineer | CSV -> staging -> 5 dimensi + 1 fakta | KTR Pentaho + count DB |
| 5:30–8:45 | **P3** | Analytics & Data Quality Engineer | 4 mart KPI, 16 DQ, dashboard | Output `build_mart.py`, `dq_checks_pg.py`, Looker |
| 8:45–12:30 | **P4** | Orchestration & Reliability Engineer | Prefect 7 task, retry, serve, fault injection, stress test | Prefect UI + `stress_and_error_report.json` |
| 12:30–13:00 | **P1** | Penutup | Rangkuman + Q&A | — |

### Aturan main saat tampil

- **Satu layar, satu pembicara.** P1 share screen → P2 ambil alih → P3 → P4 → P1. Saat handoff, serahkan remote/kabel dan ucapkan satu kalimat penyambung.
- **File lama sudah dihapus dari repo.** Kalau masih ada salinan lokal (`DEMO_SCRIPT.md`, `DEMO_CHEATSHEET.md`, `setup_demo.py`), jangan dibuka. Semua yang ditampilkan dari daftar di Bagian 3.
- **Jangan klaim berlebihan:** data ini sintetis, artifact Prefect = Markdown (bukan video), dan tidak ada worker terpisah untuk `--serve`.
- **Kalau ditanya angka yang tidak yakin:** jangan menebak. Bilang "angkanya ada di database, saya tunjukkan" lalu lempar ke pemilik segmen.

---

## 2. Sebelum Demo (T-30 Menit)

### Checklist wajib

- [ ] **Docker Desktop nyala**, lalu jalankan PostgreSQL:
  ```powershell
  docker compose up -d
  docker compose ps
  ```
  Pastikan container `hospital-pg` statusnya `running`/`healthy`.

- [ ] **Schema siap** (khusus database fresh):
  ```powershell
  Get-Content etl\schema.sql -Raw | docker exec -i hospital-pg psql -U postgres -d hospital_dw
  docker exec hospital-pg psql -U postgres -d hospital_dw -c "CREATE SCHEMA IF NOT EXISTS mart;"
  ```
  Jangan jalankan `etl/schema.sql` kalau data lama mau dipertahankan; script itu drop schema `stg` dan `dw`. Schema `mart` wajib ada sebelum `build_mart.py`, karena `to_sql(..., schema="mart")` tidak membuat schema otomatis.
  > Catatan: PowerShell tidak mendukung `<` untuk input redirection; pakai `Get-Content ... | docker exec -i ...` seperti di atas.

- [ ] **Cek mismatch KTR** (harus tidak ada output):
  ```powershell
  Select-String -Path 02_load_dimensions.ktr,03_load_fact.ktr -Pattern "simrs_kunjungan"
  ```
  Kalau masih muncul, lihat Plan B di Bagian 8 sebelum menjalankan full flow.

- [ ] **`.env` sudah benar** untuk DB lokal:
  ```dotenv
  DB_HOST=localhost
  DB_PORT=5433
  DB_NAME=hospital_dw
  DB_USER=postgres
  DB_PASS=postgres123
  DB_SSLMODE=prefer
  PENTAHO_HOME=D:\Software\data-integration
  RAW_CSV_PATH=data/raw/healthcare_dataset.csv
  ```

- [ ] **Virtual env aktif** dan dependency aman:
  ```powershell
  .\.venv\Scripts\Activate.ps1
  python -c "import pandas, prefect, psycopg2, sqlalchemy; print('deps OK')"
  ```

- [ ] **Prefect server jalan** di Terminal 1:
  ```powershell
  .\.venv\Scripts\Activate.ps1
  prefect server start
  ```
  Buka `http://127.0.0.1:4200`.

- [ ] **Terminal 2 diarahkan ke server Prefect**:
  ```powershell
  .\.venv\Scripts\Activate.ps1
  $env:PREFECT_API_URL = "http://127.0.0.1:4200/api"
  ```
  **Wajib.** Tanpa variabel ini, `hospital_flow.py` menjalankan *temporary server* sendiri: flow tetap sukses di terminal, tapi **tidak muncul di UI 4200** (sudah saya buktikan saat uji).

- [ ] **Spoon sudah dibuka** dengan `01_load_staging.ktr`, `02_load_dimensions.ktr`, `03_load_fact.ktr`.
  Tes koneksi `hospital_dw` di Spoon: klik kanan connection -> **Test**. Kalau gagal, password lokal bukan `postgres123`; samakan dulu.

- [ ] **Baseline sudah pernah sukses** (opsional tapi sangat disarankan):
  ```powershell
  python orchestration\hospital_flow.py --dry-run
  python orchestration\hospital_flow.py
  ```
  Tujuannya: saat demo, sudah ada minimal satu flow run hijau di UI dan data mart sudah terisi.

- [ ] **Deployment `--serve` sudah jalan** di Terminal 3 (opsional, untuk menunjukkan tab Deployments):
  ```powershell
  $env:PREFECT_API_URL = "http://127.0.0.1:4200/api"
  python orchestration\hospital_flow.py --serve
  ```
  Biarkan terminal ini hidup. Tidak perlu `prefect worker start`; `--serve` menjalankan flow sendiri.

- [ ] **Browser tabs siap**:
  1. Prefect UI — `http://127.0.0.1:4200` (tab **Flow Runs**)
  2. Looker Studio — `https://datastudio.google.com/reporting/1e04f2d2-1527-4adc-93f4-0ef93bd0f93a/page/tuTAG`
  3. Repo / VS Code

- [ ] **Notifikasi dimatikan**, zoom browser 110–125%, recorder sudah tes 5 detik.

### Jebakan yang harus diketahui sebelum demo

> **Penting:** `02_load_dimensions.ktr` dan `03_load_fact.ktr` masih memakai koneksi **hardcoded** `localhost:5433` / `hospital_dw` / user `postgres` dengan password terenkripsi. Artinya:
> - Untuk demo, **pakai PostgreSQL Docker lokal** dengan password `postgres123`.
> - Kalau `.env` diarahkan ke Neon, Pentaho tetap menulis ke `localhost`; nanti mart/DQ bisa membaca DB yang berbeda. **Jangan campur.**
> - `01_load_staging.ktr` sudah memakai parameter `${DB_*}`.
> - Kalau terpaksa pakai Neon, edit dulu connection `hospital_dw` di Spoon untuk `02` dan `03`, lalu tes.

---

## 3. Peta Cepat: Apa yang Ditunjukkan Tiap Orang

| Orang | Tunjukkan ini | Jangan lupa bilang |
|---|---|---|
| **P1** | Diagram arsitektur, struktur repo, angka 55.500 | "Ini masalah data mentah dan solusi berlapisnya" |
| **P2** | CSV, 3 file KTR, count DB | "640 dibuang = 534 duplikat + 106 negatif tersisa" |
| **P3** | Output mart, 16 DQ PASS, Looker | "Rata-rata tunggu 60,06 menit; okupansi 77,58%" |
| **P4** | Prefect UI, full run, retry, stress test | "5/5 fault injection PASS; ±27–47 ribu baris/detik" |

**Pembagian command (biar tidak rebutan terminal):**

- **P1** — tidak menjalankan command; hanya buka `README.md` dan struktur folder.
- **P2** — hanya query `psql` (count staging/fact/dimensi). Jangan jalankan flow.
- **P3** — `python etl\build_mart.py` dan `python dq_checks_pg.py`.
- **P4** — full flow, `--serve`, dan `python orchestration\stress_test.py`.

---

## 4. Run of Show Lengkap

### P1 — Pembuka & Arsitektur (0:00–2:00)

**Tujuan:** audiens paham masalah, sumber data, dan gambaran besar arsitektur sebelum masuk teknis.

**Yang harus ditunjukkan:**
1. Slide/diagram arsitektur (boleh dari `README.md` atau slide sendiri).
2. Struktur folder repo.
3. Angka sumber: 55.500 baris, 8 MB, Mei 2019–Juni 2024 (admission 2019-05-08 s/d 2024-05-07; discharge terakhir 2024-06-06).

**Diagram yang bisa ditampilkan:**

```text
CSV raw (55.500 baris, 8 MB)
        |
        v
stg.healthcare_raw  (as-is, untuk audit)
        |
        v
dw: 5 dimensi + 1 fact_kunjungan (54.860)
        |
        v
mart: 4 tabel KPI (kunjungan, pendapatan, waktu tunggu, okupansi)
        |
        v
Looker Studio (dashboard)

Prefect 3 mengorkestrasi 7 task:
validasi source -> health check DB -> staging -> DW -> mart -> 16 DQ -> telemetry
```

**Langkah:**
1. Buka `README.md`, tunjuk bagian **Architecture**.
2. Buka struktur folder di VS Code; tunjuk:
   - `data/raw/healthcare_dataset.csv`
   - `01_load_staging.ktr`, `02_load_dimensions.ktr`, `03_load_fact.ktr`
   - `etl/build_mart.py`
   - `dq_checks_pg.py`
   - `orchestration/hospital_flow.py`
   - `docs/looker/*.csv`
3. Sebut tiga masalah data mentah: duplikasi, billing negatif, tidak ada `wait_minutes`/kapasitas bed.
4. Sebut solusi: staging -> star schema -> mart -> dashboard, dengan Prefect sebagai orkestrator.

**Narasi (baca):**
> "Halo, kami kelompok [nomor]. Kami membangun pipeline data end-to-end untuk data kunjungan rumah sakit. Sumbernya satu CSV 8 MB berisi 55.500 baris, periode Mei 2019 sampai Juni 2024. Kalau CSV ini dipakai mentah, ada tiga masalah: duplikasi, tagihan negatif, dan tidak ada atribut waktu tunggu maupun kapasitas tempat tidur. Solusi kami adalah arsitektur berlapis: staging, data warehouse dengan star schema, lalu empat mart KPI untuk Looker Studio. Seluruh alur diorkestrasi oleh Prefect 3. Pembagian demo kami: saya bahas arsitektur, P2 ingestion dan warehouse, P3 mart dan kualitas data, P4 orkestrasi dan ketahanan sistem."

**Handoff:**
> "Sekarang P2 akan menunjukkan bagaimana CSV masuk ke staging dan dibersihkan menjadi fact dan dimensi."

---

### P2 — Ingestion & Warehouse (2:00–5:30)

**Tujuan:** audiens melihat ETL Pentaho dan memahami dari 55.500 menjadi 54.860.

**Yang harus ditunjukkan:**
1. Isi CSV mentah (head + shape).
2. `01_load_staging.ktr` — CSV input -> Select values -> Table output.
3. `02_load_dimensions.ktr` — 5 dimensi, SCD Type 1.
4. `03_load_fact.ktr` — deduplikasi, filter billing negatif, lookup dimensi, calculator, wait_minutes.
5. Count di database.

> **Sebelum run:** jalankan cek cepat `Select-String -Path 02_load_dimensions.ktr,03_load_fact.ktr -Pattern "simrs_kunjungan"`. Target: tidak ada output.

**Langkah:**

1. Tunjukkan CSV:
   ```powershell
   @'
   import pandas as pd
   df = pd.read_csv('data/raw/healthcare_dataset.csv')
   print("Shape:", df.shape)
   print(df.head(3).to_string())
   '@ | .\.venv\Scripts\python -
   ```
   Expected: `(55500, 15)`.

2. Buka `01_load_staging.ktr` di Spoon. Tunjuk:
   - **CSV file input** -> **Select values** -> **Table output**.
   - Klik CSV input, tunjuk parameter `${RAW_CSV_PATH}`.
   - Narasi: "Staging memuat apa adanya, tanpa cleansing, supaya data asli tetap bisa diaudit."

3. Buka `02_load_dimensions.ktr`. Tunjuk:
   - 5 pasang **Table input -> Table output**.
   - Narasi: "Lima dimensi: tanggal, pasien, kondisi, tipe admisi, asuransi. Strategi SCD Type 1; unique index mencegah duplikat saat job dijalankan ulang."

4. Buka `03_load_fact.ktr`. Tunjuk berurutan:
   - **Unique rows (HashSet)** -> membuang 534 duplikat.
   - **Filter rows** -> `billing_amount < 0` -> membuang 106 baris negatif yang tersisa.
   - **4 Lookup** -> mengambil surrogate key pasien, kondisi, tipe admisi, dan asuransi; `admission_date_key`/`discharge_date_key` sudah dibentuk di SQL sumber.
   - **Calculator** -> `length_of_stay = discharge_date - admission_date`.
   - **Table input / SQL** -> `wait_minutes` sintetis per tipe admisi:
     - Emergency: 5–40 menit
     - Urgent: 15–90 menit
     - Elective: 30–180 menit
   - **Table output** -> `dw.fact_kunjungan`.

5. Tunjukkan count DB (bisa setelah baseline atau setelah P4 menjalankan full flow):
   ```powershell
   docker exec hospital-pg psql -U postgres -d hospital_dw -c "SELECT (SELECT count(*) FROM stg.healthcare_raw) AS raw, (SELECT count(*) FROM dw.fact_kunjungan) AS fact;"
   ```
   ```powershell
   docker exec hospital-pg psql -U postgres -d hospital_dw -c "SELECT 'dim_date' AS tabel, count(*) FROM dw.dim_date UNION ALL SELECT 'dim_patient', count(*) FROM dw.dim_patient UNION ALL SELECT 'dim_condition', count(*) FROM dw.dim_condition UNION ALL SELECT 'dim_admission_type', count(*) FROM dw.dim_admission_type UNION ALL SELECT 'dim_insurance', count(*) FROM dw.dim_insurance;"
   ```
   Expected:
   - raw **55.500**, fact **54.860**
   - dim_date **1.888**, dim_patient **54.944**, dim_condition **6**, dim_admission_type **3**, dim_insurance **5**

6. Tunjukkan audit trail (opsional):
   - `docs/rejected_billing_negatif.csv` — bukti baris negatif yang dibuang.

**Narasi (baca):**
> "Saya masuk ke lapisan ingestion dan warehouse. Sumbernya 55.500 baris dan 15 kolom. Di Pentaho, `01_load_staging` memuat data apa adanya ke `stg.healthcare_raw`; ini penting untuk audit dan rekonsiliasi. Setelah itu `02_load_dimensions` mengisi lima dimensi dengan SCD Type 1. Terakhir `03_load_fact` melakukan deduplikasi, membuang tagihan negatif, menghitung `length_of_stay`, dan membangkitkan `wait_minutes` sintetis per tipe admisi. Hasil akhirnya 54.860 baris fakta. Dari 55.500, yang dibuang 640 baris: 534 duplikat dan 106 tagihan negatif yang tersisa. Di data mentah ada 108 tagihan negatif, tetapi 2 di antaranya juga termasuk duplikat. Jadi matematikanya konsisten."

**Handoff:**
> "Data warehouse sudah bersih. Sekarang P3 akan mengubahnya menjadi empat mart KPI dan menjalankan 16 pemeriksaan kualitas data."

---

### P3 — Mart KPI, DQ, dan Dashboard (5:30–8:45)

**Tujuan:** audiens melihat data warehouse menjadi KPI siap pakai dan tervalidasi.

**Yang harus ditunjukkan:**
1. `etl/build_mart.py` (sekilas kode) dan outputnya.
2. Empat CSV di `docs/looker/`.
3. `dq_checks_pg.py` — 16/16 PASS.
4. Looker Studio — 4 scorecard + 4 grafik.

**Langkah:**

1. Buka `etl/build_mart.py` sebentar. Tunjuk:
   - Satu query join `fact_kunjungan` + dimensi tanggal masuk/keluar, kondisi, tipe admisi, dan asuransi.
   - `groupby` untuk 4 mart.
   - `total_menit_tunggu` disimpan sebagai integer; average dihitung di Looker.
   - `to_csv("docs/looker/...")`.

2. Jalankan:
   ```powershell
   .\.venv\Scripts\python etl\build_mart.py
   ```
   Expected output:
   ```text
   Baris dibaca dari dw: 54860
   mart.kpi_kunjungan_bulanan -> 1098 baris
   mart.kpi_pendapatan_bulanan -> 305 baris
   mart.kpi_waktu_tunggu -> 183 baris
   mart.kpi_okupansi_harian -> 1797 baris
   rata-rata waktu tunggu berbobot: 60.06
   ```

3. Tunjukkan CSV:
   ```powershell
   Get-ChildItem docs\looker\*.csv | Select-Object Name,Length
   ```

4. Jalankan DQ:
   ```powershell
   .\.venv\Scripts\python dq_checks_pg.py
   ```
   Expected: **16 checks; 16 PASS; 0 FAIL**.

5. Tunjukkan tabel hasil:
   ```powershell
   docker exec hospital-pg psql -U postgres -d hospital_dw -c "SELECT status, count(*) FROM mart.dq_results GROUP BY status;"
   ```
   ```powershell
   docker exec hospital-pg psql -U postgres -d hospital_dw -c "SELECT check_name, expected, actual, status FROM mart.dq_results ORDER BY check_name;"
   ```

6. Buka Looker Studio. Tunjuk:
   - **4 scorecard**: total kunjungan **54.860**; pendapatan **$1.404.121.599,97**; rata-rata tunggu **60,06 menit**; okupansi **77,58%**.
   - **4 grafik deret waktu**: kunjungan bulanan, pendapatan bulanan, waktu tunggu, okupansi harian.
   - Filter/periode jika ada.

**Narasi (baca):**
> "Setelah warehouse bersih, saya membangun empat mart KPI dengan Python. `build_mart.py` membaca fact dan dimensi tanggal, kondisi, tipe admisi, serta asuransi, lalu melakukan agregasi ke empat tabel: kunjungan bulanan, pendapatan bulanan, waktu tunggu, dan okupansi harian. Hasilnya 1.098, 305, 183, dan 1.797 baris. CSV-nya diekspor ke `docs/looker` untuk Looker Studio. Setelah itu saya jalankan 16 pemeriksaan kualitas data: jumlah baris, foreign key, duplikat, billing negatif, rentang `wait_minutes`, `length_of_stay`, rekonsiliasi mart versus fact, dan okupansi 0 sampai 100 persen. Semuanya PASS. Di dashboard terlihat empat KPI utama: 54.860 kunjungan, pendapatan 1,404 miliar dolar, rata-rata tunggu 60,06 menit, dan okupansi 77,58 persen."

**Catatan yang harus disebut (jujur):**
- `wait_minutes` **sintetis** karena dataset tidak punya waktu tunggu aktual.
- Kapasitas **600 bed adalah asumsi**.
- Okupansi **mengecualikan 30 hari pertama** karena sensus dimulai dari nol.
- Ada bug locale `60.06` dibaca `6,006` di Sheets; solusinya menyimpan `total_menit_tunggu` integer dan menghitung weighted average di Looker.

**Handoff:**
> "Semua komponen sudah terbukti. Sekarang P4 akan menunjukkan orkestrasi end-to-end, retry, jadwal, dan pengujian ketahanan."

---

### P4 — Orkestrasi & Ketahanan (8:45–12:30)

**Tujuan:** audiens melihat seluruh pipeline berjalan otomatis, bisa dipantau, dan tahan gangguan.

**Yang harus ditunjukkan:**
1. Prefect UI — Flow Runs, Graph, Logs, Artifacts.
2. Full flow live (7 task).
3. Retry & fail-fast.
4. `--serve` + cron.
5. Fault injection 5/5 PASS.
6. Stress benchmark 277.500 baris.

**Langkah:**

1. Buka Prefect UI `http://127.0.0.1:4200`, tab **Flow Runs**. Tunjukkan run baseline yang sudah hijau.
   - Kalau terlihat 3 run **FAILED** tanggal 7 Des, jangan panik: itu run uji kegagalan. Urutkan **Start Time terbaru** atau filter state `Completed`, lalu tunjuk run hijau hari ini.
   - Kalau run baru tidak muncul: cek `$env:PREFECT_API_URL` di terminal runner; tanpa itu run masuk temporary server dan tidak terdaftar di UI.

2. Jalankan full E2E live:
   ```powershell
   .\.venv\Scripts\python orchestration\hospital_flow.py
   ```
   > **Cold start:** run pertama bisa 30–60 detik lebih lama karena JVM/Pentaho baru dinyalakan. Jangan panik dan jangan hentikan; lihat log staging di terminal. Setelah pernah jalan sekali, run berikutnya ±30 detik.
   
   Sambil berjalan, pindah ke UI dan klik run baru. Tunjukkan:
   - **Graph**: 7 task berurutan:
     1. Pre-flight Source CSV Validation
     2. Database Health Check
     3. Pentaho Load Staging (Pan)
     4. Pentaho Load DW Job (Kitchen)
     5. Build KPI Mart & Looker CSVs
     6. Data Quality Gate (16 Checks)
     7. Record Pipeline Telemetry
   - **Logs** per task: `Source CSV valid: 55500 rows`, `DB connected`, `Staging selesai`, `DW Job selesai`, `Mart selesai`, `Semua 16 DQ checks PASS`.
   - **Retries**: klik task Validate Source -> tunjukkan `retries=2`; DB Health Check `retries=3`.
   - **Artifacts**: `hospital-pipeline-summary` (Markdown ringkasan run).

3. Tunjukkan telemetry:
   ```powershell
   Get-Content logs\pipeline_runs.jsonl -Tail 1
   ```

4. Tunjukkan jadwal produksi:
   - Kalau Terminal 3 sudah menjalankan `--serve`, buka tab **Deployments** -> `daily-hospital-etl`, cron `0 2 * * *`.
   - Jelaskan: "`--serve` membuat deployment dan menjalankan flow sendiri; tidak perlu worker terpisah. Worker hanya dipakai kalau memakai `prefect deploy`/work pool."
   - Catatan: cron `0 2 * * *` mengikuti timezone Prefect; kalau mau pasti WIB, set timezone `Asia/Jakarta`.

5. Jalankan fault injection + stress test:
   ```powershell
   .\.venv\Scripts\python orchestration\stress_test.py
   ```
   Expected:
   - 5 skenario PASS: source missing, source empty, corrupt schema, corrupt rows >5%, DB unreachable.
   - Benchmark (angka bervariasi tergantung beban mesin; ini contoh dari run 13 Des 2026):
     | Rows | Total | Throughput | Peak RAM |
     |---:|---:|---:|---:|
     | 55.500 | ±1,4–2,2 s | ±25–40 rb rows/s | ±19,9 MB |
     | 111.000 | ±2,3–4,2 s | ±26–49 rb rows/s | ±38,1 MB |
     | 277.500 | ±6,0–10,0 s | ±27–47 rb rows/s | ±92,5 MB |

6. Buka `logs/stress_and_error_report.json` untuk bukti JSON.

**Narasi (baca):**
> "Terakhir, orkestrasi dan ketahanan. Semua langkah tadi dibungkus dalam satu flow Prefect bernama `hospital-data-pipeline` dengan tujuh task: validasi source, health check database, staging, data warehouse, mart, DQ gate, dan telemetry. Saya jalankan end-to-end sekarang. Kalau source corrupt atau database mati, flow berhenti sebelum menyentuh warehouse; task juga punya retry untuk gangguan sementara. Setelah run, Prefect menampilkan graph, log per task, durasi, dan artifact ringkasan. Untuk jadwal produksi, flow bisa di-serve dengan cron harian jam 2. Terakhir, saya jalankan fault injection dan stress test: lima skenario gangguan semuanya PASS, dan pada 277.500 baris throughput-nya sekitar 27 sampai 47 ribu baris per detik dengan peak RAM sekitar 92 MB. Artinya pipeline tidak hanya jalan, tapi juga terpantau dan teruji."

**Jangan salah klaim:**
- Flow aktual membuat artifact **Markdown** `hospital-pipeline-summary`, **bukan artifact video**. Video demo adalah deliverable terpisah.
- `00_main.kjb` menjalankan **02 dan 03**; staging dijalankan terpisah oleh Prefect via `Pan.bat`.
- Stress benchmark mengukur **validasi + agregasi mart in-memory**, bukan full Pentaho-to-DB ETL. Sebut ini kalau ditanya detail.

---

### P1 — Penutup (12:30–13:00)

**Narasi (baca):**
> "Jadi rangkumannya: pipeline kami mengubah 55.500 baris CSV mentah menjadi 54.860 baris fakta yang bersih, lima dimensi, dan empat mart KPI yang tervalidasi 16 pemeriksaan kualitas data. Seluruh proses dijalankan otomatis oleh Prefect, dengan retry, log terpusat, artifact, dan jadwal harian. Pengujian menunjukkan lima dari lima skenario gangguan tertangani, dan stress test sampai 277.500 baris tetap stabil. Terima kasih, kami siap menerima pertanyaan."

---

## 5. Angka Penting (Hafalkan)

| Metrik | Nilai |
|---|---|
| Raw / staging | 55.500 baris, 8 MB |
| Fact | 54.860 baris |
| Dibuang | 640 = 534 duplikat + 106 negatif tersisa |
| Negatif di raw | 108 (2 overlap dengan duplikat) |
| Dimensi | date 1.888; patient 54.944; condition 6; admission_type 3; insurance 5 |
| Mart | 1.098 / 305 / 183 / 1.797 baris |
| KPI | 54.860 kunjungan; $1.404.121.599,97; 60,06 menit; 77,58% |
| DQ | 16/16 PASS |
| Fault injection | 5/5 PASS |
| Stress | 277.500 baris; ±6–10 s; ±27–47 rb rows/s; ±92,5 MB |

---

## 6. Potongan Video 5 Menit (Kalau Harus Rekam)

| Waktu | Orang | Yang direkam | Fokus |
|---|---|---|---|
| 0:00–0:35 | P1 | Diagram arsitektur + angka 55.500 | Masalah & solusi |
| 0:35–1:35 | P2 | CSV + `03_load_fact.ktr` + count DB | 640 dibuang, 54.860 fact |
| 1:35–2:40 | P3 | `build_mart.py` + 16 DQ PASS + Looker | 4 KPI utama |
| 2:40–4:30 | P4 | Prefect full run + fault injection + stress | Otomatisasi & ketahanan |
| 4:30–5:00 | P1 | Rangkuman + terima kasih | Closing |

**Tips rekam:** satu orang satu segmen, cut antar segmen. Tidak perlu merekam full run dari nol; cukup tunjukkan run yang sedang berjalan + hasil akhir. Kalau waktu mepet, pakai `--skip-pentaho` untuk segmen mart/DQ, lalu jelaskan staging/DW dari rekaman terpisah.

> **Cara teknis merekam, setting OBS, shot list detail, dan cara upload Google Drive: lihat `VIDEO_DEMO_GUIDE.md`.**

---

## 7. Q&A Cheat Sheet

**Pembagian penjawab:** P1 = arsitektur, alasan desain, dataset; P2 = Pentaho, staging, dimensi/fakta, angka 640; P3 = mart, DQ, dashboard, asumsi 600 bed; P4 = Prefect, retry, cron/`--serve`, stress test. Kalau pertanyaan campuran, pemilik segmen terakhir yang menjawab, baru ditambah pemilik lain.

| Pertanyaan | Jawaban singkat |
|---|---|
| "Kenapa 55.500 jadi 54.860?" | 640 dibuang: 534 duplikat + 106 billing negatif tersisa. Di raw ada 108 negatif, 2 overlap dengan duplikat. |
| "Kenapa `dim_patient` 54.944, lebih besar dari fact?" | Dimensi dimuat sebelum filter fact; pasien dari baris duplikat/negatif tetap ada di dimensi. Fact hanya 54.860 transaksi bersih. |
| "Kenapa `wait_minutes` ada padahal dataset tidak punya?" | Dibangkitkan sintetis per tipe admisi di `03_load_fact.ktr`; tujuannya menguji logika analisis antrean. |
| "Kenapa okupansi 77,58%?" | Sensus harian kumulatif (masuk - keluar) dibagi asumsi 600 bed; 30 hari pertama dikecualikan karena sensus mulai dari nol. |
| "Kenapa pakai Pentaho dan Python?" | Pentaho untuk ETL berat (join, dedup, SCD); Python untuk agregasi mart, DQ, dan export CSV. |
| "Kenapa Prefect, bukan Airflow?" | Prefect 3 Python-native (`@flow`/`@task`), UI modern, artifact native, setup lokal cepat. |
| "Apakah pakai worker?" | Tidak untuk demo ini. `--serve` menjalankan flow sendiri. Worker/work pool dipakai kalau memakai `prefect deploy`. |
| "Cron-nya jam 2 WIB?" | Kodenya `0 2 * * *`; timezone mengikuti konfigurasi Prefect. Untuk memastikan WIB, set `Asia/Jakarta`. |
| "Data ini real?" | Dataset publik sintetis; tidak ada data pasien nyata. |
| "Kalau data 1 juta baris?" | Pentaho/Postgres masih sanggup; Python bisa naik ke Polars/DuckDB/Spark; Prefect bisa scale via worker/infra. |
| "Di mana output dashboard?" | `docs/looker/*.csv` -> Looker Studio. Link ada di `README.md`. |
| "Apa itu `--skip-pentaho`?" | Menjalankan mart + DQ saja, mengasumsikan DW sudah terisi. Berguna saat demo cepat. |

---

## 8. Plan B / Troubleshooting

| Masalah | Solusi cepat |
|---|---|
| Docker/DB mati | Buka Docker Desktop -> `docker compose up -d` -> cek `docker compose ps`. |
| Koneksi Spoon gagal | Pastikan password `postgres123`; tes connection `hospital_dw` di Spoon. |
| Fact jadi 0 setelah full run | Cek `Select-String -Path 02_load_dimensions.ktr,03_load_fact.ktr -Pattern "simrs_kunjungan"`. Kalau ada output, ubah ke `stg.healthcare_raw`, lalu restore data dari `dump.sql` sebelum demo ulang. |
| `02`/`03` gagal di Neon | Keduanya hardcoded `localhost:5433`; edit connection di Spoon atau pakai Docker lokal. |
| Prefect UI kosong | Pastikan `prefect server start` jalan dan `$env:PREFECT_API_URL` sudah di-set. |
| Flow gagal di DQ | Jangan sembunyikan; buka `mart.dq_results`, tunjukkan check yang FAIL, jelaskan fail-fast. |
| Looker tidak bisa dibuka | Tampilkan `docs/screenshots/dashboard_overview.png`. |
| Waktu habis | Jalankan `--skip-pentaho`, lewati stress test live, tunjukkan JSON hasil yang sudah ada. |
| Pentaho path error | Cek `PENTAHO_HOME`; buka Spoon dan betulkan path KTR/KJB. |
| Pan/Kitchen gagal saat live | Jangan mengulang terus. Buka `logs/pdi_staging.log` / `logs/pdi_dw.log`, sebut penyebabnya, lalu lanjut dengan `--skip-pentaho` dan tampilkan data baseline yang sudah ada. |
| Run baru tidak muncul di UI | `$env:PREFECT_API_URL` belum di-set di terminal runner; set lalu jalankan ulang. |

---

## 9. Cue Card (Cetak / Buka di HP)

| P1 | P2 | P3 | P4 |
|---|---|---|---|
| Salam + 4 peran | CSV 55.500 x 15 | `build_mart.py` | Prefect UI |
| 3 masalah data | `01` staging as-is | 1.098/305/183/1.797 | 7 task graph |
| Arsitektur 4 lapis | `02` 5 dimensi SCD1 | 16/16 DQ PASS | Logs + retry |
| 55.500 -> 54.860 | `03` dedup + filter + lookup | 4 KPI Looker | `--serve` cron |
| Handoff ke P2 | 640 = 534 + 106 | Caveat: wait sintetis, 600 bed | 5/5 fault + ±27–47 rb rows/s |

---

## 10. Command Cheat Sheet (Copy-Paste)

```powershell
# ---------- T1: Prefect server ----------
.\.venv\Scripts\Activate.ps1
prefect server start

# ---------- T2: runner / demo ----------
.\.venv\Scripts\Activate.ps1
$env:PREFECT_API_URL = "http://127.0.0.1:4200/api"

docker compose up -d
docker compose ps

# validasi awal (tidak mengubah data)
python orchestration\hospital_flow.py --dry-run

# full E2E live
python orchestration\hospital_flow.py

# alternatif cepat: mart + DQ saja
python orchestration\hospital_flow.py --skip-pentaho

# mart + DQ manual
python etl\build_mart.py
python dq_checks_pg.py

# fault injection + stress benchmark
python orchestration\stress_test.py

# telemetry
Get-Content logs\pipeline_runs.jsonl -Tail 1

# ---------- T3: deployment / cron (opsional) ----------
.\.venv\Scripts\Activate.ps1
$env:PREFECT_API_URL = "http://127.0.0.1:4200/api"
python orchestration\hospital_flow.py --serve
```

**Query DB untuk demo:**

```powershell
# count utama
docker exec hospital-pg psql -U postgres -d hospital_dw -c "SELECT (SELECT count(*) FROM stg.healthcare_raw) AS raw, (SELECT count(*) FROM dw.fact_kunjungan) AS fact;"

# count dimensi
docker exec hospital-pg psql -U postgres -d hospital_dw -c "SELECT 'dim_date' AS tabel, count(*) FROM dw.dim_date UNION ALL SELECT 'dim_patient', count(*) FROM dw.dim_patient UNION ALL SELECT 'dim_condition', count(*) FROM dw.dim_condition UNION ALL SELECT 'dim_admission_type', count(*) FROM dw.dim_admission_type UNION ALL SELECT 'dim_insurance', count(*) FROM dw.dim_insurance;"

# hasil DQ
docker exec hospital-pg psql -U postgres -d hospital_dw -c "SELECT status, count(*) FROM mart.dq_results GROUP BY status;"
docker exec hospital-pg psql -U postgres -d hospital_dw -c "SELECT check_name, expected, actual, status FROM mart.dq_results ORDER BY check_name;"
```

---

**Status:** siap dipakai. Fokus demo bukan menghafal semua angka, tapi menunjukkan alur: **source -> staging -> warehouse -> mart -> dashboard -> orchestration -> reliability**.
