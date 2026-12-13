# Panduan Rekam Video Demo 5 Menit — Hospital Data Pipeline

> Ini **deliverable terpisah**. Artifact asli pipeline di Prefect adalah **Markdown** `hospital-pipeline-summary`, bukan video. File MP4 yang kamu rekam dan upload ke Google Drive adalah bukti presentasi kelompok, bukan keluaran otomatis ETL.

## 0. Putusan yang paling aman

**Jangan rekam satu take 5 menit.** Rekam **5 segmen pendek** lalu gabung:

| Segmen | Orang | Durasi |
|---|---|---|
| 1 | P1 | 0:35 |
| 2 | P2 | 1:00 |
| 3 | P3 | 1:05 |
| 4 | P4 | 1:50 |
| 5 | P1 | 0:30 |

Kenapa: kalau ada yang salah tinggal ulang segmen itu, tidak usah ulang dari awal. Tiap orang rekam layar + suaranya sendiri, lalu kirim filenya ke satu orang untuk digabung.

Kalau hanya satu komputer yang bisa dipakai: satu orang pegang rekaman, keempat bergiliran bicara di depan mik yang sama.

---

## 1. Alat dan setting

| Kebutuhan | Rekomendasi |
|---|---|
| Screen recorder | **OBS Studio** (gratis, Windows) — paling stabil |
| Alternatif cepat | Xbox Game Bar `Win + Alt + R`, Loom, atau Clipchamp |
| Format | **MP4**, H.264, 1920×1080, 30 fps |
| Audio | Satu mik/headset, 48 kHz. Tes rekam 10 detik sebelum mulai |
| Browser | Chrome/Edge, zoom **125%**, buka **tab saja** (jangan whole desktop) |
| Layout | Tutup notifikasi, aktifkan *Do Not Disturb*, tutup tab yang tidak dipakai |
| Nama file | `Kelompok_[X]_Hospital_Data_Pipeline_Demo.mp4` |

Setting OBS: **Settings → Output → Output Mode: Simple → Recording → Format: mp4, Quality: High, Encoder: NVENC H.264 (atau x264)**. **Settings → Video → Base/Canvas: 1920×1080, FPS: 30.**

> Jangan perlihatkan isi file `.env`. Log Prefect sudah menyamarkan password sebagai `***`, tapi terminal yang menampilkan `.env` belum.

---

## 2. Siapkan 10 menit sebelum rekam

```powershell
.\.venv\Scripts\Activate.ps1
python -c "import psycopg2, dotenv, pandas, prefect; print('venv OK')"
$env:PREFECT_API_URL = "http://127.0.0.1:4200/api"

docker compose up -d
docker compose ps
```

> **Wajib:** prompt harus diawali `(.venv)`. Kalau `python` masih memakai Python global, semua script akan gagal `ModuleNotFoundError: No module named 'dotenv' / 'psycopg2'`. Cek dengan `(Get-Command python).Source` — harus menunjuk ke `.venv\Scripts\python.exe`.

Pastikan:

- [ ] Container `hospital-pg` **Up**.
- [ ] Prefect server jalan di terminal lain: `.\.venv\Scripts\prefect.exe server start`.
- [ ] UI `http://127.0.0.1:4200` terbuka, tab **Flow Runs**, sudah ada run hijau (mis. `unbreakable-barnacle` / run COMPLETED terbaru).
- [ ] Looker Studio terbuka dan sudah login, 4 scorecard terlihat.
- [ ] VS Code terbuka di `README.md` (bagian **Architecture**).
- [ ] Terminal sudah punya output `build_mart.py` dan `dq_checks_pg.py` (16/16 PASS).
- [ ] Notepad/VS Code terbuka di `logs/stress_and_error_report.json`.
- [ ] Spoon terbuka dengan `01`, `02`, `03` kalau segmen P2 mau menampilkan KTR.

> Kalau run hijau belum ada, jalankan dulu `python orchestration\hospital_flow.py` dengan `PREFECT_API_URL` seperti di atas. Setelah itu biarkan UI terbuka di run tersebut.

---

## 3. Shot list — apa yang diklik dan apa yang dibicarakan

### Segmen 1 — P1 (0:00–0:35)

**Layar:** `README.md` bagian Architecture + Struktur folder.

**Aksi:**
1. Tunjuk diagram di README: CSV → `stg.healthcare_raw` → `dw` → `mart` → Looker.
2. Di VS Code, klik `data/raw/healthcare_dataset.csv` sebentar (jangan buka isi 55.500 baris).

**Narasi:**
> "Halo, kami kelompok [X]. Kami membangun pipeline data end-to-end untuk data kunjungan rumah sakit. Sumbernya satu CSV berisi 55.500 baris. Masalahnya: duplikasi, tagihan negatif, dan tidak ada waktu tunggu maupun kapasitas bed. Solusinya arsitektur berlapis: staging, star schema, empat mart KPI, lalu dashboard. Seluruh alur diorkestrasi Prefect 3."

---

### Segmen 2 — P2 (0:35–1:35)

**Layar:** Spoon (`01`, `02`, `03`) → terminal hasil `psql`.

**Aksi:**
1. Klik `01_load_staging.ktr`: tunjuk **CSV file input → Select values → Table output**.
2. Klik `02_load_dimensions.ktr`: tunjuk 5 pasang Table input/output.
3. Klik `03_load_fact.ktr`: tunjuk **Unique rows (HashSet) → Filter rows → 4 Lookup → Calculator → Table output**.
4. Tunjukkan output query yang sudah disiapkan: `raw 55500 | fact 54860`.

**Narasi:**
> "Staging memuat data apa adanya supaya bisa diaudit. Dimensi diisi dengan SCD Type 1. Di fact, kami buang 534 duplikat dan 106 tagihan negatif yang tersisa—total 640 baris—lalu hitung lama rawat dan waktu tunggu. Hasilnya 54.860 baris fakta."

**Potong:** jangan tunggu Pentaho jalan di video. Tunjukkan file KTR-nya saja; itu cukup sebagai bukti.

---

### Segmen 3 — P3 (1:35–2:40)

**Layar:** terminal output mart + DQ → folder `docs/looker` → Looker Studio.

**Aksi:**
1. Tunjukkan output `build_mart.py`: 1098 / 305 / 183 / 1797 dan `60.06`.
2. `Get-ChildItem docs\looker\*.csv` — tunjuk 4 file.
3. Tunjukkan terminal `dq_checks_pg.py`: **16 checks; 16 PASS; 0 FAIL**.
4. Buka Looker, arahkan ke 4 scorecard.

**Narasi:**
> "Dari warehouse saya bangun empat mart: kunjungan, pendapatan, waktu tunggu, dan okupansi harian. CSV-nya dipakai Looker Studio. Empat KPI utamanya: 54.860 kunjungan, pendapatan 1,404 miliar dolar, rata-rata tunggu 60,06 menit, okupansi 77,58 persen. Semua 16 pemeriksaan kualitas data lulus. Perlu dicatat: waktu tunggu disintetis dan kapasitas 600 bed adalah asumsi."

---

### Segmen 4 — P4 (2:40–4:30)

**Layar:** Prefect UI → JSON stress test.

**Aksi:**
1. Flow Runs → klik run hijau terbaru.
2. Tab **Graph**: tunjuk 7 task berurutan (satu per satu, cepat).
3. Klik task **Pre-flight Source CSV Validation** → tunjuk log `Source CSV valid: 55500 rows` dan `retries=2`.
4. Klik task **Database Health Check** → `retries=3`.
5. Tab **Artifacts** → `hospital-pipeline-summary` (Markdown), buka isinya sebentar.
6. Tunjukkan `logs/stress_and_error_report.json` di editor: 5 skenario `passed: true`.
7. Kalau mau, sebut `--serve` cron harian `0 2 * * *`.

**Narasi:**
> "Terakhir, orkestrasi dan ketahanan. Satu flow `hospital-data-pipeline` berisi tujuh task: validasi source, health check DB, staging, DW, mart, DQ gate, dan telemetry. Tiap task punya retry dan log. Kalau source corrupt atau DB mati, flow berhenti sebelum menyentuh warehouse. Setelah run, Prefect menyimpan artifact ringkasan. Pengujian gangguan: lima dari lima skenario tertangani. Stress test sampai 277.500 baris tetap stabil, sekitar 27 sampai 47 ribu baris per detik tergantung beban mesin."

**Potong:** jangan jalankan `stress_test.py` live di video—cukup tunjukkan JSON-nya. Kalau mau menunjukkan run live, klik **Rerun** lalu *cut* ke run yang sudah COMPLETED.

---

### Segmen 5 — P1 (4:30–5:00)

**Layar:** kembali ke diagram README atau dashboard Looker.

**Narasi:**
> "Jadi kami mengubah 55.500 baris CSV mentah menjadi 54.860 baris fakta bersih, lima dimensi, dan empat mart KPI yang tervalidasi 16 pemeriksaan. Prosesnya otomatis, terpantau, dan teruji. Terima kasih, kami siap menerima pertanyaan."

---

## 4. Editing

- Gabungkan 5 segmen di **Clipchamp / CapCut / DaVinci Resolve**.
- Potong jeda panjang, *speed up* bagian yang menunggu (4×), tapi **jangan percepat narasi**.
- Tambahkan teks nama + peran di bawah (`Lower third`) saat tiap orang mulai bicara.
- Tambahkan panah/highlight di angka penting: **55.500 → 54.860**, **16/16 PASS**, **5/5 PASS**.
- Transisi cukup *cut* cepat, jangan efek panjang.
- Target durasi akhir **4:45–5:30**.

---

## 5. Export dan upload ke Google Drive

1. Export **MP4 / H.264 / 1080p / 30 fps**, 16:9.
2. Ukuran ideal < 500 MB (5 menit 1080p biasanya 100–300 MB).
3. Nama: `Kelompok_[X]_Hospital_Data_Pipeline_Demo.mp4`.
4. Buat folder di Drive: `Milestone 5 - Kelompok [X]`.
5. Isi folder:
   - file MP4
   - `DEMO_SCRIPT_4_ORANG.md` (opsional, ekspor ke PDF)
   - `logs/stress_and_error_report.json` (opsional, bukti pendukung)
6. Klik kanan folder → **Share** → "Anyone with the link" → **Viewer**.
7. Buka link di browser/HP lain untuk memastikan bisa diputar.
8. Tempel link final di tempat yang diminta dosen.

---

## 6. Plan B saat rekam

| Masalah | Solusi |
|---|---|
| Prefect UI error / kosong | Pakai `docs/screenshots/` atau screenshot run hijau yang sudah ada; jelaskan dengan voice-over |
| Looker minta login | Tampilkan `docs/screenshots/dashboard_overview.png` |
| Suara kurang jelas | Rekam ulang segmen itu saja, bukan semuanya |
| Pan/Kitchen gagal saat rekam | Jangan rekam Pentaho live; tunjukkan file KTR + hasil DB yang sudah ada |
| Durasi kepanjangan | Potong bagian stress test live / kurangi narasi segmen 4 |
| Run baru tidak muncul di UI | Set `$env:PREFECT_API_URL = "http://127.0.0.1:4200/api"` di terminal runner |

---

## 7. Cek terakhir sebelum upload

- [ ] Video bisa diputar dari awal sampai akhir, tidak ada suara terputus.
- [ ] Tidak ada password / `.env` / notifikasi pribadi yang terekam.
- [ ] Angka yang disebut sama dengan yang terlihat di layar.
- [ ] Keempat orang terdengar / terlihat (sesuai ketentuan kelompok).
- [ ] Durasi 4:45–5:30.
- [ ] Link Google Drive bisa dibuka akun lain.

**Fokusnya bukan hafal angka, tapi menunjukkan alur:** source → staging → warehouse → mart → dashboard → orchestration → reliability.

---

## 8. Command sheet — copy-paste

### Terminal 1 — Prefect server (jalankan dulu, biarkan hidup)

```powershell
cd "D:\Kuliah\Yanu\Semester 5\Data Engineering\P5\hospital-pipeline"
.\.venv\Scripts\Activate.ps1
prefect server start
```

### Terminal 2 — semua command lain

```powershell
cd "D:\Kuliah\Yanu\Semester 5\Data Engineering\P5\hospital-pipeline"
.\.venv\Scripts\Activate.ps1
$env:PREFECT_API_URL = "http://127.0.0.1:4200/api"

# Cek cepat: harus menunjuk ke .venv dan mencetak "venv OK"
(Get-Command python).Source
python -c "import psycopg2, dotenv, pandas, prefect; print('venv OK')"
```

**Sebelum rekam — jalankan berurutan:**

```powershell
# 1. Database
docker compose up -d
docker compose ps

# 2. Cek KTR (target: tidak ada output)
Select-String -Path 02_load_dimensions.ktr,03_load_fact.ktr -Pattern "simrs_kunjungan"

# 3. Cek angka inti
docker exec hospital-pg psql -U postgres -d hospital_dw -c "SELECT (SELECT count(*) FROM stg.healthcare_raw) AS raw, (SELECT count(*) FROM dw.fact_kunjungan) AS fact;"
docker exec hospital-pg psql -U postgres -d hospital_dw -c "SELECT 'dim_date' AS tabel, count(*) FROM dw.dim_date UNION ALL SELECT 'dim_patient', count(*) FROM dw.dim_patient UNION ALL SELECT 'dim_condition', count(*) FROM dw.dim_condition UNION ALL SELECT 'dim_admission_type', count(*) FROM dw.dim_admission_type UNION ALL SELECT 'dim_insurance', count(*) FROM dw.dim_insurance;"

# 4. Baseline Prefect (biar ada run hijau di UI)
python orchestration\hospital_flow.py --dry-run
python orchestration\hospital_flow.py
```

> **Kalau langkah 4 berhenti di `Build KPI Mart` dengan `Neither start nor end can be NaT`,** artinya `stg.healthcare_raw` kosong (0 baris). Jalankan ulang full flow; log Pan/Kitchen ada di `logs/pdi_staging.log` dan `logs/pdi_dw.log`. Jangan pernah menjalankan `etl/schema.sql`.

```powershell
# 5. Siapkan output yang akan ditunjukkan di video
python etl\build_mart.py
python dq_checks_pg.py
python orchestration\stress_test.py

# 6. Siapkan bukti di layar
Get-ChildItem docs\looker\*.csv | Select-Object Name,Length
Get-Content logs\pipeline_runs.jsonl -Tail 1
notepad logs\stress_and_error_report.json

# 7. Buka tab browser
Start-Process "http://127.0.0.1:4200"
Start-Process "https://datastudio.google.com/reporting/1e04f2d2-1527-4adc-93f4-0ef93bd0f93a/page/tuTAG"
```

**Saat rekam — per segmen:**

```powershell
# P2 — tunjuk angka (cepat, aman dijalankan ulang)
docker exec hospital-pg psql -U postgres -d hospital_dw -c "SELECT (SELECT count(*) FROM stg.healthcare_raw) AS raw, (SELECT count(*) FROM dw.fact_kunjungan) AS fact;"

# P3 — aman dijalankan ulang (±3 detik)
python etl\build_mart.py
Get-ChildItem docs\looker\*.csv | Select-Object Name,Length
python dq_checks_pg.py

# P4 — bukti telemetry + stress (tanpa menjalankan ulang stress test)
Get-Content logs\pipeline_runs.jsonl -Tail 1
notepad logs\stress_and_error_report.json

# P4 — opsional: run live. Kalau dipakai, cut ke run COMPLETED di UI.
python orchestration\hospital_flow.py
```

**Jangan dijalankan:** `etl/schema.sql` (menghapus tabel), `python setup_demo.py` (flow fiktif), `prefect worker start` (tidak dipakai `--serve`), dan file demo lama yang sudah dihapus.
