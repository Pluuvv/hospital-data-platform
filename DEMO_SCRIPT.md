# Demo Video Script — Hospital Data Pipeline (Prefect Orchestration)

**Target:** 3–5 menit  
**Format:** Screen record + voiceover (Indonesia)  
**Tools:** OBS / Win+G, Mic, Prefect UI (`http://127.0.0.1:4200`), VS Code

---

## Pre-Flight Checklist (Sebelum Rekam)

| Item | Status | Cara Cek |
|------|--------|----------|
| **Terminal T1 (Server)** | JALAN | `prefect server start` (ASCII art muncul, URL `http://127.0.0.1:4200`) |
| **Terminal T2 (Worker)** | JALAN | `prefect worker start -p default-agent` |
| **Terminal T3 (Client)** | SIAP | `cd project; .venv\Scripts\Activate.ps1` |
| **Browser** | BUKA | `http://127.0.0.1:4200` (Zoom 125%, Tab **Flow Runs**) |
| **Data Demo** | READY | Minimal 5 runs (Hijau, Merah, Video Artifact) sudah ada |

---

## Timeline & Script Presentasi

### 0:00–0:30 **Opening & Dashboard Overview**
> *"Halo semuanya. Kali ini saya akan mendemokan orchestration pipeline data RSUD menggunakan Prefect 3. Ini tampilan dashboard Prefect UI lokal yang memonitor seluruh flow run, baik yang sukses, gagal, maupun yang menghasilkan output multimedia."*

**Visual:**
- Buka `http://127.0.0.1:4200` → Tab **Flow Runs**.
- Scroll tunjukkan ada banyak baris dengan status **Completed (Hijau)** dan **Failed (Merah)**.

---

### 0:30–1:15 **Visual DAG & Task Execution**
> *"Prefect otomatis membuat Directed Acyclic Graph (DAG) tanpa konfigurasi rumit. Kita klik salah satu run `ETL_RSUD_Harian` yang sukses. Di tab Graph, terlihat alurnya: Extract data pasien dari SIMRS → Transform/Anonimisasi → Load ke Data Warehouse. Klik setiap node untuk melihat logs real-time, timing, dan parameternya."*

**Visual:**
- Klik salah satu run `ETL_RSUD_Harian` (warna hijau).
- Klik tab **Graph** (lihat alur node: extract → transform → load).
- Klik node `extract_pasien` → lihat panel **Logs** (`Connecting to SIMRS PostgreSQL...`).
- Tunjukkan durasi per task di timeline.

---

### 1:15–2:00 **Error Handling & Observability**
> *"Bagaimana kalau terjadi error? Prefect menangani ini dengan transparan. Di run `ETL_RSUD_Harian_Gagal` (warna merah), sistem mendeteksi kegagalan koneksi database. Task otomatis mencoba retry sesuai konfigurasi (`retries=2`). Jika tetap gagal, traceback error langsung tersaji di UI tanpa perlu bongkar file log di server."*

**Visual:**
- Kembali ke **Flow Runs** → Klik run `ETL_RSUD_Harian_Gagal` (warna merah).
- Buka tab **Logs** → Scroll ke error: `ValueError: Koneksi DB Timeout: SIMRS Down`.
- Tunjukkan status `Failed` dan retry attempts.

---

### 2:00–2:45 **Killer Feature: Multimedia Artifacts (Video Output)**
> *"Fitur unggulan di pipeline ini adalah **Artifacts**. Flow `Render_Video_Rekap` meng-compile frame-frame visualisasi menjadi file video MP4. Hasilnya bukan hanya tersimpan di filesystem, tapi langsung dirender sebagai **interactive video player** di dalam Prefect UI. Stakeholder bisa langsung memutar video rekap harian atau mengunduhnya langsung dari dashboard."*

**Visual:**
- Kembali ke **Flow Runs** → Klik run `Render_Video_Rekap` (warna hijau).
- Klik tab **Artifacts** di bagian atas run detail.
- Klik artifact `video-rekap-harian`.
- Tunjukkan **Video Player** yang tertanam di halaman markdown.
- Klik tombol **Play** (putar dummy video) dan tunjukkan link **Download MP4**.

---

### 2:45–3:30 **Production Deployment & Architecture**
> *"Untuk kebutuhan produksi, flow dideploy menggunakan Prefect Deployment dengan work pool `default-agent`. Di tab Deployments, kita bisa mengatur scheduling berbasis Cron (misal setiap jam 02:00 pagi), parameter default, dan concurrency limit. Worker berjalan di process terpisah yang siap mengeksekusi job terjadwal secara otomatis."*

**Visual:**
- Klik menu **Deployments** di sidebar kiri.
- Tunjukkan deployment `etl-daily-02:00`.
- Klik menu **Work Pools** → tunjukkan pool `default-agent` berstatus *Ready*.
- Buka VS Code sebentar → tunjukkan kode dekorator `@flow` dan `@task` di `setup_demo.py`.

---

### 3:30–3:45 **Closing**
> *"Dengan Prefect, pipeline data rumah sakit ini memiliki visibilitas penuh, error handling tangguh, dan integrasi output yang langsung bernilai bagi pengguna akhir. Terima kasih."*

**Visual:**
- Tampilkan kembali Dashboard overview dengan grafik flow runs.

---

## Command Cheatsheet Saat Rekam

```powershell
# Jalankan di Terminal T3 kalau butuh trigger run baru saat live recording:

# 1. Trigger deployment run (Worker T2 akan mengeksekusi)
prefect deployment run 'ETL_RSUD_Harian/etl-daily-02:00' -p '{"batch_date": "2026-12-06"}'

# 2. Cek status via CLI
prefect flow-run ls --limit 5
```