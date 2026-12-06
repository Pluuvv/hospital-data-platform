# Inventaris Database

Dokumen ini merangkum database, tabel, kolom, jumlah row, dan contoh isi yang ditemukan di PostgreSQL project. Jumlah row dan contoh data merupakan snapshot saat dokumen ini diperiksa; nilainya dapat berubah jika pipeline dijalankan ulang.

> **Catatan data:** Dataset healthcare yang digunakan bersifat sintetis, bukan data pasien rumah sakit sungguhan.

## Ringkasan database

| Database | Keterangan |
|---|---|
| `hospital_dw` | Database utama project. Berisi schema `stg`, `dw`, dan `mart`. |
| `postgres` | Database bawaan PostgreSQL. |

## Schema `stg` — data staging

| Tabel | Row | Kolom | Contoh isi |
|---|---:|---|---|
| `healthcare_raw` | 55.500 | `name`, `age`, `gender`, `blood_type`, `medical_condition`, `date_of_admission`, `doctor`, `hospital`, `insurance_provider`, `billing_amount`, `room_number`, `admission_type`, `discharge_date`, `medication`, `test_results`, `loaded_at` | `Bobby JacksOn`, `30`, `Male`, `Cancer`, masuk `2024-01-31`, tagihan `18856.28` |
| `simrs_kunjungan` | 0 | `name`, `age`, `gender`, `blood_type`, `medical_condition`, `date_of_admission`, `doctor`, `hospital`, `insurance_provider`, `billing_amount`, `room_number`, `admission_type`, `discharge_date`, `medication`, `test_results`, `load_timestamp`, `source_system` | Belum ada row |

## Schema `dw` — data warehouse

| Tabel | Row | Kolom | Contoh isi |
|---|---:|---|---|
| `dim_admission_type` | 3 | `admission_type_key`, `admission_type` | `1`, `Elective` |
| `dim_condition` | 6 | `condition_key`, `medical_condition` | `1`, `Arthritis` |
| `dim_date` | 1.888 | `date_key`, `full_date`, `year`, `quarter`, `month`, `month_name`, `day`, `weekday`, `weekday_name`, `is_weekend` | `20190501`, `2019-05-01`, tahun `2019`, bulan `May`, hari `Wednesday` |
| `dim_insurance` | 5 | `insurance_key`, `insurance_provider` | `1`, `Aetna` |
| `dim_patient` | 54.944 | `patient_key`, `name`, `age`, `gender`, `blood_type` | `1`, `Katrina Rosales`, `75`, `Female`, `A+` |
| `fact_kunjungan` | 54.860 | `admission_id`, `patient_key`, `admission_date_key`, `discharge_date_key`, `condition_key`, `admission_type_key`, `insurance_key`, `doctor`, `hospital`, `room_number`, `medication`, `test_results`, `length_of_stay`, `wait_minutes`, `billing_amount` | Kunjungan `1`, pasien `282`, lama rawat `2` hari, waktu tunggu `56` menit, tagihan `18856.28` |

## Schema `mart` — tabel KPI

| Tabel | Row | Kolom | Contoh isi |
|---|---:|---|---|
| `kpi_kunjungan_bulanan` | 1.098 | `bulan`, `admission_type`, `medical_condition`, `jumlah_kunjungan` | `2019-05-01`, `Elective`, `Arthritis`, `47` kunjungan |
| `kpi_okupansi_harian` | 1.797 | `tanggal`, `pasien_dirawat`, `kapasitas_bed`, `okupansi_pct` | `2019-06-07`, `425` pasien, kapasitas `600`, okupansi `70.83%` |
| `kpi_pendapatan_bulanan` | 305 | `bulan`, `insurance_provider`, `total_pendapatan`, `rata_rata_tagihan`, `jumlah_kunjungan` | `2019-05-01`, `Aetna`, pendapatan `3149333.46`, rata-rata tagihan `25604.34`, `123` kunjungan |
| `kpi_waktu_tunggu` | 183 | `bulan`, `admission_type`, `jumlah_kunjungan`, `total_menit_tunggu` | `2019-05-01`, `Elective`, `237` kunjungan, total tunggu `24646` menit |

## Cara membaca struktur

- **Database** adalah wadah utama data; database project yang digunakan adalah `hospital_dw`.
- **Schema** mengelompokkan tabel berdasarkan fungsi: `stg` untuk data mentah, `dw` untuk warehouse, dan `mart` untuk KPI.
- **Tabel** menyimpan data dalam bentuk baris (*row*) dan kolom (*column*).
- Jumlah row `simrs_kunjungan` adalah nol karena sumber SIMRS masih berupa rancangan dan belum diisi.

## Melihat data terbaru

Jalankan dari PowerShell di folder project:

```powershell
docker exec hospital-pg psql -U postgres -d hospital_dw -c "SELECT schemaname, tablename FROM pg_tables WHERE schemaname IN ('stg','dw','mart') ORDER BY schemaname, tablename;"
docker exec hospital-pg psql -U postgres -d hospital_dw -c "SELECT * FROM dw.fact_kunjungan LIMIT 10;"
```

Ganti `dw.fact_kunjungan` dengan nama schema dan tabel lain untuk melihat contohnya.
