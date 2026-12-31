# RUNBOOK: Replikasi dan Orkestrasi Data Warehouse Industri Pertambangan PT. XYZ

- **Nama:** Zavier Putra Nata Ghani
- **NIM:** 2410817210014
- **Institusi:** Universitas Lambung Mangkurat
- **Mata Kuliah:** Business Intelligence / Data Warehouse
- **Link Fork GitHub:** https://github.com/ZavierGhani/Perancangan-Data-Warehouse-Industri-Pertambangan-PT.XYZ
- **Repositori Acuan (Upstream):** https://github.com/sains-data/Perancangan-Data-Warehouse-Industri-Pertambangan-PT.XYZ
- **Tanggal Eksekusi & Verifikasi:** 2026

---

## 1. Tujuan dan Ruang Lingkup Replikasi

Dokumen runbook ini mendokumentasikan replikasi penuh, otomatisasi, integrasi simulasi layanan cloud AWS (LocalStack), validasi kualitas data otomatis, dan eksekusi kueri OLAP untuk **Data Warehouse Industri Pertambangan PT. XYZ** berdasarkan repositori acuan.

Seluruh ketentuan normatif dari repositori acuan dipertahankan secara ketat:
1. **Skema inti tidak diubah:** Berkas `init-scripts/create-schema.sql` dieksekusi apa adanya untuk membangun 3 skema (`dim`, `fact`, `staging`), 8 tabel dimensi, 3 tabel fakta, 3 tabel staging, 4 kolom terhitung (*computed columns*), 12 batasan *foreign key*, dan seluruh indeks performa.
2. **Dataset asli digunakan apa adanya:** Tiga berkas CSV sumber bawaan repositori (`data/dataset_alat_berat_dw.csv`, `data/dataset_production.csv`, dan `data/dataset_transaksi.csv`) digunakan langsung tanpa modifikasi isi sumber.
3. **Orkestrasi reproducible satu perintah:** Seluruh tumpukan layanan dijalankan melalui `docker-compose.yml`, konfigurasi `.env` tanpa *hard-coded credentials*, dan skrip runner (`run_all.ps1`, `run_all.sh`, serta `Makefile`).
4. **Integrasi 7 tools Cloud & Container:** Docker, Cloud Computing AWS lokal melalui LocalStack, S3, Lambda, EventBridge, RDS (padanan SQL Server 2022 tercontainerisasi sesuai README), serta Glue (padanan Data Catalog & ETL metadata).
5. **Validasi otomatis wajib:** Seluruh pengujian skema, integritas referensial (0 *orphan*), kualitas data (0 duplikat & rentang nilai sah), serta agregat/KPI dijalankan otomatis melalui `tests/validate.sql`.

---

## 2. Arsitektur Sistem dan Pemetaan Tools

### 2.1 Diagram Arsitektur End-to-End

```text
+---------------------------------------------------------------------------------+
|                   PT. XYZ MINING DATA WAREHOUSE (DOCKER COMPOSE)                |
+---------------------------------------------------------------------------------+
|                                                                                 |
|  [ Host CSV Sources: data/*.csv (3 files x 1,150 rows) ]                        |
|            |                                                                    |
|            | (1) Upload raw CSVs                                                |
|            v                                                                    |
|  +---------------------------------------------------------------------------+  |
|  |  AWS CLOUD SIMULATION LAYER: LocalStack 3.8 (Port 4566)                   |  |
|  |                                                                           |  |
|  |  +------------------------+    (2) Verify    +-------------------------+  |  |
|  |  | S3 Data Lake           | <--------------> | AWS Lambda (Python 3.12)|  |  |
|  |  | s3://ptxyz-mining-...  |                  | ptxyz-s3-dq-validator   |  |  |
|  |  |  - raw/*.csv           |                  +-------------------------+  |  |
|  |  |  - glue-catalog/*.json |                             ^                 |  |
|  |  |  - logs/ & rejects/    |                             | (3) Target      |  |
|  |  +------------------------+                  +-------------------------+  |  |
|  |            |                                 | Amazon EventBridge      |  |  |
|  |            |                                 | ptxyz-daily-etl-schedule|  |  |
|  +------------|---------------------------------+-------------------------+--+  |
|               | (4) Extract from S3                                             |
|               v                                                                 |
|  +---------------------------------------------------------------------------+  |
|  |  ETL & DATA QUALITY LAYER: etl_runner (Python 3.12 + Pandas + Boto3)      |  |
|  |  - Validasi DQ: Null, Duplikat, Rentang Nilai -> rejects/*.csv            |  |
|  |  - Logging terstruktur -> logs/etl_execution.log & S3 logs/               |  |
|  |  - Idempotent Load: staging.* -> dim.* -> fact.*                          |  |
|  +---------------------------------------------------------------------------+  |
|               | (5) Load Star Schema                                            |
|               v                                                                 |
|  +---------------------------------------------------------------------------+  |
|  |  DATA WAREHOUSE LAYER (RDS-Equivalent): SQL Server 2022 (Port 1433)       |  |
|  |  Database: PTXYZ_DataWarehouse (initialized via db_init)                  |  |
|  |  - staging.* (3 tables) | dim.* (8 tables) | fact.* (3 tables)            |  |
|  +---------------------------------------------------------------------------+  |
|               | (6) Automated Verification & Analytics                          |
|               v                                                                 |
|  +----------------------------------+    +-----------------------------------+  |
|  | Automated Validation Suite       |    | OLAP & Optional BI Layer          |  |
|  | tests/validate.sql (25 checks)   |    | tests/olap_queries.sql (5 OLAP)   |  |
|  | outputs/validation_output.txt    |    | Grafana (profile: bi, Port 3000)  |  |
|  +----------------------------------+    +-----------------------------------+  |
+---------------------------------------------------------------------------------+
```

```mermaid
flowchart LR
    CSV["data/*.csv (3 files)"] --> S3["LocalStack S3 (ptxyz-mining-datalake)"]
    EB["LocalStack EventBridge (rate 1 day)"] --> LAM["LocalStack Lambda (ptxyz-s3-dq-validator)"]
    LAM --> S3
    S3 --> ETL["etl_runner (DQ + Rejects + Logs + Glue Catalog)"]
    ETL --> STG["SQL Server 2022 (RDS DW) staging.*"]
    STG --> DIM["dim.* (8 Dimension Tables)"]
    DIM --> FACT["fact.* (3 Fact Tables)"]
    FACT --> VAL["tests/validate.sql (25/25 PASS)"]
    FACT --> OLAP["tests/olap_queries.sql (Slice/Dice/Roll-Up/Drill-Down/Pivot)"]
```

### 2.2 Pemetaan 7 Tools dan Padanan Versi

| No | Tool Diminta | Implementasi pada Proyek | Catatan Padanan / Versi |
|----|--------------|--------------------------|-------------------------|
| 1 | **Docker** | Docker Engine 29.10.1 & Docker Compose v5.8.1 | Orkestrasi penuh container `sqlserver`, `localstack`, `db_init`, `etl_runner`, dan profil opsional `grafana`. |
| 2 | **Cloud Computing (LocalStack)** | `localstack/localstack:3.8` pada port `4566` | Simulasi layanan cloud AWS secara lokal dalam jaringan bridge Docker Compose. |
| 3 | **S3** | Bucket `ptxyz-mining-datalake` di LocalStack S3 | Menyimpan berkas mentah (`raw/`), katalog (`glue-catalog/`), log (`logs/`), dan reject (`rejects/`). |
| 4 | **Lambda** | Fungsi `ptxyz-s3-dq-validator` (Runtime `python3.12`) | Di-deploy dan dipanggil nyata di LocalStack untuk memverifikasi kelengkapan berkas landing di S3. |
| 5 | **EventBridge** | Rule `ptxyz-daily-etl-schedule` (`rate(1 day)`) | Terhubung ke target ARN Lambda dan diuji publikasi event `RawDatasetLandedInS3`. |
| 6 | **RDS** | SQL Server 2022 (`mcr.microsoft.com/mssql/server:2022-latest`) | Padanan relasional RDS sesuai mesin basis data normatif README (`PTXYZ_DataWarehouse`) tanpa mengubah dialek T-SQL. |
| 7 | **Glue** | Katalog JSON `s3://ptxyz-mining-datalake/glue-catalog/ptxyz_dw_catalog.json` + ETL Python | LocalStack Community Edition tidak menyertakan endpoint berbayar Glue Pro; katalog tabel sumber/target dan skrip ETL dipadankan secara setara tanpa mengubah hasil skema atau agregat DW. |

---

## 3. Model Dimensional dan Kepatuhan Skema Normatif

Skema dibuat langsung dari `init-scripts/create-schema.sql` tanpa mengubah satu pun nama skema, nama tabel, nama kolom, maupun tipe data inti:

### 3.1 Tabel Dimensi (`dim.*`)
- `dim.DimTime` (830 baris): Dimensi kalender harian (`time_key`, `time_id`, `date`, `day_of_month`, `day_name`, `month`, `month_name`, `quarter`, `year`, `is_weekend`).
- `dim.DimSite` (30 baris): Lokasi tambang terdeduplikasi per kombinasi (`site_name`, `region`) beserta koordinat `latitude` dan `longitude`.
- `dim.DimEquipment` (6 baris): Armada alat berat (`Excavator EX-001`, `Bulldozer BD-002`, `Dump Truck DT-003`, `Wheel Loader WL-004`, `Grader GD-005`, `Hydraulic Shovel HS-006`).
- `dim.DimMaterial` (5 baris): Komoditas tambang (`Coal`, `Copper`, `Gold`, `Iron`, `Nickel`) dengan tipe `Metal` dan `Ore`.
- `dim.DimEmployee` (10 baris): Operator, teknisi, dan personel produksi.
- `dim.DimShift` (3 baris): Jadwal kerja (`Morning`, `Afternoon`, `Night`).
- `dim.DimProject` (50 baris): Proyek pertambangan aktif dan selesai beserta manajer proyek.
- `dim.DimAccount` (30 baris): Akun keuangan berkategori `CAPEX` dan `OPEX`.

### 3.2 Tabel Fakta (`fact.*`) dan Grain
1. `fact.FactEquipmentUsage` (1.150 baris):
   - **Grain:** Satu catatan operasional harian per satu alat berat pada satu lokasi tambang (`equipment_usage_id`).
   - **Ukuran & Kolom Terhitung:** `operating_hours`, `downtime_hours`, `fuel_consumption`, `maintenance_cost`, serta kolom terhitung `efficiency_ratio = operating_hours / (operating_hours + downtime_hours)`.
   - **Foreign Keys:** `time_key`, `site_key`, `equipment_key`.
2. `fact.FactProduction` (1.150 baris):
   - **Grain:** Satu catatan produksi per satu batch produksi material pada lokasi, tanggal, karyawan, dan shift tertentu (`production_id`).
   - **Ukuran & Kolom Terhitung:** `produced_volume`, `unit_cost`, `material_quantity`, serta kolom terhitung `total_cost = produced_volume * unit_cost`.
   - **Foreign Keys:** `time_key`, `site_key`, `material_key`, `employee_key`, `shift_key`.
3. `fact.FactFinancialTransaction` (1.150 baris):
   - **Grain:** Satu transaksi anggaran/realisasi biaya per proyek, akun, lokasi, dan tanggal (`transaction_id`).
   - **Ukuran & Kolom Terhitung:** `budgeted_cost`, `actual_cost`, `account_cost`, `variance_status`, serta kolom terhitung `variance_amount = budgeted_cost - actual_cost` dan `variance_percentage`.
   - **Foreign Keys:** `time_key`, `site_key`, `project_key`, `account_key`.

---

## 4. Aturan Data, Kualitas Data (DQ), dan Reproducibility

### 4.1 Sumber Data
Seluruh proses menggunakan 3 dataset contoh asli yang tersedia di repositori (`data/`), tanpa pembuatan data sintetis tambahan:
- `data/dataset_alat_berat_dw.csv` (1.150 baris, 23 kolom, 203.458 byte)
- `data/dataset_production.csv` (1.150 baris, 29 kolom, 239.571 byte)
- `data/dataset_transaksi.csv` (1.150 baris, 28 kolom, 214.902 byte)

### 4.2 Kontrol Kualitas Data (Logging, Reject, dan Error Handling)
Pada `etl/run_pipeline.py`, setiap dataset yang diekstrak dari LocalStack S3 melewati fungsi `validate_and_split()`:
- Pemeriksaan nilai `NULL` pada atribut kunci wajib.
- Pemeriksaan rentang nilai numerik non-negatif (`operating_hours`, `downtime_hours`, `fuel_consumption`, `maintenance_cost`, `produced_volume`, `unit_cost`, `quantity`, `budgeted_cost`, `actual_cost`, `cost`).
- Pemeriksaan duplikasi kunci bisnis (`equipment_usage_id`, `production_id`, `id`).
- Setiap baris yang melanggar aturan otomatis dipisahkan beserta kolom `reject_reason` ke `rejects/<dataset>_rejected.csv` dan ikut diunggah ke `s3://ptxyz-mining-datalake/rejects/`.
- Seluruh proses pemuatan basis data dibungkus transaksi (`commit` / `rollback`) dan dicatat lengkap ke `logs/etl_execution.log` serta `outputs/etl_summary.json`.

---

## 5. Pemetaan Langkah README ke Perintah Otomatis

Seluruh langkah yang tertulis di `README.md` repositori acuan telah dipetakan secara berurutan menjadi perintah otomatis tanpa kredensial *hard-coded*:

| Urutan | Langkah di README Acuan | Perintah Otomatis pada Replikasi Ini |
|--------|-------------------------|--------------------------------------|
| 1 | Fork & clone repositori | `git clone <URL_FORK_GITHUB_ANDA>` lalu masuk ke direktori proyek |
| 2 | Setup environment `.env` dari `.env.example` | `Copy-Item .env.example .env` (Windows) atau `cp .env.example .env` (Linux/macOS) |
| 3 | Jalankan layanan Docker & inisialisasi skema DB | `docker compose up -d --build sqlserver localstack db_init` |
| 4 | Jalankan pipeline ETL (Airflow / `standalone_etl.py`) + simulasi AWS | `docker compose run --rm etl_runner` |
| 5 | Jalankan validasi otomatis (skema, integritas FK, DQ, agregat/KPI) | `docker compose exec -T sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U "$env:MSSQL_USER" -P "$env:MSSQL_SA_PASSWORD" -d "$env:MSSQL_DB" -C -N -b -i /tests/validate.sql` |
| 6 | Jalankan kueri OLAP (Slice, Dice, Roll-Up, Drill-Down, Pivot) | `docker compose exec -T sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U "$env:MSSQL_USER" -P "$env:MSSQL_SA_PASSWORD" -d "$env:MSSQL_DB" -C -N -b -i /tests/olap_queries.sql` |
| 7 | **Eksekusi sekali jalan (Langkah 2 s.d. 6 otomatis)** | `powershell -ExecutionPolicy Bypass -File .\run_all.ps1` (Windows) atau `bash ./run_all.sh` (Linux/macOS) |
| 8 | *(Opsional)* Nyalakan dashboard BI Grafana | `docker compose --profile bi up -d grafana` (akses di `http://localhost:3000`) |

---

## 6. Bukti Hasil Eksekusi Nyata

### 6.1 Bukti Simulasi Layanan Cloud AWS di LocalStack (dari `outputs/etl_summary.json`)
- **Durasi Eksekusi End-to-End Pipeline:** `7.44 detik`
- **S3 Bucket:** `s3://ptxyz-mining-datalake` (region `ap-southeast-1`) berisi:
  - `raw/dataset_alat_berat_dw.csv` (203.458 bytes)
  - `raw/dataset_production.csv` (239.571 bytes)
  - `raw/dataset_transaksi.csv` (214.902 bytes)
  - `glue-catalog/ptxyz_dw_catalog.json`
  - `logs/etl_summary.json`, `logs/etl_execution.log`, dan `rejects/*_rejected.csv`
- **AWS Lambda (`ptxyz-s3-dq-validator`):**
  ```json
  {
    "statusCode": 200,
    "status": "VALIDATED",
    "bucket": "ptxyz-mining-datalake",
    "checked_files_count": 3,
    "files": [
      "raw/dataset_alat_berat_dw.csv",
      "raw/dataset_production.csv",
      "raw/dataset_transaksi.csv"
    ],
    "message": "PT XYZ S3 landing files verified by LocalStack Lambda"
  }
  ```
- **Amazon EventBridge (`ptxyz-daily-etl-schedule`):** Schedule `rate(1 day)`, target ARN `arn:aws:lambda:ap-southeast-1:000000000000:function:ptxyz-s3-dq-validator`, publikasi event `FailedEntryCount = 0`.

![Bukti Simulasi Layanan AWS di LocalStack](screenshots/03_bukti_aws_localstack.png)

### 6.2 Bukti Validasi Otomatis (`outputs/validation_output.txt`)

![Bukti Status Container Docker dan Validasi Otomatis 25/25 PASS](screenshots/01_validasi_otomatis_pass.png)

```text
test_id category     test_name                                            expected_val actual_val   status
------- ------------ ---------------------------------------------------- ------------ ------------ ------
      1 SCHEMA       3 Required Schemas (dim, fact, staging)              3            3            PASS
      2 SCHEMA       14 Normative Tables Present                          14           14           PASS
      3 SCHEMA       4 Computed Metric Columns Exist                      4            4            PASS
      4 SCHEMA       12 Foreign Key Constraints Defined                   12           12           PASS
      5 INTEGRITY    FactEquipmentUsage Orphan FKs                        0            0            PASS
      6 INTEGRITY    FactProduction Orphan FKs                            0            0            PASS
      7 INTEGRITY    FactFinancialTransaction Orphan FKs                  0            0            PASS
      8 DATA_QUALITY Duplicate Business Keys in Fact Tables               0            0            PASS
      9 DATA_QUALITY Negative Metrics or Out-of-Bounds Efficiency         0            0            PASS
     10 AGGREGATE    DimTime Row Count (Matches README 830)               830          830          PASS
     11 AGGREGATE    DimEquipment Row Count (Matches README 6)            6            6            PASS
     12 AGGREGATE    DimMaterial Row Count (Matches README 5)             5            5            PASS
     13 AGGREGATE    DimEmployee Row Count (Matches README 10)            10           10           PASS
     14 AGGREGATE    DimShift Row Count (Matches README 3)                3            3            PASS
     15 AGGREGATE    DimProject Row Count (Matches README 50)             50           50           PASS
     16 AGGREGATE    DimAccount Row Count (Matches README 30)             30           30           PASS
     17 AGGREGATE    DimSite Deduplicated Count (Clean Grain)             30           30           PASS
     18 AGGREGATE    FactEquipmentUsage Exact Source Grain (1150)         1150         1150         PASS
     19 AGGREGATE    FactProduction Exact Source Grain (1150)             1150         1150         PASS
     20 AGGREGATE    FactFinancialTransaction Exact Source Grain (1150)   1150         1150         PASS
     21 KPI          Overall Equipment Efficiency (%) (~95.6%)            95.61        95.61        PASS
     22 KPI          Total Produced Volume - Metal                        243078.00    243078.00    PASS
     23 KPI          Total Produced Volume - Ore                          63561.00     63561.00     PASS
     24 KPI          Total Budgeted Cost Matches Source CSV               119532547.00 119532547.00 PASS
     25 KPI          Total Actual Cost Matches Source CSV                 127350159.00 127350159.00 PASS
====================================================================
VALIDATION SUMMARY: 25/25 TESTS PASSED.
====================================================================
```

### 6.3 Bukti Hasil 5 Operasi OLAP (`outputs/olap_output.txt`) & Ringkasan Dashboard BI

![Dashboard Ringkasan Eksekutif BI PT. XYZ Mining Data Warehouse](screenshots/04_dashboard_bi_ptxyz.png)

![Bukti Keluaran 5 Kueri OLAP](screenshots/02_hasil_query_olap.png)

#### A. OLAP Slice: Operasional Alat Berat Region Kalimantan Tahun 2025
```text
equipment_type     total_records total_operating_hours total_downtime_hours avg_efficiency_pct total_maintenance_cost
------------------ ------------- --------------------- -------------------- ------------------ ----------------------
Dump Truck                    67              22102.00               935.00              95.96            48351403.00
Excavator                     70              21374.00               924.00              95.88            45946901.00
Hydraulic Shovel              63              21229.00               795.00              96.44            54581016.00
Grader                        69              18939.00               929.00              95.36            32990777.00
Wheel Loader                  59              17698.00               840.00              95.48            33062044.00
Bulldozer                     58              16665.00               779.00              95.58            43149031.00
```
*Insight:* Di Kalimantan pada tahun 2025, `Dump Truck` mencatat jam operasi tertinggi (22.102 jam), sedangkan `Hydraulic Shovel` mencapai efisiensi rata-rata tertinggi (96,44%) dengan biaya perawatan terbesar (54,58 juta).

#### B. OLAP Dice: Produksi Material `Metal` di `Kalimantan` & `Papua` pada Shift `Morning` & `Night`
```text
region      material_name  shift_name  batches  total_volume  total_production_cost
----------- -------------- ----------- -------- ------------- ---------------------
Kalimantan  Gold           Night             19       6211.00            1629931.00
Kalimantan  Copper         Morning           22       5096.00            1531749.00
Papua       Nickel         Night             56      15507.00            4608434.00
Papua       Gold           Night             44      13455.00            3837038.00
Papua       Copper         Night             45      12507.00            3622665.00
```
*Insight:* Wilayah Papua mendominasi produksi logam pada kedua shift, dengan volume tertinggi pada komoditas `Nickel` shift malam (15.507 ton dari 56 batch).

#### C. OLAP Roll-Up: Anggaran vs Realisasi Keuangan (`Region -> Site -> Grand Total`)
```text
region       site_name        tx_count  total_budgeted   total_actual     total_variance
------------ ---------------- --------- ---------------- ---------------- ----------------
East         SUBTOTAL REGION        244      25882084.00      28058666.00      -2176582.00
North        SUBTOTAL REGION        498      51207969.00      54907861.00      -3699892.00
South        SUBTOTAL REGION        292      29919719.00      31782425.00      -1862706.00
West         SUBTOTAL REGION        116      12522775.00      12601207.00        -78432.00
ALL REGIONS  SUBTOTAL REGION       1150     119532547.00     127350159.00      -7817612.00
```
*Insight:* Secara agregat perusahaan mengalami *over budget* sebesar `-7.817.612` (anggaran `119.532.547` vs realisasi `127.350.159`), dengan defisit terbesar berasal dari wilayah `North` (`-3.699.892`).

#### D. OLAP Drill-Down: Hierarki Waktu Produksi (`Year -> Quarter -> Month`)
```text
year  quarter  month  month_name  production_records  total_volume  avg_unit_cost  total_cost
----- -------- ------ ----------- ------------------- ------------- -------------- ------------
2025        2      5  May                          40       9382.00         320.10   3114839.00
2025        2      6  June                         35       8545.00         301.54   2664386.00
2025        3      7  July                         28       6891.00         273.39   1889832.00
2025        3      8  August                       35       7689.00         273.14   2132740.00
2025        3      9  September                    35       8894.00         307.31   2581362.00
```

#### E. OLAP Pivot: Volume Produksi per `Region x Material` & Status Varians per `Account Type`
```text
region      Coal      Copper    Gold      Iron      Nickel
----------- --------- --------- --------- --------- ---------
Kalimantan   13067.00  15211.00  15167.00   9713.00  12954.00
Papua        36059.00  33435.00  39469.00  31297.00  34397.00
Sumatera     14435.00  17370.00  11196.00   8970.00  13899.00

account_type  Over_Budget  Under_Budget  On_Budget
------------- ------------ ------------- ----------
CAPEX                  363           301          0
OPEX                   263           223          0
```

---

## 7. Kendala Nyata Saat Eksekusi dan Solusinya

Selama proses replikasi dan pengujian end-to-end, ditemukan 6 kendala teknis nyata yang seluruhnya berhasil diselesaikan dan diotomatisasi:

1. **Path CSV tidak sesuai dan kredensial *hard-coded* pada `standalone_etl.py` asli:**
   - *Kendala:* Skrip asli memanggil `data/raw/Dataset/dataset_alat_berat_dw.csv` (padahal berkas asli berada di `data/`) dan menulis sandi `PTXYZSecure123!` langsung di kode sumber.
   - *Solusi:* Dibuat pipeline `etl/run_pipeline.py` yang membaca seluruh kredensial dan endpoint murni dari `.env`, serta mengekstrak dataset melalui LocalStack S3 (`s3://ptxyz-mining-datalake/raw/`).
2. **Bug *Cartesian Fan-Out* pada `DimSite` dan `DimTime` di ETL bawaan repo:**
   - *Kendala:* Skrip asli melakukan `FULL OUTER JOIN` pada `site_name` dan menggabungkan `DimTime` hanya pada `time_id` padahal `time_id` yang sama merujuk tanggal berbeda di 3 CSV, sehingga 1.150 baris sumber mengganda menjadi 236.892 baris duplikat pada `FactEquipmentUsage`.
   - *Solusi:* Dimensi `DimSite` dideduplikasi menurut kunci gabungan `(site_name, region)` menjadi 30 lokasi unik bersih, dan pemuatan fakta melakukan `JOIN` tepat pada `(time_id, date)` serta `(site_name, region)` sehingga tercapai *grain* 1-ke-1 (1.150 baris per fakta, 0 duplikat, 0 *orphan* FK), sementara seluruh jumlah dimensi normatif (`DimTime=830`, `DimEquipment=6`, `DimMaterial=5`, `DimEmployee=10`, `DimShift=3`, `DimProject=50`, `DimAccount=30`) serta KPI efisiensi (`95,61%`) tetap konsisten dengan README.
3. **Konflik Entrypoint SQL Server 2022 pada `db_init` dan CRLF Windows:**
   - *Kendala:* Container `db_init` berbasis image `mcr.microsoft.com/mssql/server:2022-latest` tetap menjalankan `/opt/mssql/bin/launch_sqlservr.sh` dan gagal dengan pesan `Either both MSSQL_USER and MSSQL_PASSWORD must be set together`. Selain itu, skrip `.sh` di Windows rawan *line ending* CRLF (`\r`).
   - *Solusi:* Menetapkan `entrypoint: ["bash", "-c"]` dan menjalankan `tr -d '\r' < /init-scripts/init-db.sh | bash` di `docker-compose.yml` serta menjadikan `init-db.sh` bersifat idempoten.
4. **Error `ResourceConflictException (Pending)` dan `PermissionError` pada Lambda LocalStack:**
   - *Kendala:* Pemanggilan awal `lambda.invoke()` terjadi saat image runtime `python:3.12` masih ditarik (`State: Pending`), kemudian gagal `PermissionError: '/var/task/lambda_function.py'` karena `zipfile.writestr()` bawaan Python memberi izin berkas `0000` di Linux.
   - *Solusi:* Menambahkan polling status hingga `State == "Active"` dan menetapkan atribut izin UNIX `0o644 << 16` via `zipfile.ZipInfo`.
5. **Timeout Jaringan Container Lambda di Docker Compose Windows:**
   - *Kendala:* Container anak yang diluncurkan LocalStack untuk mengeksekusi Lambda masuk ke jaringan `bridge` bawaan sehingga tidak bisa menghubungi endpoint LocalStack di jaringan `ptxyz-dw_dw_network`.
   - *Solusi:* Menambahkan variabel lingkungan `LAMBDA_DOCKER_NETWORK=${COMPOSE_PROJECT_NAME:-ptxyz-dw}_dw_network` pada layanan `localstack` di `docker-compose.yml` dan menjalankan `etl_runner` secara sinkron melalui `docker compose run --rm etl_runner`.
6. **Batasan Memori 8 GB dan Padanan LocalStack Community vs Glue Pro:**
   - *Kendala:* `docker-compose.yml` bawaan repo menyalakan 11 layanan berat sekaligus (SQL Server + 2x Postgres + Redis + 3x Airflow + Superset + Metabase + Jupyter + Grafana) yang melebihi batas 8 GB Docker Desktop. Selain itu, AWS Glue API penuh hanya tersedia pada LocalStack Pro.
   - *Solusi:* Inti Data Warehouse + LocalStack + ETL otomatis dijalankan ringan pada konfigurasi default (~2 GB RAM), layanan Grafana dipisahkan dengan `profiles: ["bi"]`, dan katalog Glue dipadankan lewat berkas katalog JSON terstruktur di `s3://ptxyz-mining-datalake/glue-catalog/ptxyz_dw_catalog.json`.

---

## 8. Panduan Uji Ulang dari Nol dan Sinkronisasi Fork GitHub

### 8.1 Reproducibility dari Nol (Clean Run)
```powershell
# 1. Hentikan dan hapus volume lama untuk uji dari nol
docker compose down -v

# 2. Jalankan seluruh alur (SQL Server + LocalStack + Schema + ETL/DQ + Validasi + OLAP)
powershell -ExecutionPolicy Bypass -File .\run_all.ps1

# 3. (Opsional) Jalankan ulang validasi SQL secara mandiri
docker compose exec -T sqlserver /opt/mssql-tools18/bin/sqlcmd `
  -S localhost -U sa -P "PTXYZSecure2026!" -d PTXYZ_DataWarehouse -C -N -b -i /tests/validate.sql
```

### 8.2 Menghubungkan ke Fork GitHub Pribadi
1. Buka https://github.com/sains-data/Perancangan-Data-Warehouse-Industri-Pertambangan-PT.XYZ lalu klik tombol **Fork** ke akun GitHub Anda.
2. Arahkan remote `origin` ke repositori fork Anda dan unggah hasil replikasi (pastikan `.env` tidak di-commit ke publik; gunakan `.env.example`):
```powershell
git remote rename origin upstream
git remote add origin https://github.com/<USERNAME_GITHUB_ANDA>/Perancangan-Data-Warehouse-Industri-Pertambangan-PT.XYZ.git
git add docker-compose.yml .env.example init-scripts/init-db.sh docker/etl etl/run_pipeline.py tests/validate.sql tests/olap_queries.sql run_all.ps1 run_all.sh Makefile RUNBOOK.md
git commit -m "Replicate PT XYZ Mining DW with Docker Compose, LocalStack, automated validation, and RUNBOOK"
git push -u origin main
```
