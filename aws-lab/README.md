# AWS Cloud Simulation Lab (LocalStack)

Folder opsional ini berisi bukti latihan simulasi layanan AWS secara lokal menggunakan **LocalStack 3.8** dan **Docker Compose** yang terintegrasi langsung dengan Data Warehouse PT. XYZ.

## Ringkasan 5 Layanan AWS yang Disimulasikan
1. **Amazon S3 (`s3://ptxyz-mining-datalake`):** Menyimpan 3 berkas CSV mentah pada prefix `raw/`, katalog metadata pada `glue-catalog/`, log eksekusi pada `logs/`, serta berkas reject DQ pada `rejects/`.
2. **AWS Lambda (`ptxyz-s3-dq-validator`):** Fungsi Python 3.12 yang di-deploy nyata di LocalStack dan dieksekusi untuk memverifikasi kelengkapan 3 berkas landing di S3 (`statusCode: 200`, `status: VALIDATED`).
3. **Amazon EventBridge (`ptxyz-daily-etl-schedule`):** Rule penjadwalan harian `rate(1 day)` dengan target ARN fungsi Lambda serta publikasi event `RawDatasetLandedInS3` (`FailedEntryCount: 0`).
4. **Amazon RDS (Padanan SQL Server 2022):** Engine relasional tercontainerisasi (`ptxyz_sqlserver:1433`, database `PTXYZ_DataWarehouse`) sebagai target Star Schema sesuai ketentuan normatif README.
5. **AWS Glue (Padanan Data Catalog & ETL):** Metadata katalog `ptxyz_dw_catalog` dipublikasikan ke `s3://ptxyz-mining-datalake/glue-catalog/ptxyz_dw_catalog.json` (padanan setara karena endpoint Glue penuh hanya tersedia di LocalStack Pro).

Bukti keluaran JSON lengkap tersimpan pada `localstack_proof.json` dan visualisasinya pada `../screenshots/03_bukti_aws_localstack.png`.
