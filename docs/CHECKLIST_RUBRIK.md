# Pemetaan instruksi Final Project

| Bagian | Implementasi | Bukti yang dipersiapkan |
|---|---|---|
| A Data acquisition | Impor awal dari Flask REST dan aliran simulator Kafka | API log, Kafka producer/consumer, struktur data |
| B Modeling/storage | PostgreSQL raw_events, devices/rooms, event_results, summary/windows dan view | schema, query sebelum/sesudah |
| C ETL/data quality | PySpark strict validation, metadata join, dedup/conflict | baseline, full CSV, synthetic & stream fault |
| D Batch/stream | PySpark rekap sensor 10 menit dari PostgreSQL, Spark Kafka readStream/foreachBatch, time windows | Spark log, hasil PostgreSQL |
| E Orchestration | Prefect task dependencies, jadwal 10 min, retries, status, notifikasi lokal | Prefect UI & failure |
| F Serving | 3 dashboard Grafana auto provisioning | screenshot dashboard real |
| G Deployment | Docker Compose, healthchecks, volumes, localhost, deps pinned; cloud adaptation di README | compose ps, installation guide |
| H Monitoring/Error | Application Logging, status, throughput, latency, heartbeat, notices | Grafana pipeline, logs |
| Security | Token API, DB roles, Grafana & Prefect login, private container ports, generated secrets | verify + config |
| 6 pengujian | Test core, Spark, verify & skenario demo | tabel hasil aktual + analisis |
| Repository | Folder modular, dokumentasi, .gitignore, data sample, konfigurasi | repository accessible |
| Presentasi | Demo langsung sesuai daftar dosen | jalankan sistem & Q/A |

