# RuangSuhu — Perancangan dan Implementasi End-to-End Data Engineering Pipeline untuk Pemantauan Suhu Ruangan


## 1. Latar belakang, permasalahan dan tujuan
Sistem pemantauan suhu menghasilkan pembacaan berkala dari banyak perangkat. Data yang tidak lengkap, duplikat, konflik identitas, dan sensor tanpa metadata dapat menghasilkan ringkasan ruang yang keliru. Case Based 01 sebelumnya mengintegrasikan Flask REST API dengan metadata SQLite dan menghitung rata-rata suhu secara manual. RuangSuhu 3.0 menambahkan ingest batch dan streaming, pemrosesan Spark, penyimpanan permanen, orkestrasi, keamanan, monitoring, dan dashboard terintegrasi. Tujuan: mengolah data historis maupun aliran sintetis, menjaga keterlacakan raw hingga hasil, menampilkan indikator bagi pengguna, dan membuktikan pengendalian kegagalan.

## 2. Sumber dan karakteristik data
PLEIAData cuplikan 10.000 baris suhu dan relasi 90 perangkat disertakan. Field sumber IDdevice, Date dan V2 dipetakan ke device_id, timestamp dan temperature; event_id P- dibentuk deterministik dari ID perangkat serta teks waktu asli, bukan ID asli sumber. Sampel baseline 1.000 baris dipertahankan sebagai regresi. 6.649 baris pada cuplikan tidak cocok dengan metadata yang tersedia; seluruh 10.000 tetap masuk penyimpanan raw. Data streaming dibuat oleh simulator Python enam perangkat di tiga ruang, timestamp UTC, setiap lima detik; tidak diklaim sebagai pengukuran fisik. Sumber historis, baseline, sintetis dan stream terpisah agar tidak dicampurkan.

## 3. Arsitektur dan pemilihan teknologi
Gunakan diagram dalam README. Flask dipertahankan karena kontrak API lama dapat digunakan kembali. Kafka single broker KRaft menerima dan menyimpan pesan kontinu. PySpark local mode membuktikan transformasi batch dan Structured Streaming tanpa cluster fisik; Spark melakukan join metadata, deteksi konflik, deduplikasi, agregasi dan window. PostgreSQL menyimpan raw dan hasil terstruktur, dengan query SQL untuk Grafana. Prefect mengatur dependensi dan scheduling, retry dan status workflow. Grafana digunakan untuk visualisasi sekaligus monitoring, sehingga tidak perlu dashboard kustom tambahan. Docker Compose menyediakan satu konfigurasi seluruh layanan, private networking, persistent volumes, health checks dan reproduksibilitas.

## 4. Model data
- rooms(room_id PK, room_name); devices(device_id PK, room_id FK).
- raw_events(raw_id PK, source, ingest_key, payload, received_at, first_processed_at); UNIQUE(source, ingest_key).
- event_results(raw_id PK/FK, event_id, device_id, room_id, timestamp, temperature, status, reason).
- room_summary(source, room_id, count, average, minimum, maximum).
- room_windows(source, room_id, window_start, window_end, count, average, minimum, maximum).
- sensor_batch_10m dengan kunci gabungan room_id dan window_start, akhir interval, jumlah, rata-rata, minimum, maksimum, sidik data dan waktu pembaruan.
- pipeline_runs dan notifications untuk status, metrik dan pemberitahuan.

Data mentah dipisah dari hasil. Payload asli yang diterima API/Kafka tetap dapat ditelusuri. Data valid diakses via view processed_readings; data bermasalah via quarantine.

## 5. Implementasi proses
Impor awal: Prefect acquire mengambil halaman API sampai next_page=null dan jumlah sesuai total, load raw menyimpan data per key deterministik, Spark ETL memproses raw snapshot, hasil dipublikasikan ke database secara atomik per sumber. Status sukses per sumber mencegah impor ulang saat restart. Timeout memicu retry dan tidak mengganti laporan lengkap sebelumnya.

Stream: simulator menghasilkan pesan, Kafka menerima topic sensor-readings, Spark readStream memicu foreachBatch dan menyimpan pesan berdasarkan topic/partition/offset, kemudian melakukan transformasi dan agregasi satu menit. Checkpoint persisten memungkinkan kelanjutan offset. Pada cakupan demo kecil, snapshot stream dihitung ulang tiap micro-batch supaya konflik terlambat membatalkan versi valid terdahulu. Penyimpanan raw idempotent; re-run snapshot tidak menggandakan data.

Batch sensor: Prefect memicu PySpark setiap sepuluh menit melalui deployment sensor-10min. PostgreSQL menyediakan pembacaan valid dari stream dan mengelompokkan waktu ke interval UTC yang sudah selesai. Aplikasi membandingkan sidik SHA-256 dari pasangan ID dan suhu terurut per ruang dan interval dengan hasil terakhir. PySpark menghitung statistik hanya untuk kelompok baru atau berubah. Rata-rata memakai tiap pembacaan valid sehingga jumlah sampel yang berbeda antar menit tetap diperhitungkan. Jika konflik mengeluarkan seluruh sampel dari sebuah interval, rekap terkait dihapus. Penguncian transaksi mencegah dua batch menulis bersamaan. Kegagalan sebelum commit membatalkan perubahan rekap. Biaya pemindaian data valid tetap bertambah mengikuti riwayat sensor.

Data quality: validasi field wajib, ISO 8601, angka berhingga 0–50 °C (asumsi operasional demo), perangkat dikenal, deteksi konflik untuk event_id yang sama dengan konten berbeda, duplikat identik setelah validasi. Data invalid/conflict tidak masuk rata-rata. Waktu sumber dengan offset dikonversi ke UTC untuk time window; waktu tanpa offset tidak ditebak zonanya.

Serving: Grafana memiliki dashboard real-time, historical analytics, Pipeline & Data Quality.

## 6. Keamanan, infrastruktur dan monitoring
Autentikasi bearer untuk API, kredensial acak .env di luar repository, pengguna PostgreSQL writer dan reader berbeda, login Grafana dan Prefect, UI/API loopback, broker/database internal. Metrik: count, status, throughput snapshot, latensi klasifikasi pertama dan heartbeat. Notifikasi kegagalan tercatat di database dan terlihat di panel Grafana serta log; bukan pengiriman email. Konfigurasi lokal belum TLS/SASL dan bukan deployment publik. Adaptasi cloud memerlukan private network, managed broker/database, secret manager, TLS, checkpoint tahan lama dan resource allocation sesuai beban.

## 7. Pengujian dan evaluasi
Lihat STATUS_VERIFIKASI.md untuk hasil yang telah diukur pada lingkungan pengembangan dan DEMO_DAN_PENGUJIAN.md untuk matriks pengujian laptop. Hasil PySpark:
| Sumber | Raw | Valid | Invalid | Duplikat | Konflik |
|---|---:|---:|---:|---:|---:|
| Baseline | 1000 | 955 | 45 | 0 | 0 |
| Historical | 10000 | 3195 | 6805 | 0 | 0 |
| Sintetis | 7 | 4 | 2 | 1 | 0 |

Baseline A-34: 16 pembacaan dan rata-rata 21,81 °C sesuai Case Based. Target uji injeksi tujuh pesan ke Kafka: +1 valid, +3 invalid, +1 duplikat, +2 konflik. Uji timeout dirancang menghasilkan dua retry, gagal, notifikasi lokal, dan baseline sebelumnya tetap utuh. Uji role reader menolak DELETE. Grafana membaca hasil PostgreSQL yang nyata. Hasil pengujian setempat tidak otomatis sama dengan performa laptop Windows.


## 8. Keterbatasan dan pengembangan
Cuplikan data tidak representatif seluruh gedung dan metadata tidak lengkap. Sensor real-time merupakan simulasi. Spark berjalan local mode; Kafka single broker tanpa high availability. Snapshot stream diproses ulang agar konflik lintas micro-batch ditangani dengan benar; pada skala besar perlu state dan strategi retention/partitioning lebih efisien. Security lokal belum TLS. Pengembangan masa depan dapat menggunakan metadata lengkap, sensor fisik, Spark cluster, dan deployment cloud privat.

## 9. Kesimpulan
RuangSuhu 3.0 mengintegrasikan ingestion batch dan streaming, pemodelan raw/processed, PySpark ETL, orkestrasi, Grafana, monitoring, dan keamanan. Arsip menjadi data awal. Pemantauan satu menit dan analisis sepuluh menit menggunakan aliran sensor yang sama. Pengujian lokal menunjukkan bahwa hasil yang sama dapat dilewati dan konflik terlambat dapat memperbarui rekap. Lingkup pengujian tercantum dalam STATUS_VERIFIKASI.md.

## 10. Referensi
- Martínez Ibarra, A., González-Vidal, A., dan Skarmeta Gómez, A. PLEIAData, https://doi.org/10.5281/zenodo.7620136 ; https://doi.org/10.1038/s41597-023-02023-3.
- Apache Kafka. Quick Start, https://kafka.apache.org/39/getting-started/quickstart/
- Apache Spark. Structured Streaming + Kafka Integration Guide, https://spark.apache.org/docs/3.5.5/structured-streaming-kafka-integration.html
- Prefect documentation, https://docs.prefect.io/v3/
- Grafana PostgreSQL datasource configuration, https://grafana.com/docs/grafana/latest/datasources/postgres/configure/
- Docker Compose documentation, https://docs.docker.com/compose/
