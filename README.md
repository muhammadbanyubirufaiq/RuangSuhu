# RuangSuhu 3.0 — Final Project PID

**End-to-End Data Engineering Pipeline untuk Pemantauan dan Analisis Suhu Ruangan (Historis dan Sensor Simulasi)**

Pengembangan dari Case Based 01, bukan studi kasus baru. Semua layanan lokal, tidak membutuhkan sensor fisik, layanan cloud berbayar, GPU, cluster fisik, Kubernetes, atau Hadoop. Stack: Flask, Python, Kafka, PySpark/Spark Structured Streaming, PostgreSQL, Prefect, Grafana, Docker Compose. Data streaming berasal dari simulator, bukan suhu ruangan saat ini.

## 1. Mulai (Windows)

Prasyarat: Docker Desktop dengan Linux containers/WSL 2, koneksi internet untuk build awal, Python 3 untuk membuat kredensial. Rekomendasi awal untuk laptop RAM 16 GB: WSL/Docker sekitar 8–10 GB jika perlu, ruang disk kosong beberapa GB, tutup aplikasi berat. Kebutuhan aktual dapat berubah sesuai konfigurasi. Tidak perlu instal Java, Kafka, PostgreSQL, Spark, Prefect, Grafana, maupun library Python terpisah di Windows.

1. Ekstrak ZIP seluruhnya dan buka folder `RuangSuhu_v3`.
2. Buka Docker Desktop. Jika versi lama aktif, jalankan stop.bat di folder lama untuk membebaskan port. Versi ini memakai proyek Compose `ruangsuhu-v3` dengan volume dan kredensial baru. Data lama tetap terpisah dan tidak dimigrasikan.
3. Klik dua kali **start.bat** (atau jalankan di CMD).
4. Tunggu build pertama; Docker mengambil image, dependensi dan connector Kafka. Ketika service mulai, impor awal dan simulator berjalan otomatis. Setelah impor, Prefect mendaftarkan jadwal sensor-10min.
5. Buka Grafana dan Prefect. Buka file `.env` dengan Notepad untuk menemukan password admin masing-masing. File ini dibuat secara acak di komputer kalian, tidak ada password bawaan.
6. Jalankan **verify.bat** setelah layanan aktif untuk memeriksa kondisi live; bisa perlu beberapa menit pada startup pertama.

Alternatif dari CMD:
```bat
py -3 scripts\setup_env.py
docker compose up -d --build
docker compose ps
docker compose logs -f workflow stream
```
Tekan Ctrl+C hanya untuk keluar dari tampilan log (layanan tetap berjalan).

| Layanan | URL lokal |
|---|---|
| Grafana utama | http://localhost:3000 (admin + GRAFANA_ADMIN_PASSWORD) |
| Grafana real-time | http://localhost:3000/d/rs-live |
| Grafana historis | http://localhost:3000/d/rs-history |
| Grafana monitoring | http://localhost:3000/d/rs-pipeline |
| Prefect UI | http://localhost:4200 (admin + PREFECT_PASSWORD) |
| Flask API | http://localhost:5000 (endpoint readings memerlukan API_TOKEN) |

Gunakan **stop.bat** atau `docker compose down` untuk menghentikan layanan. **Volume data tetap tersimpan**. Jangan gunakan `down -v` kecuali benar-benar ingin menghapus seluruh data percobaan, checkpoint, dan konfigurasi; simpan evidence lebih dahulu. Jangan hapus volume Kafka saja sambil mempertahankan checkpoint Spark/database. Jangan mengubah dataset snapshot dengan ID yang sama tanpa prosedur versi data baru.

## 2. Arsitektur

```mermaid
flowchart TD
    A[CSV historis dan sampel uji] --> B[Flask REST API]
    B --> C[Prefect impor awal]
    C --> D[(PostgreSQL raw_events arsip)]
    D --> E[PySpark validasi dan ringkasan historis]
    E --> H[(PostgreSQL hasil arsip)]
    H --> G[Grafana Historical]
    S[Simulator Python 6 perangkat] --> K[Kafka sensor-readings]
    K --> T[Spark Structured Streaming]
    T --> R[(PostgreSQL raw_events stream)]
    R --> V[Validasi PySpark dan rekap 1 menit]
    V --> P[(PostgreSQL hasil sensor)]
    P --> L[Grafana Real-Time]
    P -->|processed_readings valid| J[PySpark batch sensor]
    F[Prefect setiap 10 menit] -. memicu .-> J
    J --> M[(PostgreSQL sensor_batch_10m)]
    M --> N[Grafana Pipeline]
```

### Apa yang dijalankan setiap 10 menit?

Arsip PLEIAData berisi 10.000 baris tetap. Setelah sebuah impor sukses, Prefect melewatinya saat layanan dimulai ulang. Sampel baseline dan synthetic adalah pembanding uji. Satu sumber dinamis, simulator Python, memasok data untuk kedua tampilan sensor. Diagram memisahkan kelompok data agar mudah dibaca. Semua tabel berada dalam satu database PostgreSQL.

- **Real-Time** menampilkan perubahan cepat. Spark memeriksa Kafka setiap 15 detik dan menghitung rata-rata per ruang per menit.
- **Pipeline** menampilkan tren yang lebih panjang. Prefect memicu PySpark setiap 10 menit untuk menghitung jumlah, rata-rata, minimum dan maksimum langsung dari pembacaan valid. Dengan enam sensor setiap lima detik, satu interval penuh secara nominal memuat 720 pesan sebelum validasi. Interval pertama bisa parsial.
- **Contoh** Saat flow berjalan pukul 10.12 UTC, pembacaan 10.00 sampai sebelum 10.10 sudah bisa direkap. Data tepat pukul 10.10 masuk interval berikutnya. Setiap run memeriksa seluruh pembacaan valid yang intervalnya selesai. Hanya kelompok ruang dan waktu yang baru atau berubah dikirim ke Spark. Jika tidak ada perubahan, flow selesai dengan nol baris dihitung. Data terlambat dapat memperbaiki hasil terdahulu.
- **Pemeriksaan** Buka Grafana → Pipeline → Rekap sensor per 10 menit. Tunggu interval berakhir dan jadwal selanjutnya, atau jalankan `batch_sensor.bat` setelah batas waktu. Di riwayat batch, `received=0` karena data sudah tersimpan. `processed` menghitung pembacaan yang dihitung ulang.

- **Impor awal via Flask**: REST GET berhalaman, token bearer, pemeriksaan total/next_page, halaman kosong yang sah, skenario timeout/auth. Prefect menjalankan pengambilan data, insert raw, dan Spark ETL sesuai dependensi.
- **Streaming**: simulator 6 perangkat di 3 ruang, mengirim setiap 5 detik. Kafka KRaft single broker, 1 topic/partition. Spark `readStream.format("kafka")` memproses micro-batch, checkpoint persisten, 15 detik trigger. Interval aktual dipengaruhi beban.
- **ETL**: validasi tipe dan range 0–50 °C (asumsi demo), tanggal ISO, perangkat terdaftar, konflik event_id, salinan identik. PySpark join metadata, groupBy, window dan deduplikasi. Konflik mengarantina semua versi termasuk yang muncul sebelumnya; data mentah tetap disimpan.
- **Model**: raw payload/ingest key terpisah dari hasil klasifikasi; view processed_readings dan quarantine; agregasi per ruangan dan jendela 1 menit (stream), 1 jam (historical/baseline).
- **Idempotensi**: raw key CSV diturunkan dari posisi dalam snapshot tetap, Kafka key dari topic/partition/offset. Insert ulang sama tidak menggandakan raw maupun hitungan. Payload yang berbeda dengan key yang sama ditolak. Prefect hanya mempunyai satu deployment batch periodik setiap 10 menit.
- **Monitoring**: Grafana membaca PostgreSQL dengan role read-only; run status, throughput snapshot, latensi klasifikasi pertama, heartbeat stream, serta notifikasi kegagalan lokal. Detail log container dan status/retry Prefect melengkapi dashboard.
- **Security**: API token, database writer/reader terpisah, login Grafana dan basic auth pada Prefect, port UI/API hanya loopback. Tidak ada password dalam source. Broker dan database tidak diterbitkan ke host. Ini konfigurasi pengembangan lokal: koneksi antarlayanan belum TLS, Kafka tidak memakai SASL, dan tidak dirancang untuk akses publik.

## 3. Sumber data

File sumber berasal dari paket Case Based pengguna:
- `data/sampel-data-sensor.csv`: cuplikan PLEIAData 10.000 baris (bukan seluruh dataset).
- `data/relations-sensor.csv`: metadata 90 perangkat dari dataset yang disertakan.
- `data/baseline.json`: sampel lama 1.000 baris yang dipilih setelah penyaringan metadata dan waktu.
- `ruangsuhu/sample_data.py`: 7 baris sintetis dari Case Based.
- `ruangsuhu/simulator.py`: data sintetis kontinu, ID SIM- dan waktu UTC saat diproduksi.

**Atribusi dan lisensi dataset.** Sampel dan metadata berasal dari *PLEIAData* oleh Antonio Martínez Ibarra, Aurora González-Vidal, dan Antonio Skarmeta Gómez (Universidad de Murcia). Sumber: [rekaman dataset di Zenodo](https://doi.org/10.5281/zenodo.7620136) dan [artikel pendamping](https://doi.org/10.1038/s41597-023-02023-3). Lisensi dataset: [Creative Commons Attribution (CC BY), tercantum pada metadata OpenAIRE](https://explore.openaire.eu/search/dataset?pid=10.5281%2Fzenodo.7433380).

Repositori ini menyertakan cuplikan 10.000 baris suhu dan metadata relasi sensor, bukan arsip PLEIAData lengkap. `data/baseline.json` berisi 1.000 baris yang dipilih melalui penyaringan dan dikemas ulang sebagai JSON. Atribusi dan lisensi ini berlaku untuk materi PLEIAData, bukan untuk kode RuangSuhu atau data sintetis.

Data baseline, historical, synthetic, stream dipisahkan dengan kolom source. **Jangan menjumlahkan baseline dengan historical sebagai sampel unik**, karena baseline merupakan bagian dari historical. Dashboard Pipeline menghitung delivery dari semua sumber untuk monitoring proses, bukan jumlah kejadian PLEIAData unik.

Dalam CSV 10.000 baris, 6.649 pembacaan tidak mempunyai relasi perangkat dalam file metadata yang diberikan. Tidak dilakukan pengisian lokasi palsu atau penghapusan saat ingestion. Hasil PySpark dengan aturan v1: baseline 955 valid, 45 invalid, 0 duplikat; 10.000 baris menghasilkan 3.195 valid dan 6.805 invalid. Sebanyak 57 ruang memiliki data valid. Sampel sintetis menghasilkan 4 valid, 2 invalid, 1 duplikat. Hasil tidak merepresentasikan seluruh gedung atau pengukuran saat ini.

## 4. Struktur proyek

| Path | Fungsi |
|---|---|
| compose.yaml, Dockerfile, requirements.txt | Konfigurasi deployment dan dependensi terpilih |
| postgres/schema.sql, init.sh | Model data, roles, grants |
| ruangsuhu/source.py, api.py, acquisition.py | Sumber REST dan ingestion |
| ruangsuhu/integration.py, quality.py | Validasi Case Based dan adapter Spark |
| ruangsuhu/spark_jobs.py | Transformasi, deduplikasi, agregasi dan window Spark |
| ruangsuhu/kafka_io.py, simulator.py, stream.py | Kafka & Structured Streaming |
| ruangsuhu/sensor_batch.py | Deteksi interval yang berubah dan rekap PySpark 10 menit |
| ruangsuhu/db.py, workflow.py | Penyimpanan, orkestrasi dan retry |
| grafana/provisioning, dashboards | Data source dan 3 dashboard otomatis |
| ruangsuhu/verify.py, tests | Uji komponen dan smoke test live |
| scripts | Setup kredensial, connector, generator dashboard |
| docs | Test plan, panduan demo, status verifikasi, laporan teknis |

## 5. Cara menguji dan demonstrasi

Baca `docs/DEMO_DAN_PENGUJIAN.md` untuk urutan lengkap.

```bat
docker compose exec -T workflow python -m unittest discover -s tests -v
docker compose exec -T workflow python -m ruangsuhu.verify --wait 300
docker compose exec -T simulator python -m ruangsuhu.simulator --once --case quality
docker compose exec -T workflow python -m ruangsuhu.workflow --once --dataset baseline --scenario timeout
```

Perintah terakhir **sengaja gagal** setelah retry. Notifikasi akan tampil pada dashboard Pipeline dan hasil baseline sebelumnya tetap ada. Setelah itu jalankan normal:
```bat
docker compose exec -T workflow python -m ruangsuhu.workflow --once --dataset baseline
```

Untuk memeriksa raw/hasil langsung gunakan:
```bat
docker compose exec postgres psql -U rs_admin -d ruangsuhu -c "SELECT * FROM quality_summary ORDER BY source;"
docker compose exec postgres psql -U rs_admin -d ruangsuhu -c "SELECT * FROM room_summary WHERE source='baseline' AND room_id='A-34';"
```
Tidak perlu memasukkan password ke perintah atau laporan. Jangan membagikan `.env`.

## 6. Troubleshooting

- Build gagal: lihat kesalahan pertama di terminal. Pastikan Docker Desktop Linux containers tersedia, internet mengizinkan Docker Hub, Python package registry, dan Maven Central. Connector diverifikasi versi serta SHA-256.
- Port 3000/4200/5000 bentrok: ubah sisi kiri mapping host di compose.yaml, jangan ubah port internal antarservice. Sesuaikan URL host.
- Status starting: jalankan `docker compose ps` dan `docker compose logs --tail=100 postgres kafka prefect workflow stream grafana`.
- Grafana historis tidak ada titik: pilih tanggal 31 Desember 2021 (dashboard sudah diberi rentang data historis). Mode historical bukan tanggal hari ini.
- Lupa kredensial: lihat .env yang sama. Mengganti .env tidak otomatis merotasi password yang sudah tersimpan pada volume.
- Data stream bertambah terus: hentikan simulator/stack sesudah demo. Ini prototipe bounded-size; snapshot stream dihitung ulang tiap micro-batch agar konflik terlambat tercermin. Untuk skala produksi perlu strategi state/retensi yang lebih efisien.

## 7. Cloud adaptation (desain, bukan deployment yang telah dilakukan)

Flask/producer/Spark/Prefect dapat dikemas sebagai workload container, Kafka sebagai broker managed, PostgreSQL sebagai DB managed, Grafana dashboard internal. Ganti network lokal dengan private subnet/VPC, TLS, secret manager, role service, checkpoint object storage, dan scale Spark worker sesuai beban. Tidak perlu cloud untuk menjalankan proyek ini.

## 8. Referensi teknologi

- Kafka 3.9: https://kafka.apache.org/39/getting-started/quickstart/
- Spark Structured Streaming Kafka guide: https://spark.apache.org/docs/3.5.5/structured-streaming-kafka-integration.html
- Prefect: https://docs.prefect.io/v3/
- Grafana PostgreSQL: https://grafana.com/docs/grafana/latest/datasources/postgres/configure/
- Docker Compose: https://docs.docker.com/compose/

Baca status pengujian aktual di `docs/STATUS_VERIFIKASI.md`.
