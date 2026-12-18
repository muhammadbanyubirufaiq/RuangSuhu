# Demo dan pengujian RuangSuhu 3.0

## Demo langsung (disarankan 10–15 menit, sesuai slot dosen)
1. Jelaskan kasus IoT suhu, sumber PLEIAData, relasi perangkat dan data simulator.
2. Tunjukkan `docker compose ps` dan diagram arsitektur README.
3. Di Prefect, bedakan RuangSuhu Initial Import dari deployment sensor-10min. Buka Deployments → sensor-10min → Run. Di Grafana Pipeline, lihat riwayat batch dan rekap per ruang.
4. Tunjukkan data mentah dan hasil klasifikasi di Grafana Pipeline. Konfirmasi baseline 1.000 → 955, A-34 16 pembacaan, 21,81 °C. Tunjukkan 10.000 baris dan ketidaklengkapan metadata.
5. Buka dashboard historis 31 Des 2021 dan real-time simulasi. Tunjukkan Kafka + stream log:
   `docker compose logs --tail=25 simulator stream`.
6. Inject fault stream: `docker compose exec -T simulator python -m ruangsuhu.simulator --once --case quality`.
   Setelah micro-batch, expect delta 7 raw: +1 valid, +3 invalid, +1 duplicate, +2 conflict. Simulator normal mungkin tetap menambah data valid; bedakan berdasarkan status.
7. Demonstrasikan retry impor manual yang sengaja gagal: `docker compose exec -T workflow python -m ruangsuhu.workflow --once --dataset baseline --scenario timeout`.
   Prefect menampilkan task Failed setelah retry; Grafana menampilkan notifikasi. Ulangi perintah dengan --scenario normal. Uji ini khusus jalur impor. Tidak mengubah dataset baseline.
8. Tunjukkan cara menjalankan verify.bat untuk bukti integrasi, autentikasi, kontrol baca, hasil pemrosesan, metrik.
9. Jelaskan keterbatasan single laptop, data sintetis, snapshot kecil, tanpa cloud/TLS produksi.

## Pembuktian batch sensor

Nyalakan sistem setidaknya 15 menit sebelum demo. Setelah interval pertama berakhir, klik batch_sensor.bat. Catat window_start, samples dan updated_at di Grafana Pipeline. Klik lagi tanpa perubahan pada interval selesai. Riwayat menampilkan nol baris dihitung dan updated_at tetap. Setelah batas 10 menit berikutnya, jalankan lagi untuk melihat interval baru. Perubahan juga dapat terjadi akibat keterlambatan pemrosesan.

Contoh narasi: “CSV diimpor sekali. Setelah itu, enam sensor simulasi mengirim data ke Kafka. Spark menyimpan hasil pemeriksaan di PostgreSQL. Prefect menjadwalkan perhitungan dari data sensor yang terkumpul. Karena itu, rekap bertambah sementara jumlah arsip tetap 10.000.”

Untuk menjalankan batch manual dari CMD:
```bat
docker compose exec -T workflow python -m ruangsuhu.workflow --sensor-batch
```

## Matriks pengujian

| ID | Aspek | Skenario | Ekspektasi | Cara memeriksa |
|---|---|---|---|---|
| B1 | Batch sensor | Ulangi tanpa perubahan | Rekap identik, processed=0 | Grafana Pipeline |
| B2 | Batch sensor | Tunggu interval berikutnya | Rekap baru tanpa mengubah arsip | sensor_batch_10m |
| F1 | Functional | API halaman normal dan kosong | Total lengkap, pengambilan berhenti di null | test_core & log |
| F2 | Functional | Workflow normal | Raw tersimpan; Spark memvalidasi; status Completed | screenshot Prefect |
| I1 | Integration | Verify semua layanan | Baseline, historical, synthetic, stream ada dan Grafana health OK | output verify |
| I2 | Integration | Kafka → Spark → PostgreSQL | Data stream valid dan windows bertambah | log dan dashboard |
| Q1 | Data quality | Baseline | 1000/955/45/0, A-34 21,81 | test_spark dan dashboard |
| Q2 | Data quality | Full CSV | 10k raw, 3195 valid, 6805 invalid | output verify |
| Q3 | Data quality | Synthetic 7 rows | 4 valid, 2 invalid, 1 duplicate | dashboard |
| Q4 | Data quality | Inject quality events | invalid, duplicate, conflict terdeteksi; seluruh versi konflik ditolak | screenshot Pipeline |
| P1 | Performance | Bandingkan 1.000 dan 10.000 baris | catat elapsed_ms, processed/elapsed, kondisi mesin | query pipeline_runs |
| P2 | Performance | Aliran kontinu | catat latensi klasifikasi pertama & throughput snapshot | grafik Grafana |
| R1 | Failure handling | API timeout page 2 | retry, Failed, notifikasi, hasil sebelumnya tetap | Prefect + Grafana |
| R2 | Failure handling | Restart streaming | checkpoint, raw key idempotent, stream melanjutkan | output setelah restart |
| S1 | Security | API tanpa token/salah | HTTP 401 | test & verify |
| S2 | Security | DB reader mencoba DELETE | SQLSTATE 42501; write ditolak | verify |
| S3 | Security | Login Grafana dan Prefect | Tanpa kredensial API administratif ditolak; login yang benar diterima | screenshot tanpa kredensial |

### Performance
Tabel pipeline_runs secara otomatis mencatat elapsed_ms, processed, received. Metric throughput = processed * 1000 / elapsed_ms. Latensi pertama = first_processed_at - received_at (bukan latensi jaringan IoT). Catat kondisi laptop, jumlah data, waktu eksekusi, dan lakukan beberapa run pembanding. Hindari menyimpulkan performa Spark terdistribusi karena local mode.

```sql
SELECT source, component, processed, received, round(elapsed_ms::numeric,2) AS ms,
       round((processed * 1000.0 / nullif(elapsed_ms,0))::numeric,2) AS rows_per_second
FROM pipeline_runs
WHERE status='success' AND source IN ('baseline','historical')
ORDER BY started_at DESC;
```

### Restart (tanpa hapus data)
```bat
docker compose stop stream
docker compose start stream
docker compose logs --tail=50 stream
docker compose exec -T workflow python -m ruangsuhu.verify --wait 180
```
Saat stream berhenti, Kafka menampung pesan sesuai retensi. Hindari menghapus volume Kafka/checkpoint. Verifikasi adanya raw key unik dan data kembali bertambah.

### Bukti pengujian
Simpan screenshot/log tanpa password, token, atau secret. Catat expected vs actual; jika gagal, tulis penyebab dan perbaikan, jangan menyatakan lulus tanpa bukti. Semua anggota harus memahami code dan keputusan teknis, bukan hanya hasil visual.
