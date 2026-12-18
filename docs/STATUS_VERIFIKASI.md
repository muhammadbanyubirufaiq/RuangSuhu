# RuangSuhu 3.0 — hasil verifikasi lokal

Pengujian pada 17 Desember 2026 menggunakan Python 3.12, Java 21, PostgreSQL 16.2, PySpark 3.5.5, Flask dan Prefect 3.4.22. Database uji terpisah dari data pengguna.

| Pemeriksaan | Hasil |
|---|---|
| python -m unittest discover -s tests -v | 19 tes lulus, termasuk pengujian HTTP dan PySpark |
| Impor melalui Flask, Prefect, PostgreSQL dan PySpark | historical 10.000 baris dengan 3.195 valid, baseline 1.000 dengan 955 valid, synthetic 7 dengan 4 valid |
| Startup kedua pada database yang sama | Tidak memanggil ulang flow impor |
| Batch sensor dengan data terkontrol di PostgreSQL | Dua nilai 21 dan 22 menghasilkan 21,5. Nilai 23 tepat di batas masuk interval berikutnya. Data invalid dan interval berjalan dikecualikan. |
| Pengulangan tanpa perubahan | 0 baris dihitung, 0 rekap ditulis, 0 dihapus |
| Koreksi dua status menjadi conflict | Satu rekap berubah menjadi 22, satu rekap kosong dihapus |
| Prefect Sensor Batch manual | Completed untuk penulisan dan pengulangan tanpa perubahan |
| SQL Grafana sebagai rs_reader | 28 kueri berhasil. Makro filter waktu Grafana diganti dengan TRUE untuk pengujian SQL lokal. |

Pendaftaran jadwal dicek dengan pengganti fungsi serve yang merekam parameter interval 600 detik. Eksekusi terjadwal penuh, Kafka, tampilan Grafana dan delapan layanan Docker Compose secara bersamaan belum diuji ulang pada versi ini. Image aplikasi menggunakan Python 3.11 dan Java 17. Jalankan start.bat lalu verify.bat untuk pengecekan instalasi. Status PENDING berarti verifikasi rekap memerlukan satu interval selesai.
