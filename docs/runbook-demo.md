# Runbook Demo Lima Menit

Panduan singkat untuk presentasi Senin. Semua perintah dijalankan dari akar repositori.

## Sebelum masuk kelas

1. Nyalakan Docker Desktop, tunggu sampai status hijau.
2. Jalankan `docker compose up -d --build`, lalu buka `http://localhost:4200`.
3. Buka dashboard Looker Studio dan tab Google Sheets di browser.
4. Buka terminal dengan ukuran font besar, folder repositori aktif.
5. Siapkan cadangan tanpa Docker: `.venv/Scripts/python.exe src/main_flow.py --once`.
6. Kalau jaringan kampus bermasalah, siapkan tangkapan layar di `docs/test_evidence/`.

## Urutan demo

| Waktu | Yang dilakukan | Yang dikatakan |
|---|---|---|
| 0:00 | Tunjukkan diagram arsitektur di `docs/diagram/arsitektur-m1-m5.png` | Empat berkas CSV masuk ke flow Prefect di dalam Docker, melewati gerbang mutu, lalu berakhir di SQLite, Google Sheets, dan Looker Studio. |
| 0:40 | Buka Prefect UI, tab Deployments | Deployment `oulad-end-to-end-m5` aktif dengan jadwal enam jam, jadi pipeline berjalan sendiri tanpa disentuh. |
| 1:10 | `docker compose exec pipeline-runner python src/main_flow.py --once` | Jalankan satu siklus penuh. Empat task muncul berurutan di tab Runs. |
| 2:00 | Buka run yang selesai, tunjuk log per task | Ingesti membaca 173.912 baris asesmen, transformasi membentuk star schema dan menyamarkan identitas, gerbang mutu meloloskan 14 pemeriksaan, lalu pemuatan menulis SQLite dan Sheets. |
| 3:00 | Tunjukkan `data/warehouse/dq_report.csv` dan `oulad_dwh.db` | Semua 14 pemeriksaan PASS, fakta 173.912 baris, dimensi mahasiswa 28.785. |
| 3:40 | Buka Google Sheets, lalu refresh Looker Studio | KPI tetap 23.369 mahasiswa aktif, rata-rata 75,72, pass rate 57,67 persen. Angka ini sama dengan Milestone 4, jadi orkestrasi tidak mengubah hasil analitik. |
| 4:20 | Jalankan `python tests/test_error_handling.py` | Skenario satu menyuntikkan lima baris skor rusak dan baris itu pindah ke karantina. Skenario dua menyembunyikan satu berkas sumber, task ingest mencoba tiga kali lalu berhenti dengan pesan jelas. |
| 4:50 | Tutup dengan satu kalimat | Pipeline berjalan otomatis, hasilnya terverifikasi, dan kegagalan tertangani tanpa menghentikan data yang sudah bersih. |

## Pertanyaan yang mungkin muncul

**Kenapa Prefect, bukan Airflow?**
Prefect berjalan sebagai pustaka Python dan menyediakan retry, log per task, serta UI tanpa cluster. Airflow butuh metastore dan waktu start panjang, berisiko saat demo.

**Kenapa datanya disimpan ke SQLite dan Google Sheets sekaligus?**
SQLite menjadi bukti data warehouse yang bisa diperiksa dengan SQL, sedangkan Google Sheets adalah sumber yang sudah dipakai dashboard Milestone 4. Menulis ke Sheets membuat dashboard ikut terbarui tanpa mengubah konfigurasi.

**Apa yang terjadi kalau data sumber rusak?**
Baris yang skornya bukan angka dipisahkan ke `data/quarantine/` beserta berkasnya, dan pipeline tetap selesai. Kalau nilainya lolos sebagai angka tetapi di luar rentang, gerbang mutu menghentikan publikasi.

**Kenapa baris fakta tetap 173.912 pada uji 3x dan 5x?**
Transformasi mendeduplikasi pada grain `assessment_id + student_id`, jadi penggandaan berkas kembali ke jumlah unik. Yang terukur adalah ketahanan baca berkas dan kenaikan RAM dari 218 ke 324 MB, bukan throughput baris baru. Ini keterbatasan uji yang kami akui.

**Bagaimana identitas mahasiswa dilindungi?**
`id_student` diganti `STU_` ditambah 8 heksadesimal SHA-256, dan tabel pemetaan hanya tersimpan lokal, tidak ikut ke Google Sheets maupun repositori. Batasnya, 8 heksadesimal berarti 32 bit, cukup untuk prototipe tetapi untuk produksi hash perlu diperpanjang.

**Di mana RBAC-nya?**
Tabel `map_advisor_student.csv` dan `map_lecturer_course.csv` menjadi dasar pembatasan akses, dan di Milestone 4 sudah dibuat tiga laporan terpisah untuk dekan, dosen pengampu, dan dosen wali.

**Apa yang belum dikerjakan?**
Pipeline belum inkremental, Sheets dibatasi kuota, dan cron memakai zona waktu container (UTC).
