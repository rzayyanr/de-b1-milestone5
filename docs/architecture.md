# Arsitektur Pipeline Milestone 5

Dokumen ini menjelaskan bentuk akhir mini data platform Kelompok B1, alasan setiap
keputusan teknis, kontrak data antar tahap, dan perilaku sistem saat terjadi kegagalan.

## 1. Posisi Milestone 5 dalam proyek

Empat milestone sebelumnya menghasilkan lapisan yang berdiri sendiri: rancangan
arsitektur dan prototipe Pentaho (M1), ingestion dan data lake (M2), star schema
dan cleansing di pandas (M3), serta dashboard, mutu data, pseudonimisasi, dan RBAC
(M4). Setiap lapisan dijalankan dengan cara berbeda: launcher Windows, notebook
Colab, lalu unggah manual ke Google Sheets.

Akibatnya belum ada satu proses pun yang menjamin urutan, ketergantungan, dan
kesegaran data dari hulu ke hilir. Milestone 5 menutup celah itu tanpa mengubah
hasil analitik: seluruh KPI tetap 23.369 mahasiswa aktif, rata-rata 75,72,
late submission rate 30,01 persen, dan pass rate 57,67 persen.

## 2. Komponen dan tanggung jawab

| Lapisan | Komponen | Tanggung jawab | Batas kegagalan |
|---|---|---|---|
| Sumber | `data/source/*.csv` | 4 berkas OULAD, tidak diubah | berkas hilang, kosong, atau kolom wajib tidak lengkap |
| Orkestrasi | `src/main_flow.py` | urutan empat task, retry, penjadwalan enam jam | kegagalan task menghentikan task berikutnya |
| Ingestion | `src/tasks_ingest.py` | validasi skema, batch id, manifest, karantina | baris corrupt dipisahkan, berkas hilang memicu retry lalu gagal |
| Transformasi | `src/tasks_transform.py` | cleansing, star schema, pseudonimisasi | nilai tidak sah menghentikan flow dengan pesan jelas |
| Mutu data | `src/tasks_quality.py` | 14 pemeriksaan dan gerbang publikasi | satu FAIL memblokir task load |
| Penyimpanan | `src/tasks_load.py` | SQLite DWH, CSV final, tabel RBAC, Google Sheets | sinkronisasi Sheets diulang dua kali, SQLite tetap tersimpan |
| Penyajian | Looker Studio | dashboard membaca Google Sheets | data tidak segar bila sinkronisasi gagal |

## 3. Alur data satu run

1. `ingest_raw_data` membuat `batch_<YYYYmmdd_HHMMSS>`, memeriksa empat berkas
   wajib beserta kolomnya, memisahkan baris `score` yang tidak bisa dikonversi
   ke `data/quarantine/`, lalu menulis CSV bersih dan `_manifest.json`.
2. `transform_and_mask` membaca batch tersebut, menerapkan aturan cleansing M3,
   membentuk satu tabel fakta dan tiga dimensi, mengganti `id_student` dengan
   pseudonim, lalu menulis hasil ke `data/raw/batch_<id>/staged/`.
3. `data_quality_gate` menjalankan 14 pemeriksaan pada hasil staging, menulis
   `dq_report.csv`, dan menghentikan flow bila ada baris FAIL.
4. `load_to_warehouse_and_dashboard` menyalin CSV final ke `data/warehouse/`,
   menulis empat tabel ke `oulad_dwh.db`, membuat tabel simulasi RBAC, lalu
   menyinkronkan empat tabel ke Google Sheets per 25.000 baris.

DataFrames besar tidak dikirim antar task lewat XCom. Antar task hanya berpindah
path direktori dan metadata ringkas (jumlah baris yang diharapkan), sedangkan isi
tabel dibaca ulang dari berkas. Pola ini menjaga memori Prefect tetap kecil dan
membuat setiap tahap bisa diperiksa manual.

## 4. Kontrak data

Masukan wajib, sesuai `REQUIRED_FILES` di `src/config.py`:

| Berkas | Kolom wajib |
|---|---|
| `studentAssessment.csv` | `id_assessment`, `id_student`, `date_submitted`, `is_banked`, `score` |
| `studentInfo.csv` | `code_module`, `code_presentation`, `id_student`, `gender`, `region`, `highest_education`, `imd_band`, `age_band`, `final_result` |
| `assessments.csv` | `code_module`, `code_presentation`, `id_assessment`, `assessment_type`, `date`, `weight` |
| `courses.csv` | `code_module`, `code_presentation`, `module_presentation_length` |

Keluaran star schema:

| Tabel | Kolom | Grain |
|---|---|---|
| `fact_student_assessment` | `fact_id`, `assessment_id`, `student_id`, `course_id`, `date_submitted`, `is_late`, `score`, `weighted_score` | satu pengumpulan asesmen oleh satu mahasiswa |
| `dim_student` | `student_id`, `gender`, `region`, `highest_education`, `imd_band`, `age_band`, `final_result` | satu mahasiswa |
| `dim_course` | `course_id`, `code_module`, `code_presentation`, `module_presentation_length` | satu modul per periode |
| `dim_assessment` | `assessment_id`, `course_id`, `assessment_type`, `due_day`, `assessment_weight` | satu asesmen |

`course_id` dibentuk dari `code_module + "_" + code_presentation`. `is_late`
bernilai 1 bila `date_submitted` melewati `due_day`. `weighted_score` adalah
`score * assessment_weight / 100`.

## 5. Empat belas pemeriksaan mutu

1. Baris fakta sama dengan baris `studentAssessment` bersih.
2. `fact_id` unik.
3. `student_id` di dimensi unik dan bebas tabrakan hash.
4. `course_id` unik di `dim_course`.
5. `assessment_id` unik di `dim_assessment`.
6. Grain `assessment_id + student_id` unik.
7. FK `student_id` valid di `dim_student`.
8. FK `course_id` valid di `dim_course`.
9. FK `assessment_id` valid di `dim_assessment`.
10. FK `course_id` di `dim_assessment` valid.
11. Tidak ada NaN pada tabel fakta.
12. `score` berada pada rentang 0 sampai 100.
13. `is_late` hanya bernilai 0 atau 1.
14. `weighted_score` tidak melebihi `score`.

## 6. Keputusan teknis dan alasannya

| Keputusan | Alternatif | Alasan |
|---|---|---|
| Prefect 3 sebagai orkestrator | Airflow, cron, Task Scheduler | Berjalan sebagai pustaka Python, menyediakan retry, log per task, dan antarmuka pemantauan tanpa konfigurasi cluster. Airflow butuh metastore dan waktu start panjang, berisiko saat demo. |
| Docker Compose dua service | satu container, atau run lokal | Memisahkan server Prefect dan runner pipeline, sehingga UI tetap hidup saat pipeline dijalankan ulang. |
| Sumber CSV langsung | PostgreSQL dan MinIO seperti M2 | Demo tidak boleh bergantung pada layanan yang bisa mati. Struktur zona, manifest, dan karantina tetap dipertahankan agar konsepnya sama. |
| Transformasi di modul Python | notebook Colab | Pipeline harus bisa dipanggil otomatis oleh orkestrator. Aturan cleansing M3 dipindahkan apa adanya. |
| SQLite sebagai data warehouse | PostgreSQL | Cukup untuk 173.912 baris, tidak butuh service tambahan, dan mudah diperiksa saat demo. |
| Google Sheets sebagai tujuan publikasi | BigQuery, database | Dashboard M4 sudah memakai Sheets, sehingga penulisan ke Sheets membuat dashboard ikut terbarui tanpa mengubah konfigurasi Looker Studio. |
| Gerbang mutu memblokir publikasi | publikasi tetap jalan dengan peringatan | Data buruk tidak boleh tampil di dashboard pimpinan. Kegagalan lebih baik terlihat di pipeline. |
| Pseudonim SHA-256 dipotong 8 heksadesimal | UUID acak, enkripsi | Cukup untuk memutus identitas sambil menjaga bentuk kunci yang mudah dibaca. Batas 32 bit dicatat di bagian 9. |

## 7. Perilaku saat terjadi kegagalan

| Kejadian | Terdeteksi di | Perilaku sistem | Bukti |
|---|---|---|---|
| Berkas sumber hilang | task 1 | retry 3 kali dengan jeda 5 detik, lalu gagal dengan pesan menyebut berkasnya | `tests/test_error_handling.py`, skenario 2 |
| Berkas sumber kosong | task 1 | `ValueError` sebelum batch ditulis | kode `tasks_ingest.py` |
| Kolom wajib tidak lengkap | task 1 | `ValueError` berisi daftar kolom yang hilang | kode `tasks_ingest.py` |
| Baris corrupt (skor bukan angka) | task 1 | baris dipindah ke `data/quarantine/`, run tetap SUCCESS | `docs/test_evidence/03_quarantine_corrupt_data.png` |
| Nilai di luar rentang | task 3 | `ValueError`, tahap load tidak dijalankan | `dq_report.csv` |
| Kredensial Sheets tidak ada | task 4 | sinkronisasi dilewati, SQLite dan CSV tetap diperbarui | log `[GSHEETS SKIP]` |
| Unggahan Sheets terputus | task 4 | retry 2 kali dengan jeda 5 detik | konfigurasi task |

## 8. Kontrol pengulangan dan idempotensi

Batch id dibentuk dari timestamp saat ingestion, sehingga setiap run menghasilkan
folder batch baru dan riwayat mentah tetap utuh. Tahap hilir menimpa hasil
sebelumnya: CSV warehouse disalin ulang, empat tabel SQLite ditulis dengan
`if_exists="replace"`, dan setiap spreadsheet dibersihkan sebelum diisi ulang.
Konsekuensinya, menjalankan pipeline dua kali pada sumber yang sama tidak
menggandakan baris di warehouse maupun di dashboard, tetapi folder `data/raw`
akan bertambah satu batch per run.

## 9. Batas kemampuan yang diakui

1. Pseudonim memakai 8 heksadesimal (32 bit). Untuk 28.785 mahasiswa, peluang
   tabrakan secara teori sekitar 10 persen; data aktual lolos uji keunikan.
2. Publikasi ke Google Sheets dibatasi kuota API dan jumlah sel. Untuk volume
   jauh lebih besar, tujuan publikasi perlu dipindah ke BigQuery.
3. Pipeline belum inkremental. Setiap run memproses ulang seluruh berkas sumber.
4. Uji beban menggandakan berkas mentah, tetapi deduplikasi grain mengembalikan
   jumlah baris fakta ke 173.912, sehingga yang terukur adalah ketahanan baca
   berkas dan konsumsi memori, bukan throughput baris baru.
5. Prefect berjalan pada satu mesin dengan satu worker, belum memakai worker
   terpisah atau queue.
6. Zona waktu cron mengikuti container, yaitu UTC, sehingga jadwal enam jam
   tidak bergeser tetapi jam eksekusinya bukan WIB.
7. Tabel RBAC masih berupa pemetaan simulasi (`map_advisor_student.csv`,
   `map_lecturer_course.csv`), belum diterapkan sebagai row-level security di BI.
