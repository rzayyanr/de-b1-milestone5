# Pipeline End-to-End Monitoring Performa Akademik Mahasiswa

Proyek UAS mata kuliah Data Engineering, Kelompok B1, Program Studi Sistem Informasi UPNVJ.

Repositori ini berisi pipeline data end-to-end untuk domain Sistem Informasi Akademik.
Data mentah OULAD diolah otomatis dari berkas CSV menjadi data warehouse star schema,
diperiksa mutunya, lalu dipublikasikan ke Google Sheets sebagai sumber dashboard
Looker Studio. Seluruh tahap dijalankan oleh satu flow Prefect yang dijadwalkan
setiap 6 jam.

![Diagram arsitektur](docs/diagram/arsitektur-m1-m5.png)

## Ringkasan hasil

| Ukuran | Hasil |
|---|---|
| Sumber | 4 berkas CSV OULAD, 206.733 baris |
| Tabel fakta | `fact_student_assessment` 173.912 baris, 8 kolom |
| Tabel dimensi | `dim_student` 28.785, `dim_course` 22, `dim_assessment` 206 |
| Pemeriksaan mutu data | 14 pemeriksaan, seluruhnya PASS |
| Mahasiswa aktif (dashboard) | 23.369 |
| Rata-rata skor | 75,72 |
| Pass rate | 57,67 persen |
| Late submission rate | 30,01 persen |
| Orkestrator | Prefect 3.1.12 |
| Penjadwalan | `0 */6 * * *` (setiap 6 jam) |

Angka dashboard di atas identik dengan Milestone 4, sehingga penambahan orkestrasi
dan pengujian pada Milestone 5 tidak mengubah satu pun hasil analitik.

## Alur pipeline

Satu flow `OULAD_Academic_End_to_End_Pipeline` berisi empat task yang berjalan berurutan.

| Task | Berkas | Isi | Perilaku gagal |
|---|---|---|---|
| `1_Ingest_Raw_Data` | `src/tasks_ingest.py` | validasi berkas dan kolom wajib, batch id, manifest, pemisahan baris corrupt | retry 3 kali (jeda 5 detik) |
| `2_Transform_StarSchema_and_Masking` | `src/tasks_transform.py` | cleansing, star schema, pseudonimisasi SHA-256, key table | gagal menghentikan flow |
| `3_Data_Quality_Gate` | `src/tasks_quality.py` | 14 pemeriksaan mutu dan relasi antar tabel | ada FAIL berarti publikasi diblokir |
| `4_Load_Warehouse_and_Dashboard` | `src/tasks_load.py` | SQLite data warehouse, tabel RBAC, sinkronisasi Google Sheets | retry 2 kali (jeda 5 detik) |

Detail rancangan, alasan pemilihan tools, dan perilaku saat kegagalan ada di
[`docs/architecture.md`](docs/architecture.md). Panduan demo lima menit ada di
[`docs/runbook-demo.md`](docs/runbook-demo.md).

## Struktur folder

```
de-b1-milestone5/
  src/
    config.py             path data, daftar kolom wajib, ID Google Sheets
    main_flow.py          flow Prefect empat task dan penjadwalan
    tasks_ingest.py       task 1: ingestion ke zona raw dan karantina
    tasks_transform.py    task 2: cleansing, star schema, masking PII
    tasks_quality.py      task 3: data quality gate 14 pemeriksaan
    tasks_load.py         task 4: SQLite, tabel RBAC, sinkronisasi Sheets
  tests/
    test_error_handling.py  dua skenario kegagalan (corrupt rows, source hilang)
    test_stress.py          uji beban 1x, 3x, 5x skala
  docs/
    architecture.md       dokumen arsitektur dan keputusan teknis
    runbook-demo.md       langkah demo dan antisipasi pertanyaan
    diagram/              diagram arsitektur M1-M5 (PNG hasil ekspor dan berkas .drawio)
    test_evidence/        tangkapan layar hasil uji Orang 2
  data/
    source/               4 CSV OULAD yang dipakai pipeline
    raw/                  hasil ingestion (dibuat saat run, tidak masuk git)
    quarantine/           baris corrupt (dibuat saat run, tidak masuk git)
    warehouse/            SQLite dan CSV final (dibuat saat run, tidak masuk git)
  credentials/            kunci service account Google Sheets (tidak masuk git)
  docker-compose.yml      prefect-server dan pipeline-runner
  Dockerfile              image Python 3.11 untuk kedua service
  requirements.txt        dependensi Python
```

## Prasyarat

**Jalur utama (Docker):** Docker Desktop sudah terpasang dan berjalan.

**Jalur cadangan (tanpa Docker):** Python 3.11 dan Git. Python 3.12 ke atas belum
diuji untuk kombinasi `prefect==3.1.12`.

Berkas sumber sudah ada di `data/source/`, jadi tidak perlu mengunduh ulang.
Dataset asli tersedia di [Kaggle OULAD](https://www.kaggle.com/datasets/mexwell/open-university-learning-analytics)
dengan lisensi CC BY 4.0.

## Menjalankan dengan Docker

```bash
# 1. Bangun image dan nyalakan Prefect server serta runner
docker compose up -d --build

# 2. Tunggu sampai server sehat, lalu buka antarmuka Prefect
#    http://localhost:4200

# 3. Jalankan pipeline satu kali penuh
docker compose exec pipeline-runner python src/main_flow.py --once

# 4. Hentikan semuanya
docker compose down
```

Catatan penting: service `pipeline-runner` secara bawaan menjalankan
`python src/main_flow.py` tanpa `--once`. Perintah itu mendaftarkan deployment
`oulad-end-to-end-m5` dengan cron `0 */6 * * *` lalu menunggu jadwal, sehingga
container memang tidak selesai sendiri. Untuk demo, gunakan perintah nomor 3
agar proses berjalan sekali lalu keluar.

## Menjalankan tanpa Docker

Dipakai bila Docker Desktop bermasalah saat presentasi.

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/Scripts/python.exe -r requirements.txt

.venv/Scripts/python.exe src/main_flow.py --once
```

Di Linux atau macOS, ganti `.venv/Scripts/python.exe` dengan `.venv/bin/python`.
Perintah harus dijalankan dari akar repositori, karena modul di `src/` saling
mengimpor secara langsung (`from config import ...`), bukan sebagai paket
`src.`.

Bila di mesin tersebut sudah pernah terpasang Prefect versi lain, folder
`~/.prefect` yang lama bisa memicu galat `Can't locate revision identified by`.
Arahkan Prefect ke folder bersih di dalam proyek:

```bash
PREFECT_HOME=./.prefect .venv/Scripts/python.exe src/main_flow.py --once
```

## Keluaran setiap run

| Keluaran | Lokasi |
|---|---|
| Batch mentah dan manifest | `data/raw/batch_<timestamp>/` |
| Baris corrupt | `data/quarantine/corrupt_<tabel>_<timestamp>.csv` |
| Laporan 14 pemeriksaan | `data/warehouse/dq_report.csv` |
| Star schema versi aman | `data/warehouse/*_secured.csv` |
| Key table pseudonim | `data/warehouse/key_table_pseudonym.csv` |
| Data warehouse SQLite | `data/warehouse/oulad_dwh.db` |
| Tabel simulasi RBAC | `data/warehouse/map_advisor_student.csv`, `map_lecturer_course.csv` |
| Google Sheets | empat spreadsheet sesuai `GSHEET_IDS` di `src/config.py` |

Pemeriksaan hasil bisa langsung dilakukan lewat SQLite:

```bash
sqlite3 data/warehouse/oulad_dwh.db \
  "select count(*) from fact_student_assessment;
   select count(*) from dim_student;
   select count(*) from dim_assessment;"
```

## Sumber data

| Berkas | Baris | Kolom kunci |
|---|---|---|
| `studentAssessment.csv` | 173.912 | `id_assessment`, `id_student`, `date_submitted`, `is_banked`, `score` |
| `studentInfo.csv` | 32.593 | `id_student`, demografi, `final_result` |
| `assessments.csv` | 206 | `id_assessment`, `assessment_type`, `date`, `weight` |
| `courses.csv` | 22 | `code_module`, `code_presentation`, `module_presentation_length` |

Data lain di OULAD (`studentRegistration`, `studentVle`, `vle`) sengaja tidak
dipakai. `studentVle` berisi lebih dari 10 juta baris dan menjadi rencana
pengembangan, bukan bagian dari prototipe ini.

## Uji ketahanan dan uji beban

```bash
# Skenario error handling: corrupt rows dan source hilang
docker compose exec pipeline-runner python tests/test_error_handling.py

# Uji beban 1x, 3x, 5x
docker compose exec pipeline-runner python tests/test_stress.py
```

Hasil uji error handling:

| Skenario | Perlakuan | Hasil |
|---|---|---|
| Data corrupt | 5 baris `score` diisi teks pada `studentAssessment.csv` | 5 baris pindah ke `data/quarantine/`, pipeline tetap SUCCESS |
| Source hilang | `courses.csv` disembunyikan sementara | task ingestion retry 3 kali lalu gagal dengan pesan jelas, berkas dikembalikan |

Hasil uji beban tersimpan di `logs/stress_test_report.csv`:

| Skenario | Baris fakta | Durasi (detik) | Throughput (baris/detik) | RAM (MB) | Status 14 uji DQ |
|---|---|---|---|---|---|
| 1x | 173.912 | 2,67 | 65.228 | 218,6 | PASS |
| 3x | 173.912 | 2,55 | 68.154 | 253,6 | PASS |
| 5x | 173.912 | 2,43 | 71.432 | 324,0 | PASS |

Catatan metodologi: skenario 3x dan 5x menggandakan baris mentah, tetapi tahap
transformasi mendeduplikasi pada grain `(id_assessment, id_student)`, sehingga
jumlah baris fakta kembali 173.912. Artinya uji ini mengukur ketahanan baca
berkas dan konsumsi memori ketika berkas sumber membesar, bukan throughput
pemrosesan baris baru. Angka durasi pada ketiga skenario karena itu hampir sama
dan tidak boleh dibaca sebagai bukti scaling.

## Penjadwalan

```bash
# Mode produksi: daftarkan deployment dengan cron enam jam
python src/main_flow.py

# Atau jalankan Prefect server terpisah lalu pantau di http://localhost:4200
```

Deployment terdaftar sebagai `oulad-end-to-end-m5` dengan tag `milestone-5` dan
`kelompok-b1`. Zona waktu cron mengikuti zona waktu container, yaitu UTC.

## Keamanan dan tata kelola data

| Aspek | Penerapan |
|---|---|
| Pseudonimisasi | `id_student` diganti `STU_` + 8 heksadesimal SHA-256 di fakta dan dimensi, sehingga relasi tetap utuh |
| Key table | `key_table_pseudonym.csv` hanya tersimpan lokal dan tidak ikut dipublikasikan ke Google Sheets maupun git |
| Kredensial | kunci service account dibaca dari `credentials/gsheets_key.json` dan diabaikan git |
| RBAC | tabel simulasi `map_advisor_student.csv` dan `map_lecturer_course.csv` menjadi dasar pembatasan akses per peran |
| Batas | pemotongan hash 8 heksadesimal berarti 32 bit; untuk 28.785 mahasiswa peluang tabrakan secara teori sekitar 10 persen. Data aktual lolos uji keunikan, tetapi untuk produksi sebaiknya hash diperpanjang |

## Kaitan dengan milestone sebelumnya

| Milestone | Kontribusi | Perlakuan di Milestone 5 |
|---|---|---|
| M1 | rancangan arsitektur dan prototipe ETL | menjadi acuan lapisan dan diagram |
| M2 | ingestion dan data lake | diganti alur berkas lokal agar demo tidak bergantung layanan eksternal |
| M3 | cleansing dan star schema | menjadi `src/tasks_transform.py` |
| M4 | dashboard, PII, RBAC, mutu data | menjadi `tasks_quality.py`, masking, dan tabel RBAC yang dipanggil otomatis |
| M5 | orkestrasi dan pengujian | flow Prefect, uji error handling, uji beban, dokumentasi ini |

## Masalah yang sering muncul

| Gejala | Penyebab | Tindakan |
|---|---|---|
| `Cannot connect to the Docker daemon` | Docker Desktop belum jalan | nyalakan Docker Desktop, tunggu sampai status hijau |
| `port is already allocated` pada 4200 | server Prefect lain masih hidup | `docker compose down`, tutup proses lama, ulangi |
| Tahap Google Sheets dilewati | `credentials/gsheets_key.json` tidak ada | isi kredensial, atau biarkan kosong dan pakai SQLite untuk demo |
| `FileNotFoundError` saat ingestion | salah satu CSV sumber hilang atau salah nama | periksa `data/source/`, nama berkas harus persis seperti di tabel sumber |
| `Data Quality Gate GAGAL` | data sumber berubah atau rusak | buka `data/warehouse/dq_report.csv`, periksa baris FAIL |
| Run kedua tidak menambah data | batch id mengikuti timestamp, data lama tetap ada | hapus `data/raw` bila ingin mulai bersih |
| Container runner tidak berhenti | bawaan menjalankan mode `serve` | jalankan dengan `--once` untuk sekali eksekusi |
| `Can't locate revision identified by` saat start | folder `~/.prefect` berasal dari versi Prefect lain | jalankan dengan `PREFECT_HOME=./.prefect`, atau hapus folder `~/.prefect` lama |

## Tim

Kelompok B1 Data Engineering: Zulfi, Grace Larisma, Farah Zahidah, Agra, Muhammad Zayyan Rizka.

## Lisensi

Kode pada repositori ini memakai lisensi MIT, lihat [`LICENSE`](LICENSE).
Dataset OULAD memakai lisensi CC BY 4.0 dan hak cipta tetap pada pemilik aslinya.
