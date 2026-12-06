import shutil
import sys
from pathlib import Path
import pandas as pd
from prefect import flow, get_run_logger

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from config import SOURCE_DIR, QUARANTINE_DIR
from tasks_ingest import ingest_raw_data
from tasks_transform import transform_and_mask
from tasks_quality import data_quality_gate


@flow(name="Test_Error_Handling_Corrupt_Rows")
def run_corrupt_data_test():
    logger = get_run_logger()
    src_file = SOURCE_DIR / "studentAssessment.csv"
    backup_file = SOURCE_DIR / "studentAssessment.csv.bak"

    shutil.copy(src_file, backup_file)
    try:
        # Sisipkan 5 baris corrupt (score berisi teks bukan angka)
        df = pd.read_csv(src_file)
        corrupt_rows = df.head(5).copy()
        corrupt_rows["score"] = "CORRUPT_TEXT"
        pd.concat([df, corrupt_rows], ignore_index=True).to_csv(src_file, index=False)
        logger.warning("[TEST 1] 5 baris corrupt disisipkan ke studentAssessment.csv")

        raw_path = ingest_raw_data()
        meta = transform_and_mask(raw_path)
        data_quality_gate(meta)
        logger.info(f"[TEST 1 SUKSES] Pipeline selamat! Cek folder karantina: {QUARANTINE_DIR}")
    finally:
        shutil.move(backup_file, src_file)
        logger.info("[CLEANUP] File studentAssessment.csv asli dikembalikan.")


@flow(name="Test_Error_Handling_Missing_Source")
def run_missing_source_test():
    logger = get_run_logger()
    src_file = SOURCE_DIR / "courses.csv"
    hidden_file = SOURCE_DIR / "courses.csv.missing"

    shutil.move(src_file, hidden_file)
    logger.warning("[TEST 2] courses.csv disembunyikan sementara untuk menguji retry 3x...")
    try:
        ingest_raw_data()
    finally:
        shutil.move(hidden_file, src_file)
        logger.info("[CLEANUP] File courses.csv asli dikembalikan.")


if __name__ == "__main__":
    print("\n=== MENJALANKAN TEST 1: DATA CORRUPT -> KARANTINA ===")
    run_corrupt_data_test()

    print("\n=== MENJALANKAN TEST 2: SOURCE HILANG -> RETRY 3x & GAGAL AMAN ===")
    try:
        run_missing_source_test()
    except Exception as e:
        print(f"[TEST 2 TERBUKTI GAGAL AMAN SETELAH 3x RETRY]: {e}")