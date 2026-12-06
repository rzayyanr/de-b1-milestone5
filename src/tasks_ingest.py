import json
import shutil
from datetime import datetime
import pandas as pd
from prefect import task, get_run_logger
from config import SOURCE_DIR, RAW_DIR, QUARANTINE_DIR, REQUIRED_FILES


@task(name="1_Ingest_Raw_Data", retries=3, retry_delay_seconds=5)
def ingest_raw_data() -> str:
    logger = get_run_logger()
    batch_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    batch_raw_dir = RAW_DIR / f"batch_{batch_id}"
    batch_raw_dir.mkdir(parents=True, exist_ok=True)
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)

    manifest = {"batch_id": batch_id, "ingested_at": datetime.now().isoformat(), "files": {}}

    for name, req_cols in REQUIRED_FILES.items():
        src_path = SOURCE_DIR / f"{name}.csv"
        if not src_path.exists():
            raise FileNotFoundError(f"Sumber data tidak ditemukan: {src_path}")

        df = pd.read_csv(src_path)
        if df.empty:
            raise ValueError(f"File sumber kosong: {src_path}")

        # Cek skema kolom wajib
        missing_cols = [c for c in req_cols if c not in df.columns]
        if missing_cols:
            raise ValueError(f"Skema rusak pada {name}.csv, kolom hilang: {missing_cols}")

        # Deteksi baris corrupt (contoh: score tidak bisa dikonversi ke angka di studentAssessment)
        if name == "studentAssessment":
            numeric_score = pd.to_numeric(df["score"], errors="coerce")
            corrupt_mask = df["score"].notna() & numeric_score.isna()
            if corrupt_mask.any():
                corrupt_df = df[corrupt_mask]
                q_path = QUARANTINE_DIR / f"corrupt_{name}_{batch_id}.csv"
                corrupt_df.to_csv(q_path, index=False)
                logger.warning(f"Ditemukan {len(corrupt_df)} baris corrupt di {name}.csv -> dipindah ke {q_path}")
                df = df[~corrupt_mask].copy()

        # Simpan ke zona raw batch
        raw_out = batch_raw_dir / f"{name}.csv"
        df.to_csv(raw_out, index=False)
        manifest["files"][name] = {"rows": len(df), "columns": len(df.columns)}
        logger.info(f"[INGEST OK] {name}.csv -> {len(df):,} baris disimpan ke zona raw.")

    with open(batch_raw_dir / "_manifest.json", "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)

    return str(batch_raw_dir)