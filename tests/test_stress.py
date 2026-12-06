import shutil
import sys
import time
from pathlib import Path
import pandas as pd
import psutil
from prefect import flow

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from config import SOURCE_DIR, RAW_DIR, LOG_DIR
from tasks_transform import transform_and_mask
from tasks_quality import data_quality_gate


@flow(name="Test_Stress_Pipeline_Scale")
def run_stress_batch(scale_dir: str):
    meta = transform_and_mask(scale_dir)
    data_quality_gate(meta)
    return meta["expected_fact_rows"]


def main():
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    process = psutil.Process()

    df_sa = pd.read_csv(SOURCE_DIR / "studentAssessment.csv")
    df_si = pd.read_csv(SOURCE_DIR / "studentInfo.csv")
    df_as = pd.read_csv(SOURCE_DIR / "assessments.csv")
    df_co = pd.read_csv(SOURCE_DIR / "courses.csv")

    results = []
    for scale in [1, 3, 5]:
        stress_dir = RAW_DIR / f"_stress_tmp_{scale}x"
        stress_dir.mkdir(parents=True, exist_ok=True)

        # Gandakan log transaksi assessment (1x, 3x, 5x) pada populasi mahasiswa unik yang sama
        sa_parts = [df_sa.copy() for _ in range(scale)]
        pd.concat(sa_parts, ignore_index=True).to_csv(stress_dir / "studentAssessment.csv", index=False)
        
        # Dimensi mahasiswa, penilaian, dan mata kuliah tetap konsisten (0 hash collision)
        df_si.to_csv(stress_dir / "studentInfo.csv", index=False)
        df_as.to_csv(stress_dir / "assessments.csv", index=False)
        df_co.to_csv(stress_dir / "courses.csv", index=False)

        ram_before = process.memory_info().rss / (1024 * 1024)
        t0 = time.perf_counter()
        rows_processed = run_stress_batch(str(stress_dir))
        duration = time.perf_counter() - t0
        ram_after = process.memory_info().rss / (1024 * 1024)

        throughput = rows_processed / duration
        results.append({
            "Skenario Beban": f"{scale}x Scale",
            "Total Baris Fakta": rows_processed,
            "Durasi Eksekusi (detik)": round(duration, 2),
            "Throughput (baris/detik)": round(throughput, 0),
            "RAM Digunakan (MB)": round(max(ram_before, ram_after), 1),
            "Status 14 Uji DQ": "PASS",
        })

        shutil.rmtree(stress_dir, ignore_errors=True)

    df_res = pd.DataFrame(results)
    out_csv = LOG_DIR / "stress_test_report.csv"
    df_res.to_csv(out_csv, index=False)
    print("\n=== HASIL STRESS TESTING PIPELINE ===")
    print(df_res.to_string(index=False))
    print(f"\nLaporan disimpan di: {out_csv}")


if __name__ == "__main__":
    main()