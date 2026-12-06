from pathlib import Path
import pandas as pd
from prefect import task, get_run_logger


@task(name="3_Data_Quality_Gate")
def data_quality_gate(transform_meta: dict) -> str:
    logger = get_run_logger()
    staged_dir = Path(transform_meta["staged_dir"])
    expected_rows = transform_meta["expected_fact_rows"]

    f = pd.read_csv(staged_dir / "fact_student_assessment_secured.csv")
    ds = pd.read_csv(staged_dir / "dim_student_secured.csv")
    dc = pd.read_csv(staged_dir / "dim_course.csv")
    da = pd.read_csv(staged_dir / "dim_assessment.csv")

    checks = [
        ("Baris fakta = baris studentAssessment bersih", len(f) == expected_rows),
        ("fact_id unik", f["fact_id"].is_unique),
        ("student_id unik & bebas collision", ds["student_id"].is_unique),
        ("course_id unik di dim_course", dc["course_id"].is_unique),
        ("assessment_id unik di dim_assessment", da["assessment_id"].is_unique),
        ("Grain assessment_id + student_id unik", not f.duplicated(subset=["assessment_id", "student_id"]).any()),
        ("FK student_id valid di dim_student", f["student_id"].isin(ds["student_id"]).all()),
        ("FK course_id valid di dim_course", f["course_id"].isin(dc["course_id"]).all()),
        ("FK assessment_id valid di dim_assessment", f["assessment_id"].isin(da["assessment_id"]).all()),
        ("FK dim_assessment.course_id valid", da["course_id"].isin(dc["course_id"]).all()),
        ("Tidak ada NaN pada tabel fakta", f.isnull().sum().sum() == 0),
        ("score dalam rentang 0-100", f["score"].between(0, 100).all()),
        ("is_late hanya 0 atau 1", f["is_late"].isin([0, 1]).all()),
        ("weighted_score <= score", (f["weighted_score"] <= f["score"] + 1e-9).all()),
    ]

    report = pd.DataFrame([(name, "PASS" if bool(ok) else "FAIL") for name, ok in checks], columns=["Pemeriksaan", "Status"])
    report.to_csv(staged_dir / "dq_report.csv", index=False)

    failed = report[report["Status"] == "FAIL"]
    if not failed.empty:
        raise ValueError(f"Data Quality Gate GAGAL pada: {failed['Pemeriksaan'].tolist()}")

    logger.info(f"[QUALITY GATE OK] Seluruh {len(checks)}/{len(checks)} uji validasi PASS!")
    return str(staged_dir)