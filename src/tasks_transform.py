import hashlib
from pathlib import Path
import pandas as pd
from prefect import task, get_run_logger


def mask_student_id(val) -> str:
    h = hashlib.sha256(str(val).encode("utf-8")).hexdigest()[:8].upper()
    return f"STU_{h}"


@task(name="2_Transform_StarSchema_and_Masking")
def transform_and_mask(raw_batch_path: str) -> dict:
    logger = get_run_logger()
    raw_dir = Path(raw_batch_path)

    df_stud_assess = pd.read_csv(raw_dir / "studentAssessment.csv")
    df_student = pd.read_csv(raw_dir / "studentInfo.csv")
    df_assessment = pd.read_csv(raw_dir / "assessments.csv")
    df_course = pd.read_csv(raw_dir / "courses.csv")

    # 1. CLEANSING (Logika M3)
    df_stud_assess["score"] = pd.to_numeric(df_stud_assess["score"], errors="coerce").fillna(0.0).astype(float)
    df_stud_assess["date_submitted"] = df_stud_assess["date_submitted"].astype(int)
    df_stud_assess["is_banked"] = df_stud_assess["is_banked"].astype(int)
    df_stud_assess = df_stud_assess.drop_duplicates(subset=["id_assessment", "id_student"])

    median_date = df_assessment["date"].median()
    df_assessment["date"] = df_assessment["date"].fillna(median_date).astype(int)

    df_student["imd_band"] = df_student["imd_band"].fillna("Unknown/Not Specified")
    df_student_clean = df_student.drop_duplicates(subset=["id_student"]).copy()

    # 2. STAR SCHEMA (Logika M3)
    dim_student = df_student_clean[[
        "id_student", "gender", "region", "highest_education", "imd_band", "age_band", "final_result"
    ]].rename(columns={"id_student": "student_id"}).copy()

    dim_course = df_course.copy()
    dim_course["course_id"] = dim_course["code_module"] + "_" + dim_course["code_presentation"]
    dim_course = dim_course[["course_id", "code_module", "code_presentation", "module_presentation_length"]]

    dim_assessment = df_assessment.copy()
    dim_assessment["course_id"] = dim_assessment["code_module"] + "_" + dim_assessment["code_presentation"]
    dim_assessment = dim_assessment.rename(columns={
        "id_assessment": "assessment_id",
        "date": "due_day",
        "weight": "assessment_weight",
    })[["assessment_id", "course_id", "assessment_type", "due_day", "assessment_weight"]]

    fact_merged = df_stud_assess.merge(
        dim_assessment[["assessment_id", "course_id", "due_day", "assessment_weight"]],
        left_on="id_assessment",
        right_on="assessment_id",
        how="inner",
    )
    fact_merged["is_late"] = (fact_merged["date_submitted"] > fact_merged["due_day"]).astype(int)
    fact_merged["weighted_score"] = (fact_merged["score"] * fact_merged["assessment_weight"]) / 100.0

    fact_assessment = fact_merged[[
        "id_assessment", "id_student", "course_id", "date_submitted", "is_late", "score", "weighted_score"
    ]].rename(columns={"id_assessment": "assessment_id", "id_student": "student_id"}).copy()
    fact_assessment.reset_index(drop=True, inplace=True)
    fact_assessment.insert(0, "fact_id", fact_assessment.index + 1)

    # 3. PII MASKING SHA-256 & KEY TABLE (Logika M4)
    key_table = dim_student[["student_id"]].rename(columns={"student_id": "original_student_id"}).copy()
    key_table["pseudonym_id"] = key_table["original_student_id"].apply(mask_student_id)

    dim_student_secured = dim_student.copy()
    dim_student_secured["student_id"] = dim_student_secured["student_id"].apply(mask_student_id)

    fact_assessment_secured = fact_assessment.copy()
    fact_assessment_secured["student_id"] = fact_assessment_secured["student_id"].apply(mask_student_id)

    # Simpan sementara ke staging folder dalam raw_dir agar tidak kirim DataFrame besar via XCom
    staged_dir = raw_dir / "staged"
    staged_dir.mkdir(exist_ok=True)
    fact_assessment_secured.to_csv(staged_dir / "fact_student_assessment_secured.csv", index=False)
    dim_student_secured.to_csv(staged_dir / "dim_student_secured.csv", index=False)
    dim_course.to_csv(staged_dir / "dim_course.csv", index=False)
    dim_assessment.to_csv(staged_dir / "dim_assessment.csv", index=False)
    key_table.to_csv(staged_dir / "key_table_pseudonym.csv", index=False)

    logger.info(
        f"[TRANSFORM OK] Fact: {len(fact_assessment_secured):,} | "
        f"Student: {len(dim_student_secured):,} | Course: {len(dim_course)} | Assessment: {len(dim_assessment)}"
    )
    return {"staged_dir": str(staged_dir), "expected_fact_rows": len(df_stud_assess)}