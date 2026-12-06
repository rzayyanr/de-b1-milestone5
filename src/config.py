from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

SOURCE_DIR = BASE_DIR / "data" / "source"
RAW_DIR = BASE_DIR / "data" / "raw"
QUARANTINE_DIR = BASE_DIR / "data" / "quarantine"
WAREHOUSE_DIR = BASE_DIR / "data" / "warehouse"
LOG_DIR = BASE_DIR / "logs"
CREDENTIALS_FILE = BASE_DIR / "credentials" / "gsheets_key.json"

REQUIRED_FILES = {
    "studentAssessment": ["id_assessment", "id_student", "date_submitted", "is_banked", "score"],
    "studentInfo": ["code_module", "code_presentation", "id_student", "gender", "region", "highest_education", "imd_band", "age_band", "final_result"],
    "assessments": ["code_module", "code_presentation", "id_assessment", "assessment_type", "date", "weight"],
    "courses": ["code_module", "code_presentation", "module_presentation_length"],
}

# Isi ID Google Sheets di sini pada Step 5 (biarkan kosong dulu untuk tes lokal)
GSHEET_IDS = {
    "fact_student_assessment": "1Zio3hcHvcmOKJcc7ygABJpWNXcAoHG7qZLoFuDIWwz0",
    "dim_student": "1sdgkw1AqJO5liYBZ3tr8ShmJ56Sn0DepaJZPU7rSHwo",
    "dim_course": "1eK8xXeg4s4WfYm38qUW_2W7Hlk6vlKAYCTl8YXcCJhU",
    "dim_assessment": "1lX5VtL6SxJBCnnsjiQdALS4x-frdBSPZrTsi2jpumsk",
}