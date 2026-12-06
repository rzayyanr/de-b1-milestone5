import shutil
import sqlite3
from pathlib import Path
import pandas as pd
from prefect import task, get_run_logger
from config import WAREHOUSE_DIR, CREDENTIALS_FILE, GSHEET_IDS


@task(name="4_Load_Warehouse_and_Dashboard", retries=2, retry_delay_seconds=5)
def load_to_warehouse_and_dashboard(staged_dir_str: str) -> dict:
    logger = get_run_logger()
    staged_dir = Path(staged_dir_str)
    WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)

    # 1. Salin semua hasil CSV final ke data/warehouse/
    files_to_copy = [
        "fact_student_assessment_secured.csv",
        "dim_student_secured.csv",
        "dim_course.csv",
        "dim_assessment.csv",
        "key_table_pseudonym.csv",
        "dq_report.csv",
    ]
    for fname in files_to_copy:
        shutil.copy(staged_dir / fname, WAREHOUSE_DIR / fname)

    # 2. Generate tabel simulasi RBAC (Logika M4 Cell 15)
    dim_sec = pd.read_csv(WAREHOUSE_DIR / "dim_student_secured.csv")
    ids = sorted(dim_sec["student_id"].unique())
    adv = pd.DataFrame({"student_id": ids})
    adv["advisor_id"] = ["ADV-" + str(i // 30 + 1).zfill(3) for i in range(len(adv))]
    adv.to_csv(WAREHOUSE_DIR / "map_advisor_student.csv", index=False)

    pd.DataFrame([
        ["LEC-01", "AAA"], ["LEC-01", "BBB"],
        ["LEC-02", "CCC"], ["LEC-02", "DDD"],
        ["LEC-03", "EEE"], ["LEC-03", "FFF"], ["LEC-03", "GGG"],
    ], columns=["lecturer_id", "code_module"]).to_csv(WAREHOUSE_DIR / "map_lecturer_course.csv", index=False)

    # 3. Simpan ke SQLite Data Warehouse lokal
    db_path = WAREHOUSE_DIR / "oulad_dwh.db"
    conn = sqlite3.connect(db_path)
    table_map = {
        "fact_student_assessment": "fact_student_assessment_secured.csv",
        "dim_student": "dim_student_secured.csv",
        "dim_course": "dim_course.csv",
        "dim_assessment": "dim_assessment.csv",
    }
    for tbl_name, csv_name in table_map.items():
        pd.read_csv(WAREHOUSE_DIR / csv_name).to_sql(tbl_name, conn, if_exists="replace", index=False)
    conn.close()
    logger.info(f"[WAREHOUSE OK] Data berhasil dimuat ke SQLite DWH: {db_path}")

    # 4. Sinkronisasi ke Google Sheets (jika credentials/gsheets_key.json & ID sudah diisi)
    synced_sheets = 0
    if CREDENTIALS_FILE.exists() and any(GSHEET_IDS.values()):
        import gspread
        from google.oauth2.service_account import Credentials

        scopes = ["https://www.googleapis.com/auth/spreadsheets"]
        creds = Credentials.from_service_account_file(str(CREDENTIALS_FILE), scopes=scopes)
        gc = gspread.authorize(creds)

        for tbl_name, sheet_id in GSHEET_IDS.items():
            if not sheet_id:
                continue
            df_up = pd.read_csv(WAREHOUSE_DIR / table_map[tbl_name]).fillna("")
            ws = gc.open_by_key(sheet_id).sheet1
            ws.clear()
            rows = [df_up.columns.tolist()] + df_up.values.tolist()
            # Upload bertahap per 25.000 baris agar stabil di Google API
            chunk_size = 25000
            for idx in range(0, len(rows), chunk_size):
                chunk = rows[idx: idx + chunk_size]
                if idx == 0:
                    ws.update(chunk, value_input_option="USER_ENTERED")
                else:
                    ws.append_rows(chunk, value_input_option="USER_ENTERED")
            synced_sheets += 1
            logger.info(f"[GSHEETS SYNC OK] Tabel {tbl_name} ({len(df_up):,} baris) diperbarui.")
    else:
        logger.info("[GSHEETS SKIP] Kredensial Google Sheets belum dipasang. Target lokal & SQLite DWH tetap sukses diperbarui.")

    return {"sqlite_db": str(db_path), "synced_sheets": synced_sheets}