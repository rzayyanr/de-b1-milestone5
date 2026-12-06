import argparse
from prefect import flow, get_run_logger
from tasks_ingest import ingest_raw_data
from tasks_transform import transform_and_mask
from tasks_quality import data_quality_gate
from tasks_load import load_to_warehouse_and_dashboard


@flow(name="OULAD_Academic_End_to_End_Pipeline")
def oulad_pipeline_flow():
    logger = get_run_logger()
    logger.info("=== MEMULAI PIPELINE END-TO-END OULAD (MILESTONE 5) ===")

    raw_batch_path = ingest_raw_data()
    transform_meta = transform_and_mask(raw_batch_path)
    staged_dir = data_quality_gate(transform_meta)
    result = load_to_warehouse_and_dashboard(staged_dir)

    logger.info(f"=== PIPELINE SELESAI SUKSES: {result} ===")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="Jalankan pipeline satu kali langsung")
    args = parser.parse_args()

    if args.once:
        oulad_pipeline_flow()
    else:
        # Mode produksi: daftarkan deployment + aktifkan jadwal otomatis setiap 6 jam
        oulad_pipeline_flow.serve(
            name="oulad-end-to-end-m5",
            cron="0 */6 * * *",
            tags=["milestone-5", "kelompok-b1"],
        )