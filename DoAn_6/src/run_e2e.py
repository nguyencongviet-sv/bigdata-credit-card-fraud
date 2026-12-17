import json
import logging
import os
import sys
import time
from datetime import datetime, timezone

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOAN5_SRC = os.path.abspath(os.path.join(PROJECT_ROOT, "..", "DoAn_5", "src"))
sys.path.insert(0, DOAN5_SRC)

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")

from storage_pipeline import run_storage_pipeline
from serving_query import run_serving_queries


def setup_logger(run_id: str) -> tuple[logging.Logger, str]:
    log_dir = os.path.join(PROJECT_ROOT, "logs")
    os.makedirs(log_dir, exist_ok=True)
    log_path = os.path.join(log_dir, f"e2e_{run_id}.log")
    logger = logging.getLogger(f"e2e_{run_id}")
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    fh = logging.FileHandler(log_path, encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(sh)
    return logger, log_path


def main():
    run_id = datetime.now(timezone.utc).strftime("run_%Y%m%d_%H%M%S")
    logger, log_path = setup_logger(run_id)
    t0 = time.perf_counter()
    status = "SUCCESS"
    error_msg = None

    logger.info(f"=== START END-TO-END PIPELINE | run_id={run_id} ===")
    try:
        logger.info("[Stage 1/2] Running Medallion Storage Pipeline (Bronze -> Silver -> Gold)...")
        run_storage_pipeline(verify_rerun=True)
        logger.info("[Stage 2/2] Running Serving SQL Queries...")
        run_serving_queries()
    except Exception as exc:
        status = "FAILED"
        error_msg = str(exc)
        logger.exception(f"Pipeline failed: {exc}")
    finally:
        elapsed = round(time.perf_counter() - t0, 2)
        metrics = {
            "run_id": run_id,
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "status": status,
            "runtime_sec": elapsed,
            "error_count": 0 if status == "SUCCESS" else 1,
            "error_message": error_msg,
            "log_path": log_path,
        }
        out_path = os.path.join(PROJECT_ROOT, "output", "monitoring_metrics.json")
        os.makedirs(os.path.dirname(out_path), exist_ok=True)
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(metrics, f, indent=2, ensure_ascii=False)
        logger.info(f"=== END-TO-END COMPLETE | status={status} | runtime={elapsed}s ===")


        # Thêm 2 dòng này để trả về exit code khác 0 khi FAILED
        if status != "SUCCESS":
            sys.exit(1)

if __name__ == "__main__":
    main()
