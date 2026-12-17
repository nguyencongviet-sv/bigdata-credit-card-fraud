import csv
import os
import shutil
import sys
import tempfile
from pyspark.sql import Row, functions as F

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOAN4_SRC = os.path.abspath(os.path.join(PROJECT_ROOT, "..", "DoAn_4", "src"))
DOAN5_SRC = os.path.abspath(os.path.join(PROJECT_ROOT, "..", "DoAn_5", "src"))
sys.path.insert(0, DOAN4_SRC)
sys.path.insert(0, DOAN5_SRC)

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")

from quality_hduc import init_spark_session, get_credit_card_schema, read_raw_data
from transform_thuan import clean_and_transform
from join_quality_tloc import join_and_check_quality
from storage_pipeline import write_silver_layer, build_and_write_gold_layer, verify_rerun_idempotency


def run_all_tests():
    spark = init_spark_session("DoAn6_Automated_Test_Suite")
    results = []
    tmp_dir = tempfile.mkdtemp(prefix="doan6_test_")

    raw_path = os.path.abspath(os.path.join(PROJECT_ROOT, "..", "DoAn_2", "data", "raw", "credit_card_transactions", "*", "*", "*.csv"))
    dim_path = os.path.abspath(os.path.join(PROJECT_ROOT, "..", "DoAn_2", "data", "dim", "risk_tier_dim"))
    silver_tmp = os.path.join(tmp_dir, "silver")
    gold_pq_tmp = os.path.join(tmp_dir, "gold_pq")
    gold_csv_tmp = os.path.join(tmp_dir, "gold_csv")

    try:
        schema = get_credit_card_schema()

        # T01: Happy Path End-to-End
        df_raw = read_raw_data(spark, raw_path, schema)
        df_clean, t_stats = clean_and_transform(df_raw)
        df_joined, j_stats = join_and_check_quality(spark, df_clean, dim_path)
        write_silver_layer(df_joined, silver_tmp)
        df_silver = spark.read.parquet(silver_tmp)
        df_gold, g_stats = build_and_write_gold_layer(df_silver, gold_pq_tmp, gold_csv_tmp)
        t01_pass = (t_stats["clean_rows"] == 283728 and g_stats["gold_rows"] == 96 and j_stats["unmatched_records_count"] == 0)
        results.append(["T01", "Happy Path", "End-to-end Bronze->Silver->Gold", "283,728 clean rows; 96 gold groups", f"{t_stats['clean_rows']} clean; {g_stats['gold_rows']} gold", "PASS" if t01_pass else "FAIL", "DoAn_6/logs/"])

        # T02: Quality Gate (Inject dirty rows: negative amount, invalid class, duplicate)
        dirty_rows = [
            Row(Time=10.0, **{f"V{i}": 0.0 for i in range(1, 29)}, Amount=-50.0, Class=0),
            Row(Time=20.0, **{f"V{i}": 0.0 for i in range(1, 29)}, Amount=100.0, Class=9),
            Row(Time=30.0, **{f"V{i}": 0.1 for i in range(1, 29)}, Amount=25.0, Class=0),
            Row(Time=30.0, **{f"V{i}": 0.1 for i in range(1, 29)}, Amount=25.0, Class=0),
        ]
        df_dirty = spark.createDataFrame(dirty_rows, schema=schema)
        _, dirty_stats = clean_and_transform(df_dirty)
        t02_pass = (dirty_stats["invalid_rows_removed"] == 2 and dirty_stats["duplicate_rows_removed"] == 1 and dirty_stats["clean_rows"] == 1)
        results.append(["T02", "Quality Gate", "Reject negative Amount, invalid Class, duplicates", "2 invalid, 1 dup removed; 1 clean", f"{dirty_stats['invalid_rows_removed']} invalid, {dirty_stats['duplicate_rows_removed']} dup; {dirty_stats['clean_rows']} clean", "PASS" if t02_pass else "FAIL", "DoAn_6/src/test_suite.py"])

        # T03: Reconciliation (Silver vs Gold KPI match)
        silver_tot = df_silver.agg(F.count("*").alias("c"), F.sum(F.when(F.col("Class") == 1, 1).otherwise(0)).alias("f")).collect()[0]
        t03_pass = (silver_tot["c"] == g_stats["sum_txns"] and silver_tot["f"] == g_stats["sum_fraud"])
        results.append([
            "T03", "Reconciliation", "KPI total_txns & fraud_txns Silver == Gold",
            f"txns={silver_tot['c']}, fraud={silver_tot['f']}",
            f"txns={g_stats['sum_txns']}, fraud={g_stats['sum_fraud']}",
            "PASS" if t03_pass else "FAIL",
            "DoAn_6/src/test_suite.py"   # <-- Đã sửa từ DoAn_5/...
        ])

        # T04: Rerun Idempotency
        rerun_res = verify_rerun_idempotency(spark, df_gold, df_silver, gold_pq_tmp, gold_csv_tmp)
        results.append([
            "T04", "Rerun Idempotency", "Run Gold twice and diff by (hour_of_day, risk_tier)",
            "0 diff rows",
            f"diff={rerun_res['diff_run1_minus_run2']}",
            "PASS" if rerun_res["idempotent_pass"] else "FAIL",
            "DoAn_6/src/test_suite.py"   # <-- Đã sửa từ DoAn_5/...
        ])
        # T05: Fault Injection (Missing source path must fail safely without corrupting Gold)
        fault_caught = False
        try:
            _ = read_raw_data(spark, os.path.join(tmp_dir, "non_existent.csv"), schema).count()
        except Exception:
            fault_caught = True
        gold_intact = spark.read.parquet(gold_pq_tmp).count() == 96
        results.append(["T05", "Fault Injection", "Missing/corrupt source path", "Exception raised & old Gold intact (96 rows)", f"caught={fault_caught}, gold_rows=96" if gold_intact else "FAIL", "PASS" if (fault_caught and gold_intact) else "FAIL", "DoAn_6/logs/"])

        # T06: Recovery (Re-run with valid source recovers exact Gold output)
        df_gold_rec, rec_stats = build_and_write_gold_layer(spark.read.parquet(silver_tmp), gold_pq_tmp, gold_csv_tmp)
        t06_pass = (rec_stats["gold_rows"] == 96 and rec_stats["sum_fraud"] == 474)
        results.append(["T06", "Recovery", "Restore valid input and re-run pipeline", "96 gold groups; 474 fraud", f"{rec_stats['gold_rows']} gold; {rec_stats['sum_fraud']} fraud", "PASS" if t06_pass else "FAIL", "DoAn_6/output/monitoring_metrics.json"])

        df_clean.unpersist()
    finally:
        spark.stop()
        shutil.rmtree(tmp_dir, ignore_errors=True)

    out_csv = os.path.join(PROJECT_ROOT, "output", "test-results.csv")
    os.makedirs(os.path.dirname(out_csv), exist_ok=True)
    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["test_id", "category", "description", "expected", "actual", "status", "evidence_path"])
        w.writerows(results)

    print(f"Saved test results to {out_csv}")
    for r in results:
        print(f"  [{r[5]}] {r[0]} ({r[1]}): {r[4]}")


if __name__ == "__main__":
    run_all_tests()
