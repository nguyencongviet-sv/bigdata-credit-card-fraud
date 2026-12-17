import csv
import io
import os
import statistics
import sys
import time
from contextlib import redirect_stdout
from pyspark.sql import functions as F

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOAN4_SRC = os.path.abspath(os.path.join(PROJECT_ROOT, "..", "DoAn_4", "src"))
sys.path.insert(0, DOAN4_SRC)

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")

from quality_hduc import init_spark_session
from storage_pipeline import load_config, get_dir_stats


def aggregate_high_risk(df):
    """Cùng một logic truy vấn áp dụng công bằng cho cả CSV và Parquet."""
    return (
        df.filter(F.col("risk_tier") == "HIGH")
        .groupBy("hour_of_day")
        .agg(
            F.count("*").alias("total_txns"),
            F.sum(F.when(F.col("Class") == 1, 1).otherwise(0)).alias("fraud_txns"),
            F.round(F.sum("Amount"), 2).alias("total_amount_usd"),
        )
        .orderBy("hour_of_day")
    )


def verify_results_equal(res_csv: list, res_pq: list) -> None:
    """Kiểm tra correctness tuyệt đối giữa kết quả CSV và Parquet."""
    assert len(res_csv) == len(res_pq), f"Row count mismatch: {len(res_csv)} vs {len(res_pq)}"
    for r_csv, r_pq in zip(res_csv, res_pq):
        assert r_csv["hour_of_day"] == r_pq["hour_of_day"], f"Hour mismatch: {r_csv} vs {r_pq}"
        assert r_csv["total_txns"] == r_pq["total_txns"], f"Txns mismatch: {r_csv} vs {r_pq}"
        assert r_csv["fraud_txns"] == r_pq["fraud_txns"], f"Fraud mismatch: {r_csv} vs {r_pq}"
        assert abs(float(r_csv["total_amount_usd"]) - float(r_pq["total_amount_usd"])) < 0.01, (
            f"Amount mismatch: {r_csv} vs {r_pq}"
        )


def save_explain(df, out_path: str) -> None:
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain("formatted")
    with open(out_path, "w", encoding="utf-8") as f:
        f.write(buf.getvalue())


def run_storage_benchmark(runs: int = 3, config_path: str = "config/config.json"):
    cfg = load_config(config_path)
    spark = init_spark_session("DoAn5_CSV_vs_Parquet_Benchmark")

    try:
        silver_parquet_path = os.path.join(PROJECT_ROOT, cfg["silver_parquet_path"])
        silver_csv_path = os.path.join(
            PROJECT_ROOT, cfg.get("silver_csv_path", "output/silver_csv")
        )

        # 1. Prepare: Đảm bảo có bản Silver CSV cùng dữ liệu & schema với Silver Parquet
        df_pq_base = spark.read.parquet(silver_parquet_path)
        silver_schema = df_pq_base.schema
        if not os.path.exists(silver_csv_path):
            print(f"[Prepare] Exporting Silver CSV from Parquet -> {silver_csv_path}")
            (
                df_pq_base.write
                .mode("overwrite")
                .option("header", True)
                .csv(silver_csv_path)
            )

        def query_csv():
            df = spark.read.schema(silver_schema).option("header", True).csv(silver_csv_path)
            return aggregate_high_risk(df).collect()

        def query_parquet():
            df = spark.read.parquet(silver_parquet_path)
            return aggregate_high_risk(df).collect()

        # Lưu Physical Plan cho cả Parquet & CSV để đối chiếu ReadSchema, PartitionFilters
        save_explain(
            aggregate_high_risk(spark.read.parquet(silver_parquet_path)),
            os.path.join(PROJECT_ROOT, cfg["parquet_plan_path"]),
        )
        csv_plan_path = os.path.join(
            PROJECT_ROOT, cfg.get("csv_plan_path", "output/explain_csv.txt")
        )
        save_explain(
            aggregate_high_risk(
                spark.read.schema(silver_schema).option("header", True).csv(silver_csv_path)
            ),
            csv_plan_path,
        )

        # 2. Warm-up (1 lần mỗi phương án, không tính vào kết quả đo)
        res_csv_warm = query_csv()
        res_pq_warm = query_parquet()
        verify_results_equal(res_csv_warm, res_pq_warm)

        # 3. Repeat: Luân phiên thứ tự chạy (CSV -> PQ, PQ -> CSV, CSV -> PQ)
        csv_times, pq_times = [], []
        for i in range(1, runs + 1):
            if i % 2 == 1:
                t0 = time.perf_counter()
                res_csv = query_csv()
                csv_times.append(round(time.perf_counter() - t0, 3))

                t1 = time.perf_counter()
                res_pq = query_parquet()
                pq_times.append(round(time.perf_counter() - t1, 3))
                order = "CSV -> PQ"
            else:
                t1 = time.perf_counter()
                res_pq = query_parquet()
                pq_times.append(round(time.perf_counter() - t1, 3))

                t0 = time.perf_counter()
                res_csv = query_csv()
                csv_times.append(round(time.perf_counter() - t0, 3))
                order = "PQ -> CSV"

            verify_results_equal(res_csv, res_pq)
            print(
                f"[Run {i}/{runs} | {order}] CSV: {csv_times[-1]}s | "
                f"Parquet(HIGH): {pq_times[-1]}s | Correctness: PASS ({len(res_csv)} groups)"
            )

        csv_med = round(statistics.median(csv_times), 3)
        pq_med = round(statistics.median(pq_times), 3)
        speedup = round(csv_med / pq_med, 2) if pq_med > 0 else 0.0

        csv_stats = get_dir_stats(silver_csv_path, ".csv")
        pq_stats = get_dir_stats(silver_parquet_path, ".parquet")
        storage_reduction_pct = (
            round((csv_stats["total_bytes"] - pq_stats["total_bytes"]) / csv_stats["total_bytes"] * 100, 1)
            if csv_stats["total_bytes"] > 0
            else 0.0
        )

        out_csv = os.path.join(PROJECT_ROOT, cfg["benchmark_csv_path"])
        with open(out_csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "format", "codec", "file_count", "total_mb",
                "run1_sec", "run2_sec", "run3_sec", "median_sec",
                "speedup_vs_csv", "storage_reduction_pct"
            ])
            writer.writerow([
                "CSV (Silver)", "none", csv_stats["file_count"], csv_stats["total_mb"],
                *csv_times, csv_med, "1.0x", "0%"
            ])
            writer.writerow([
                "Parquet (Silver, partitioned by risk_tier)", "snappy",
                pq_stats["file_count"], pq_stats["total_mb"],
                *pq_times, pq_med, f"{speedup}x", f"{storage_reduction_pct}%"
            ])

        print("=" * 72)
        print(f"BENCHMARK COMPLETE -> {out_csv}")
        print(f"CSV Median     : {csv_med}s | {csv_stats['total_mb']} MB | {csv_stats['file_count']} files")
        print(f"Parquet Median : {pq_med}s | {pq_stats['total_mb']} MB | {pq_stats['file_count']} files")
        print(f"Speedup        : {speedup}x | Storage Saved: {storage_reduction_pct}% | Correctness: PASS")
        print("=" * 72)
    finally:
        spark.stop()


if __name__ == "__main__":
    run_storage_benchmark()