import json
import os
import sys
import time
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

# Tái sử dụng các module đã chuẩn hóa từ DoAn_4
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOAN4_SRC = os.path.abspath(os.path.join(PROJECT_ROOT, "..", "DoAn_4", "src"))
sys.path.insert(0, DOAN4_SRC)

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")

from quality_hduc import init_spark_session, get_credit_card_schema, read_raw_data, profile_data
from transform_thuan import clean_and_transform
from join_quality_tloc import join_and_check_quality


def load_config(config_path: str = "config/config.json") -> dict:
    full_path = os.path.join(PROJECT_ROOT, config_path)
    with open(full_path, "r", encoding="utf-8") as f:
        return json.load(f)


def get_dir_stats(path: str, ext: str = ".parquet") -> dict:
    total_bytes = 0
    file_count = 0
    if os.path.exists(path):
        for root, _, files in os.walk(path):
            for fname in files:
                if fname.endswith(ext) and not fname.startswith("."):
                    file_count += 1
                    total_bytes += os.path.getsize(os.path.join(root, fname))
    return {
        "file_count": file_count,
        "total_bytes": total_bytes,
        "total_mb": round(total_bytes / (1024 * 1024), 2),
    }


def write_silver_layer(df_joined: DataFrame, silver_path: str) -> dict:
    """Ghi tầng Silver dạng Parquet (Snappy), phân vùng theo risk_tier."""
    os.makedirs(silver_path, exist_ok=True)
    (
        df_joined.write
        .mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("risk_tier")
        .parquet(silver_path)
    )
    stats = get_dir_stats(silver_path, ".parquet")
    stats["path"] = silver_path
    stats["partition_col"] = "risk_tier"
    stats["codec"] = "snappy"
    return stats


def build_and_write_gold_layer(df_silver: DataFrame, gold_parquet_path: str, gold_csv_path: str) -> tuple[DataFrame, dict]:
    """Đọc từ Silver Parquet để tạo bảng Gold tổng hợp KPI theo (hour_of_day, risk_tier)."""
    df_gold = (
        df_silver.groupBy("hour_of_day", "risk_tier", "tier_description", "alert_priority")
        .agg(
            F.count("*").alias("total_txns"),
            F.sum(F.when(F.col("Class") == 1, 1).otherwise(0)).alias("fraud_txns"),
            F.round(
                F.sum(F.when(F.col("Class") == 1, 1).otherwise(0)) / F.count("*") * 100, 4
            ).alias("fraud_rate_pct"),
            F.round(F.sum("Amount"), 2).alias("total_amount_usd"),
            F.round(F.sum(F.when(F.col("Class") == 1, F.col("Amount")).otherwise(0.0)), 2).alias("fraud_loss_usd"),
            F.round(F.avg("Amount"), 2).alias("avg_amount_usd"),
            F.round(F.max("Amount"), 2).alias("max_amount_usd"),
        )
        .orderBy("hour_of_day", "alert_priority")
    )

    os.makedirs(gold_parquet_path, exist_ok=True)
    os.makedirs(gold_csv_path, exist_ok=True)
    df_gold.write.mode("overwrite").option("compression", "snappy").parquet(gold_parquet_path)
    df_gold.coalesce(1).write.mode("overwrite").option("header", True).csv(gold_csv_path)

    gold_rows = df_gold.count()
    totals = df_gold.agg(
        F.sum("total_txns").alias("sum_txns"),
        F.sum("fraud_txns").alias("sum_fraud"),
        F.round(F.sum("total_amount_usd"), 2).alias("sum_amount"),
    ).collect()[0]

    stats = get_dir_stats(gold_parquet_path, ".parquet")
    stats.update({
        "gold_rows": gold_rows,
        "sum_txns": int(totals["sum_txns"]),
        "sum_fraud": int(totals["sum_fraud"]),
        "sum_amount_usd": float(totals["sum_amount"]),
        "path": gold_parquet_path,
    })
    return df_gold, stats


def verify_rerun_idempotency(spark: SparkSession, df_gold_run1: DataFrame, df_silver: DataFrame, gold_parquet_path: str, gold_csv_path: str) -> dict:
    """Chạy lại bước ghi Gold lần 2 và so sánh theo khóa (hour_of_day, risk_tier)."""
    df_gold_run2, _ = build_and_write_gold_layer(df_silver, gold_parquet_path, gold_csv_path)
    diff_1_minus_2 = df_gold_run1.exceptAll(df_gold_run2).count()
    diff_2_minus_1 = df_gold_run2.exceptAll(df_gold_run1).count()
    return {
        "run1_rows": df_gold_run1.count(),
        "run2_rows": df_gold_run2.count(),
        "diff_run1_minus_run2": diff_1_minus_2,
        "diff_run2_minus_run1": diff_2_minus_1,
        "idempotent_pass": (diff_1_minus_2 == 0 and diff_2_minus_1 == 0),
    }


def run_storage_pipeline(config_path: str = "config/config.json", verify_rerun: bool = True):
    t0 = time.perf_counter()
    cfg = load_config(config_path)
    spark = init_spark_session("DoAn5_Medallion_Storage_Pipeline")

    try:
        # 1. BRONZE (Raw CSV)
        raw_path = os.path.join(PROJECT_ROOT, cfg["bronze_raw_path"])
        schema = get_credit_card_schema()
        df_raw = read_raw_data(spark, raw_path, schema)
        profile_stats = profile_data(df_raw)

        # 2. CLEAN & JOIN -> SILVER (Parquet Snappy partitioned by risk_tier)
        df_clean, transform_stats = clean_and_transform(df_raw)
        dim_path = os.path.join(PROJECT_ROOT, cfg["dim_input_path"])
        df_joined, join_stats = join_and_check_quality(spark, df_clean, dim_path)

        silver_path = os.path.join(PROJECT_ROOT, cfg["silver_parquet_path"])
        silver_stats = write_silver_layer(df_joined, silver_path)
        df_clean.unpersist()

        # 3. GOLD (Parquet + CSV)
        df_silver = spark.read.parquet(silver_path)
        gold_parquet_path = os.path.join(PROJECT_ROOT, cfg["gold_parquet_path"])
        gold_csv_path = os.path.join(PROJECT_ROOT, cfg["gold_csv_path"])
        df_gold, gold_stats = build_and_write_gold_layer(df_silver, gold_parquet_path, gold_csv_path)

        # Quality Gate Reconciliation
        assert transform_stats["clean_rows"] == gold_stats["sum_txns"], "KPI Reconciliation FAILED: total_txns mismatch!"
        assert gold_stats["gold_rows"] == 96, f"Expected 96 Gold groups, got {gold_stats['gold_rows']}"

        # 4. RERUN IDEMPOTENCY CHECK
        rerun_stats = None
        if verify_rerun:
            rerun_stats = verify_rerun_idempotency(spark, df_gold, df_silver, gold_parquet_path, gold_csv_path)
            with open(os.path.join(PROJECT_ROOT, cfg["rerun_report_path"]), "w", encoding="utf-8") as f:
                json.dump(rerun_stats, f, indent=2, ensure_ascii=False)
            assert rerun_stats["idempotent_pass"], "Rerun Idempotency Check FAILED!"

        total_sec = round(time.perf_counter() - t0, 2)
        report = {
            "bronze_profile": profile_stats,
            "transform_stats": transform_stats,
            "join_stats": join_stats,
            "silver_storage": silver_stats,
            "gold_storage": gold_stats,
            "rerun_check": rerun_stats,
            "total_elapsed_sec": total_sec,
        }
        out_metrics = os.path.join(PROJECT_ROOT, cfg["quality_metrics_path"])
        with open(out_metrics, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, ensure_ascii=False)

        print("=" * 68)
        print("DO AN 5 - MEDALLION STORAGE PIPELINE: PASS")
        print(f"Silver Parquet : {silver_stats['file_count']} files | {silver_stats['total_mb']} MB | Partition: risk_tier")
        print(f"Gold Parquet   : {gold_stats['gold_rows']} rows | {gold_stats['sum_txns']} txns | {gold_stats['sum_fraud']} fraud")
        if rerun_stats:
            print(f"Rerun Check    : PASS (diff = {rerun_stats['diff_run1_minus_run2']})")
        print(f"Total Runtime  : {total_sec}s")
        print("=" * 68)
    finally:
        spark.stop()


if __name__ == "__main__":
    run_storage_pipeline()
