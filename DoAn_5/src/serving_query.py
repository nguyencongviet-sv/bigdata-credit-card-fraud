import os
import sys
import pandas as pd
from pyspark.sql import SparkSession

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOAN4_SRC = os.path.abspath(os.path.join(PROJECT_ROOT, "..", "DoAn_4", "src"))
sys.path.insert(0, DOAN4_SRC)

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")

from quality_hduc import init_spark_session
from storage_pipeline import load_config


def run_serving_queries(config_path: str = "config/config.json"):
    cfg = load_config(config_path)
    spark = init_spark_session("DoAn5_Serving_SQL")
    try:
        gold_path = os.path.join(PROJECT_ROOT, cfg["gold_parquet_path"])
        df_gold = spark.read.parquet(gold_path)
        df_gold.createOrReplaceTempView("gold_fraud_summary")

        # Query 1: Top 10 khung giờ & phân tầng rủi ro có tỷ lệ gian lận cao nhất
        sql_top_risk = """
            SELECT
                hour_of_day,
                risk_tier,
                alert_priority,
                total_txns,
                fraud_txns,
                fraud_rate_pct,
                total_amount_usd,
                fraud_loss_usd
            FROM gold_fraud_summary
            WHERE fraud_txns > 0
            ORDER BY fraud_rate_pct DESC, fraud_txns DESC
            LIMIT 10
        """
        df_top = spark.sql(sql_top_risk)
        print("\n=== SERVING QUERY 1: TOP 10 KHUNG GIỜ & RISK TIER RỦI RO CAO NHẤT ===")
        df_top.show(10, truncate=False)
        df_top.toPandas().to_csv(os.path.join(PROJECT_ROOT, cfg["serving_top_risk_csv"]), index=False)

        # Query 2: Tổng hợp rủi ro theo phân tầng hạn mức (risk_tier)
        sql_tier = """
            SELECT
                alert_priority,
                risk_tier,
                tier_description,
                SUM(total_txns) AS total_txns,
                SUM(fraud_txns) AS fraud_txns,
                ROUND(SUM(fraud_txns) * 100.0 / SUM(total_txns), 4) AS fraud_rate_pct,
                ROUND(SUM(total_amount_usd), 2) AS total_amount_usd,
                ROUND(SUM(fraud_loss_usd), 2) AS fraud_loss_usd
            FROM gold_fraud_summary
            GROUP BY alert_priority, risk_tier, tier_description
            ORDER BY alert_priority
        """
        df_tier = spark.sql(sql_tier)
        print("\n=== SERVING QUERY 2: TỔNG HỢP THEO RISK TIER ===")
        df_tier.show(truncate=False)
        df_tier.toPandas().to_csv(os.path.join(PROJECT_ROOT, cfg["serving_tier_csv"]), index=False)
    finally:
        input("Đang dừng để chụp ảnh. Nhấn Enter để kết thúc...")  # <-- Thêm dòng này
        spark.stop()


if __name__ == "__main__":
    run_serving_queries()
