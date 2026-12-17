# BÁO CÁO ĐỒ ÁN 5 — CHECKPOINT 5: STORAGE & SERVING LAYER

**Đề tài:** Phát hiện gian lận thẻ tín dụng
**Nhóm:** Nhóm 9  
**Thành viên:** Đức, Thuần, Lộc  ,Việt ,Long

---
## 00 Hướng dẫn thực thi

Đảm bảo đứng đúng thư mục chứa mã nguồn dự án (`DoAn_5`) trước khi thao tác:

```powershell
# 1. Di chuyển vào thư mục DoAn_5 (nếu đang ở thư mục gốc D:\BigData_Nhom9 thì dùng: cd DoAn_5)
cd ..\DoAn_5

# 2. Kích hoạt môi trường ảo dùng chung của DoAn_2
..\DoAn_2\.venv\Scripts\Activate.ps1

# 3. Chạy toàn bộ 3 bước của Đồ án 5 (Pipeline -> Benchmark -> Serving)
python src\main.py
```
---

## 01. Kiến trúc lưu trữ (Medallion Architecture)

### Sơ đồ luồng dữ liệu

```text
[01 BRONZE]                 [02 SILVER]                   [03 GOLD]                 [04 SERVING]
CSV gốc bất biến      --->  Parquet (Snappy)        --->  96 nhóm KPI         --->  Spark SQL View
284,809 dòng                283,728 dòng | 63.28 MB       474 fraud                 2 truy vấn Fraud Ops
(Kaggle Snapshot)           Partition: risk_tier          $58,612.39 loss           serving_*.csv
```

### Lựa chọn công nghệ & Phương án thay thế
* **Lựa chọn công nghệ:** Sử dụng **Apache Spark (PySpark)** kết hợp **Parquet nén theo cột (Snappy)** cho tầng Silver/Gold và **Spark SQL** cho tầng Serving nhằm tối ưu các tác vụ phân tích OLAP (lọc phân vùng, gom nhóm theo cột).
* **Phương án thay thế đã loại:** Không dùng CSV thô làm tầng lưu trữ chính (tốn dung lượng, không bảo toàn schema) và chưa sử dụng MongoDB ở giai đoạn này vì dữ liệu batch còn nhỏ (~63 MB), Spark SQL trên Gold đã đáp ứng tốt.

---

## 02. Thiết kế tầng Silver & Gold

* **Dữ liệu nguồn & làm sạch:** Nguồn Kaggle `284,809` dòng • Loại bỏ `1,081` dòng trùng lặp (`0.38%`) • Chia 4 phân vùng `risk_tier`.

### Tầng Silver (`silver_parquet` — Snappy)
* **Schema:** 31 cột gốc (`Time`, `V1`–`V28`, `Amount`, `Class`) + 5 cột đặc trưng (`day_number`, `hour_of_day`, `risk_tier`, `tier_description`, `alert_priority`).
* **Grain:** 1 dòng = 1 giao dịch hợp lệ duy nhất.
* **Row count:** `283,728` dòng (`99.62%`).
* **Partition:** `risk_tier` (4 thư mục: `MICRO`, `LOW`, `MEDIUM`, `HIGH`).
* **Files & Dung lượng:** `64` file Parquet (`63.28 MB`).

### Tầng Gold (`gold_parquet` & CSV)
* **Grain:** `hour_of_day` $\times$ `risk_tier` (`96` dòng).
* **KPI chính:** `total_txns`, `fraud_txns`, `fraud_rate_pct`, `total_amount_usd`, `fraud_loss_usd`.
* **Công thức thiệt hại gian lận:** `SUM(IF(Class = 1, Amount, 0))`
* **Sample rows:**
  * Sample 1: `02:00 | HIGH | 2.7778% | $2,381.16`
  * Sample 2: `02:00 | MICRO | 2.439% | $46.55`

---

## 03. Serving Layer (Spark SQL Query & Output)

* **Người dùng:** Đội chống gian lận (Fraud Ops).
* **Câu hỏi nghiệp vụ:** Khung giờ và nhóm rủi ro nào có tỷ lệ/thiệt hại gian lận cao nhất?

### Query 2 — Tổng hợp theo phân tầng rủi ro (`DoAn_5/src/serving_query.py`)
```sql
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
```

### Output Query 1 — Top 10 khung giờ & risk_tier rủi ro cao nhất
| hour_of_day | risk_tier | alert_priority | total_txns | fraud_txns | fraud_rate_pct | total_amount_usd | fraud_loss_usd |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 2 | HIGH | 4 | 72 | 2 | 2.7778 | 91840.05 | 2381.16 |
| 4 | MICRO | 1 | 585 | 16 | 2.735 | 2648.05 | 29.86 |
| 2 | MICRO | 1 | 1271 | 31 | 2.439 | 4575.5 | 46.55 |
| 5 | HIGH | 4 | 59 | 1 | 1.6949 | 52474.54 | 1218.89 |
| 3 | MICRO | 1 | 954 | 15 | 1.5723 | 4667.88 | 23.86 |
| 4 | MEDIUM | 3 | 267 | 4 | 1.4981 | 56432.32 | 718.55 |
| 4 | HIGH | 4 | 76 | 1 | 1.3158 | 71286.16 | 766.36 |
| 0 | HIGH | 4 | 159 | 2 | 1.2579 | 147811.75 | 1358.41 |
| 1 | HIGH | 4 | 89 | 1 | 1.1236 | 73283.34 | 600.73 |
| 2 | MEDIUM | 3 | 415 | 4 | 0.9639 | 82172.81 | 818.26 |

---

## 04. Fair Benchmark (Silver CSV vs Silver Parquet)

* **Môi trường:** Windows `local[*]`, Python 3.12, PySpark
* **Cấu hình:** `spark.sql.shuffle.partitions = 16` | **Warm-up:** 1 lần (bỏ) | **Codec:** Snappy
* **Kết quả tổng quan:** Tiết kiệm **`-59.7%` dung lượng** (`157.16 MB` $\rightarrow$ `63.28 MB`) | Speedup Median **`1.06×`** (`0.608s` $\rightarrow$ `0.573s`) | Correctness: **`PASS`**

| Định dạng (Silver) | Files | Dung lượng | Run 1 (CSV → PQ) | Run 2 (PQ → CSV) | Run 3 (CSV → PQ) | Median |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **CSV** (`none`) | 19 | 157.16 MB | 0.622s | 0.577s | 0.608s | **0.608s** |
| **Parquet** (`snappy`) | 64 | **63.28 MB** | 0.519s | 0.573s | 0.573s | **0.573s** |

* **Giải thích hiệu năng:** Parquet áp dụng `PartitionFilters: [risk_tier = 'HIGH']` giúp bỏ qua 3/4 thư mục không liên quan. Tuy nhiên, việc tồn tại `64` file nhỏ (~`0.99 MB`/file) trên môi trường `local[*]` gây chi phí overhead mở file/metadata, khiến tốc độ tăng chưa lớn (`1.06×`).

---

## 05. Correctness & Rerun (Idempotency Check)

### Quality Gate
* **Bronze Raw:** `284,809` dòng (`0` null/NaN)
* **Rejected (Duplicate):** `1,081` dòng (`0.38%`)
* **Silver Clean:** `283,728` dòng (khớp `100%`)
* **KPI khớp Silver ↔ Gold ↔ Serving:** `96` nhóm | `474` fraud | `$58,612.39` tổng thiệt hại gian lận
* **File bằng chứng:** `DoAn_5/output/quality_metrics_doan5.json`

### Rerun Idempotency
* **Cơ chế:** Ghi lại tầng **Gold** lần thứ 2 liên tiếp trên cùng một snapshot **Silver**.
* **So sánh:** Dùng `exceptAll()` hai chiều theo khóa `(hour_of_day, risk_tier)`.
* **Kết quả:** `Run 1 (96 rows) = Run 2 (96 rows)` | **`diff = 0`**
* **Trạng thái:** **PASS** (không nhân đôi hay sai lệch dữ liệu)
* **File bằng chứng:** `DoAn_5/output/rerun_comparison.json`

---

## 06. Kết luận & Bước tiếp theo

### Decision
* Giữ kiến trúc **Medallion với Parquet (Snappy) + Spark SQL**.
* **Lý do:** Tiết kiệm `59.7%` dung lượng lưu trữ, đảm bảo tính **Idempotent** tuyệt đối (`diff = 0`), và tái lập toàn bộ chỉ bằng 1 lệnh chạy.
* **Rủi ro:** Tồn tại `64` file nhỏ ở tầng Silver (`small-file problem`) cần gom gọn lại.

### Next Action (Hoàn thiện & Tích hợp Buổi 13–14)
* Tích hợp nguồn dữ liệu **Kafka Streaming** đẩy vào tầng **Gold** để phục vụ cảnh báo gian lận theo thời gian thực.
* Tối ưu số lượng file tầng Silver (dùng `.repartition(1, "risk_tier")`) và đảm bảo `.gitignore` bỏ qua thư mục dữ liệu lớn khi đưa lên Git.