# Báo cáo Đồ án 6 — Checkpoint 6: Integration, Testing & Monitoring
**Đề tài:** Phát hiện Gian lận Thẻ tín dụng (Credit Card Fraud Detection)  
**Nhóm thực hiện:** Nhóm 9 (Đức, Thuần, Lộc, Việt, Long)  
**Commit / Branch:** `main` (`799cc00` + `DoAn_5`/`DoAn_6`)

---
## 00 Hướng dẫn thực thi

Đảm bảo đứng đúng thư mục chứa mã nguồn dự án (`DoAn_6`) trước khi thao tác:

```powershell
# 1. Di chuyển vào thư mục DoAn_6 (nếu đang ở thư mục gốc D:\BigData_Nhom9 thì dùng: cd DoAn_6)
cd ..\DoAn_6

# 2. Kích hoạt môi trường ảo dùng chung của DoAn_2
..\DoAn_2\.venv\Scripts\Activate.ps1

# 3. Chạy E2E pipeline và bộ kiểm thử tự động T01–T06
python src\run_e2e.py
python src\test_suite.py
```
Trong lúc pipeline đang chạy, mở trình duyệt truy cập http://localhost:4040 (tab Jobs, SQL / DataFrame).

Nếu script có tạm dừng giữ Spark UI (input(...)), xem xong bạn quay lại Terminal và nhấn Enter để đóng Spark session và kết thúc chương trình.

## 01: Kiến trúc triển khai thực tế (`01 / ARCHITECTURE`)
* **Nguồn → Ingest:** Nguồn Kaggle Credit Card Fraud (ULB), snapshot `2026-11-12` (3 file CSV, `284,809` dòng, `~143.8 MB`). Ingest qua `DoAn_2/src/ingest_credit_card.py` tạo phân vùng `ingest_date` + `run_id` & SHA-256 manifest.
* **Process → Storage:** Spark `4.2.0` (PySpark) modular pipeline: Profile (`quality_hduc`) → Clean/Dedup + `.cache()` (`transform_thuan`) → Broadcast Left Join `risk_tier_dim` (`join_quality_tloc`) → Silver Parquet (Snappy, `partitionBy risk_tier`) → Gold Parquet/CSV (`96` nhóm).
* **Serving:** Spark SQL Serving (`DoAn_5/src/serving_query.py`) truy vấn trực tiếp bảng Gold Parquet, xuất báo cáo Top khung giờ rủi ro & tổng hợp theo `risk_tier` cho đội ngũ Fraud Risk Analysts.
* **Lựa chọn:** Chọn **Batch Processing** vì tập dữ liệu gốc là historical snapshot 2 ngày (CSV) và yêu cầu phân tích tổng hợp KPI chính xác 100%.  
  *Giới hạn:* Chưa cảnh báo real-time theo từng giao dịch (`<2s`), sẽ nâng cấp bằng Kafka + Spark Structured Streaming.

---

## 02: End-to-end: lệnh chạy và đầu ra (`02 / DEMO`)
> Thực thi End-to-End 1 lệnh duy nhất qua `DoAn_6/src/run_e2e.py` (có `run_id`, logging & monitoring).

* **Run:** Lệnh: `$env:PYTHONUTF8=1; python DoAn_6/src/run_e2e.py` | Config: `DoAn_6/config/config.json` (`AQE=true`, `shuffle.partitions=16`) | Run ID tự sinh dạng `run_YYYYMMDD_HHMMSS`.
* **Input:** `284,809` dòng raw (3 file CSV, `~143.8 MB`), snapshot `2026-11-12`, 31 cột numeric (`Time`, `V1..V28`, `Amount`, `Class`), `0` giá trị null/NaN.
* **Output:**
  * Silver: `283,728` dòng sạch (loại `1,081` dòng trùng lặp).
  * Gold: `96` nhóm (`24h × 4 tier`), `474` fraud (**`$58,612.39`** tổng thiệt hại gian lận).
  * Đỉnh rủi ro: **`02:00 – HIGH`** (`2.7778%`) & **`04:00 – MICRO`** (`2.74%`).
* **Evidence:** Log: `DoAn_6/logs/e2e_run_*.log` | Metrics: `DoAn_6/output/monitoring_metrics.json` | Output: `DoAn_5/output/gold/` & `serving_top_risk_hours.csv`.

![Hình 1 — Spark UI Tab Jobs của DoAn5_Medallion_Storage_Pipeline](../image/Park_UI.png)
*Hình 1 — Spark UI (`Jobs` & `Event Timeline`) của `DoAn5_Medallion_Storage_Pipeline`: 39 Completed Jobs và 1 Active Job đang thực thi bình thường, các stage không cần thiết được tối ưu `skipped`.*

---

## 03: Kết quả kiểm thử (`03 / TESTING`)
> Toàn bộ 6 kịch bản kiểm thử tự động `T01–T06` (`DoAn_6/src/test_suite.py`) đều **PASS**; chi tiết nộp tại `DoAn_6/output/test-results.csv`.

| Test | Mục tiêu | Expected | Actual | Status |
| :--- | :--- | :--- | :--- | :---: |
| **T01** | Happy Path | `283,728` clean; `96` gold groups | Khớp 100% | **PASS** |
| **T02** | Quality Gate | Inject `Amount<0`, `Class=9`, dup → lọc `2` invalid, `1` dup | Lọc đúng `2` invalid & `1` dup | **PASS** |
| **T03** | Reconciliation | Tổng `txns` (`283,728`) & `fraud` (`474`) Silver = Gold | Khớp tuyệt đối | **PASS** |
| **T04** | Rerun | Chạy 2 lần liên tiếp, `exceptAll` diff = `0` | `diff = 0` dòng | **PASS** |
| **T05** | Fault Injection | Truyền sai path → bắt lỗi có kiểm soát, giữ Gold `96` dòng | `caught=True`, Gold intact | **PASS** |
| **T06** | Recovery | Khôi phục input & chạy lại ra `96` nhóm, `474` fraud | Khớp 100% | **PASS** |

* **Evidence:** Script `DoAn_6/src/test_suite.py` | Bảng kết quả `DoAn_6/output/test-results.csv` | Log `DoAn_6/logs/` & `DoAn_5/output/rerun_comparison.json`.

---

## 04: Benchmark và monitoring (`04 / PERFORMANCE`)
> Số liệu đo thực tế 3 lần liên tiếp trên cùng tập dữ liệu `284,809` dòng và cấu hình Spark `local[*]`.

* **Điều kiện:** Snapshot `2026-11-12` (`143.8 MB`) | Spark `4.2.0` `local[*]` (4 vCPU, 15 GiB RAM) | `AQE=true`, `shuffle.partitions=16` | Warm-up 1 lần + đo 3 runs lấy Median.
* **Baseline → Optimized (Đồ án 4):** Baseline (`DoAn_3`): `181.71s / 184.73s / 185.00s` (Median `184.73s`) → Optimized (`.cache()`): `17.13s / 17.73s / 18.17s` (Median `17.73s`). Speedup: **`10.4× (-90.4%)`**, 0 sai lệch.
* **Monitoring (Đồ án 6):** Tự động ghi `DoAn_6/output/monitoring_metrics.json` mỗi lần chạy (`run_id`, `timestamp_utc`, `runtime_sec`, `error_count`, `status`, đường dẫn log).
  * **E2E Runtime:** `46.21s` | **Storage Pipeline:** `44.73s` | **Error:** `0` | **Status:** `SUCCESS`.
* **Evidence:** `DoAn_4/reports/DoAn_4.md`, `DoAn_4/output/physical_plan.txt` (`InMemoryTableScan 127.7 MiB`), `DoAn_5/output/benchmark_storage.csv`, Commit `799cc00`.

![Hình 2 — Spark UI SQL/DataFrame của DoAn5_Serving_SQL](../image/DataFram.png)
  *Hình 2 — Spark UI (`SQL / DataFrame`) của `DoAn5_Serving_SQL`: 5/5 truy vấn hoàn tất (`COMPLETED`), từ tạo view tạm (`44 ms`) đến xuất kết quả `toPandas` (`0.2s–0.4s`).*

> **[DÁN ẢNH 3 TẠI ĐÂY — Spark UI: Tab `Jobs` kèm biểu đồ `Event Timeline`]**  
> *Chú thích dưới ảnh:* Hình 3 — Biểu đồ `Event Timeline` (`21:35:33` → `21:35:36`, ~3 giây), xác nhận `Executor driver added`, không có lỗi và Spark có tái sử dụng stage (`skipped stages`).

---

## 05: Nghiệm thu thử & kế hoạch P7 (`05 / READINESS`)
> Hệ thống đã sẵn sàng bàn giao và bảo vệ cuối kỳ sau khi hoàn tất bước chạy xác nhận trên máy demo.

* **Status:** **READY (Sẵn sàng)** — Pipeline chạy end-to-end ổn định, tối ưu `10.4×`, 6/6 test `T01–T06` PASS, tài liệu đầy đủ.
* **Risk / blocker:**
  * **P0:** Không còn.
  * **P1:** Chưa kiểm thử tải lớn `>10GB` (giới hạn RAM local).
  * **P2:** Đã PASS trên máy thật; hoàn tất chụp Spark UI, lưu ý gom 64 file nhỏ ở Silver và cross-check clone sạch.
* **Handover:** Repo GitHub đầy đủ `DoAn_2` → `DoAn_6`, `README.md` hướng dẫn chạy 1 lệnh, `requirements.txt`, tag chốt `v1.0`, thư mục `slides/` chứa 3 bài báo cáo.
* **Next action:** Xác nhận `test_suite.py` & `benchmark_storage.py` (Việt, Lộc) → Chụp ảnh Spark UI & ghép (Long) → Cross-check clone sạch (Đức, Thuần) trước Buổi 15.
* **Final demo:** Demo live 3 phút: chạy `run_e2e.py` (~46s) → hiển thị bảng Gold & `test-results.csv`. Dự phòng: video quay màn hình 1080p + lưu sẵn output CSV/log/ảnh tĩnh Spark UI.

---

## 06: Kế hoạch hoàn thiện trước Buổi 15 (`06 / NEXT ACTION`)
> Phân công cụ thể cho từng thành viên Nhóm 9 nhằm đảm bảo tiêu chí **Chạy được – Chạy đúng – Bàn giao được**.

* **Việc 1:** Chạy `DoAn_5/src/benchmark_storage.py` & `DoAn_6/src/test_suite.py` trên tập `284,809` dòng thật *(Phụ trách: Việt & Lộc | Hạn: trước Buổi 15 | Xác nhận: có `benchmark_storage.csv` & 6/6 PASS)*.
* **Việc 2:** Chụp ảnh Spark UI (`Jobs` / `SQL / DataFrame`) và kiểm tra chéo `README.md` bằng cách clone repo sang thư mục mới *(Phụ trách: Đức & Thuần | Xác nhận: chạy sạch không lỗi môi trường)*.
* **Demo cuối kỳ:** Diễn tập thuyết trình 10 phút chia đều cho các thành viên + quay video demo backup 1080p đề phòng lỗi mạng/máy chiếu *(Phụ trách: Long & cả nhóm)*.
* **Commit cuối:** Chốt commit cuối & gắn tag `v1.0` trên GitHub trước giờ bảo vệ 24h; toàn nhóm rà soát chéo Final Defense và file nộp *(Xác nhận: Nguyễn Công Việt - Trưởng nhóm)*.