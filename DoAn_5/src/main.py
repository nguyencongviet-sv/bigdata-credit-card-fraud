import os
import subprocess
import sys
import time

SRC_DIR = os.path.dirname(os.path.abspath(__file__))

STEPS = [
    ("Bước 1: Medallion Storage Pipeline (Bronze -> Silver -> Gold + Rerun)", "storage_pipeline.py"),
    ("Bước 2: Fair Benchmark (Silver CSV vs Silver Parquet)", "benchmark_storage.py"),
    ("Bước 3: Serving Layer (Spark SQL Queries on Gold)", "serving_query.py"),
]


def main():
    total_start = time.perf_counter()
    for title, script in STEPS:
        script_path = os.path.join(SRC_DIR, script)
        print("\n" + "=" * 72)
        print(f"RUNNING {title}")
        print("=" * 72)

        t0 = time.perf_counter()
        result = subprocess.run([sys.executable, script_path], check=False)
        elapsed = round(time.perf_counter() - t0, 2)

        if result.returncode != 0:
            print(f"[FAILED] {script} dừng với mã lỗi {result.returncode} sau {elapsed}s.")
            sys.exit(result.returncode)
        print(f"[OK] Hoàn tất {script} trong {elapsed}s.")

    total_elapsed = round(time.perf_counter() - total_start, 2)
    print("\n" + "=" * 72)
    print(f"DO AN 5 - TOÀN BỘ 3 BƯỚC HOÀN TẤT THÀNH CÔNG ({total_elapsed}s)")
    print("=" * 72)


if __name__ == "__main__":
    main()