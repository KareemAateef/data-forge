"""
upload_to_hdfs.py
-----------------
يرفع الملفات من /data/raw/ إلى HDFS
"""

import subprocess
import os
import sys
from datetime import datetime

NAMENODE = os.getenv("HDFS_NAMENODE", "namenode:9000")
RAW_DIR  = os.path.join(os.path.dirname(__file__), "..", "data", "raw")

def run_hdfs_cmd(args: list) -> bool:
    """يشغل HDFS command ويرجع True لو نجح"""
    cmd = ["hdfs", "dfs"] + args
    print(f"  $ {' '.join(cmd)}")
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"  ❌ Error: {result.stderr.strip()}")
        return False
    return True

def upload_to_hdfs():
    today = datetime.now().strftime("%Y/%m/%d")
    hdfs_raw_path = f"/pipeline/raw/{today}"

    print(f"\n📤 Uploading data to HDFS: {hdfs_raw_path}")

    # إنشاء المجلدات
    run_hdfs_cmd(["-mkdir", "-p", hdfs_raw_path])
    run_hdfs_cmd(["-mkdir", "-p", "/pipeline/processed"])
    run_hdfs_cmd(["-mkdir", "-p", "/pipeline/output"])

    # رفع الملفات
    files = [f for f in os.listdir(RAW_DIR) if f.endswith(".csv")]
    if not files:
        print("❌ No CSV files found in data/raw/")
        sys.exit(1)

    for filename in files:
        local_path = os.path.join(RAW_DIR, filename)
        hdfs_dest  = f"{hdfs_raw_path}/{filename}"

        # احذف لو موجود قبل كده
        run_hdfs_cmd(["-rm", "-f", hdfs_dest])

        success = run_hdfs_cmd(["-put", local_path, hdfs_dest])
        if success:
            print(f"  ✅ Uploaded: {filename}")

    # تحقق
    print(f"\n📁 HDFS contents:")
    run_hdfs_cmd(["-ls", "-R", "/pipeline/raw"])


if __name__ == "__main__":
    upload_to_hdfs()
