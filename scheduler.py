# scheduler.py
import schedule
import threading
import time
import subprocess
import json
from datetime import datetime
import os

STATUS_FILE = "job_status.json"
HISTORY_FILE = "job_history.json"

def safe_read_json(path, default):
    """Safely read JSON file or reset to default if invalid/corrupted."""
    if not os.path.exists(path):
        with open(path, "w") as f:
            json.dump(default, f)
        return default
    try:
        with open(path, "r") as f:
            return json.load(f)
    except json.JSONDecodeError:
        with open(path, "w") as f:
            json.dump(default, f)
        return default

def update_status_and_history(job_name, status):
    """Update latest job status and append to history log."""
    latest_data = safe_read_json(STATUS_FILE, {})
    hist_data = safe_read_json(HISTORY_FILE, [])

    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    latest_data[job_name] = {
        "last_run": now_str,
        "status": status
    }

    # Save latest
    with open(STATUS_FILE, "w") as f:
        json.dump(latest_data, f, indent=2)

    # Append to history
    hist_data.append({
        "job": job_name,
        "timestamp": now_str,
        "status": status
    })
    with open(HISTORY_FILE, "w") as f:
        json.dump(hist_data, f, indent=2)

def run_job(script, job_name):
    """Run a Python job script and update logs."""
    try:
        result = subprocess.run(["python", f"jobs/{script}"], check=True, capture_output=True, text=True)
        print(f"{job_name} output:\n{result.stdout}")
        update_status_and_history(job_name, "✅ Success")
    except subprocess.CalledProcessError as e:
        print(f"{job_name} failed:\n{e.stderr}")
        update_status_and_history(job_name, f"❌ Failed: {e}")

def start_scheduler():
    """Schedule and start jobs in a background thread."""
    # Job schedules
    schedule.every(1).hours.do(run_job, "job1.py", "Job 1 - Sauvegarde")
    schedule.every(2).hours.do(run_job, "job2.py", "Job 2 - Change Detection")
    schedule.every(4).hours.do(run_job, "job3.py", "Job 3 - KPI Analysis")
    schedule.every(4).hours.do(run_job, "job4.py", "Job 4 - Data Filtering")

    # First immediate run
    run_job("job1.py", "Job 1 - Sauvegarde")
    run_job("job2.py", "Job 2 - Change Detection")
    run_job("job3.py", "Job 3 - KPI Analysis")
    run_job("job4.py", "Job 4 - Data Filtering")

    def loop():
        while True:
            schedule.run_pending()
            time.sleep(1)

    threading.Thread(target=loop, daemon=True).start()