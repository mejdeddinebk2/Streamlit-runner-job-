import warnings
warnings.simplefilter(action='ignore', category=FutureWarning)

import sys, importlib, os, json, pandas as pd, logging
from datetime import datetime, date
import streamlit as st
from streamlit_autorefresh import st_autorefresh
import plotly.express as px
import threading, time, subprocess, schedule
from typing import Dict, Any, Tuple, Optional, List

# Optional clickable timeline
try:
    from streamlit_plotly_events import plotly_events
    PLOT_CLICKS = True
except Exception:
    PLOT_CLICKS = False

# ===== Paths =====
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
JOBS_DIR = os.path.join(BASE_DIR, "jobs")
DATA_DIR = os.path.join(BASE_DIR, "data")
LOGS_DIR = os.path.join(BASE_DIR, "logs")
os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(LOGS_DIR, exist_ok=True)

STATUS_FILE = os.path.join(BASE_DIR, "job_status.json")
HISTORY_FILE = os.path.join(BASE_DIR, "job_history.json")
LOG_FILE = os.path.join(BASE_DIR, "ui_scheduler.log")
CONFIG_FILE = os.path.join(BASE_DIR, "job_config.json")

# Optional orjson reload (avoids conflicts with some deps)
if "orjson" in sys.modules:
    del sys.modules["orjson"]
import orjson
importlib.reload(orjson)

# ===== Logging =====
logging.basicConfig(
    filename=LOG_FILE,
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logging.info("Starting Job Runner Platform • BASE_DIR=%s", BASE_DIR)

# ===== Config =====
TEST_MODE = os.getenv("JOB_TEST_MODE", "").lower() in ("1", "true", "yes")
REFRESH_INTERVAL_MS = 3000
SUBPROCESS_TIMEOUT_SEC = 300  # prevent hung child jobs
MAX_PREVIEW_ROWS = 50

# Concurrency/semaphore
file_lock = threading.Lock()
running_jobs: Dict[str, str] = {}  # job title -> HH:MM:SS
job_sema = threading.Semaphore(2)  # adjustable in Schedules tab
scheduled_handles: Dict[str, Any] = {}

# ===== Streamlit page =====
st.set_page_config(page_title="🚀 Job Runner Platform", page_icon="📊", layout="wide")
px.defaults.template = "plotly_dark"

# ===== CSS =====
st.markdown("""
<style>
body { background:#0E1117; color:#FAFAFA; }
.jobframe { background:#141a25; border:1px solid #263046; border-radius:12px; padding:16px; margin:10px; }
.job-title { font-weight:700; font-size:18px; margin-bottom:6px; }
.job-stat { font-size:13px; color:#cfd8e3; margin-right:18px; display:inline-block; }
.kpi {
  padding:20px; border-radius:12px; text-align:center;
  font-weight:bold; font-size:18px; margin:10px;
  box-shadow: 2px 2px 10px rgba(0,0,0,0.4);
}
.success {background:linear-gradient(45deg,#2e7d32,#43a047); color:white;}
.fail {background:linear-gradient(45deg,#c62828,#e53935); color:white;}
.neutral {background:linear-gradient(45deg,#1565c0,#1e88e5); color:white;}
.timing {background:linear-gradient(45deg,#6a1b9a,#8e24aa); color:white;}
</style>
""", unsafe_allow_html=True)

# ===== New Jobs Only =====
# Each job fetches a product and writes data/<slug>.csv and data/<slug>_metrics.json
JOB_SCRIPTS: Dict[str, Dict[str, str]] = {
    "job1.py": {"title": "Job 1 - Urea US Gulf"},
    "job2.py": {"title": "Job 2 - Urea Brazil"},
    "job3.py": {"title": "Job 3 - Natural Gas"},
    "job4.py": {"title": "Job 4 - Brent Crude"},
}
JOB_ORDER: List[str] = ["job1.py", "job2.py", "job3.py", "job4.py"]

# product slug mapping for previews
JOB_PRODUCT_MAP: Dict[str, str] = {
    "job1.py": "urea-granular-fob-us-gulf",
    "job2.py": "urea-granular-cfr-brazil",
    "job3.py": "natural-gas",
    "job4.py": "brent-crude-oil",
}

# ===== Utils =====
def safe_read_json(path: str, default: Any):
    try:
        if not os.path.exists(path):
            with open(path, "w", encoding="utf-8") as f:
                json.dump(default, f, indent=2)
            return default
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default

def safe_write_json(path: str, obj: Any):
    with file_lock:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(obj, f, indent=2)

def reset_logs():
    try:
        with open(STATUS_FILE, "w", encoding="utf-8") as f: f.write("{}")
        with open(HISTORY_FILE, "w", encoding="utf-8") as f: f.write("[]")
        st.success("Logs cleared.")
    except Exception as e:
        st.error(f"Reset failed: {e}")

def tail_file(path: str, n: int = 200) -> str:
    try:
        with open(path, "r", encoding="utf-8", errors="ignore") as f:
            return "".join(f.readlines()[-n:])
    except Exception:
        return ""

def job_log_path(script: str) -> str:
    base = os.path.splitext(script)[0]
    return os.path.join(LOGS_DIR, f"{base}.log")

def write_job_log(script: str, text: str):
    try:
        with open(job_log_path(script), "a", encoding="utf-8", errors="ignore") as f:
            f.write(text + "\n")
    except Exception:
        pass

# ===== History / Status =====
def append_history(record: dict):
    with file_lock:
        hist = safe_read_json(HISTORY_FILE, [])
        if not isinstance(hist, list):
            hist = []
        hist.append(record)
        with open(HISTORY_FILE, "w", encoding="utf-8") as f:
            json.dump(hist, f, indent=2)

def update_status_and_history(job_name, status, started_at=None, finished_at=None):
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    if finished_at is None:
        finished_at = now

    with file_lock:
        latest = safe_read_json(STATUS_FILE, {})
        latest[job_name] = {"last_run": finished_at, "status": status}
        with open(STATUS_FILE, "w", encoding="utf-8") as f:
            json.dump(latest, f, indent=2)

    rec = {"job": job_name, "status": status, "timestamp": finished_at}
    if started_at:
        rec["started_at"] = started_at
        try:
            t0 = datetime.strptime(started_at, "%Y-%m-%d %H:%M:%S")
            t1 = datetime.strptime(finished_at, "%Y-%m-%d %H:%M:%S")
            rec["duration_sec"] = max(0, (t1 - t0).total_seconds())
        except Exception:
            pass
    append_history(rec)

def log_started(job_name, started_at):
    append_history({"job": job_name, "status": "▶ Started", "timestamp": started_at, "started_at": started_at})

# ===== Product data helpers =====
@st.cache_data(show_spinner=False, ttl=5)
def read_product_metrics(slug: str) -> dict:
    p = os.path.join(DATA_DIR, f"{slug}_metrics.json")
    try:
        return safe_read_json(p, {})
    except Exception:
        return {}

@st.cache_data(show_spinner=False, ttl=5)
def read_product_csv(slug: str) -> pd.DataFrame:
    p = os.path.join(DATA_DIR, f"{slug}.csv")
    if not os.path.exists(p):
        return pd.DataFrame(columns=["Date","Location","Product","Value","Quote Type","Settlement Date","detail"])
    try:
        df = pd.read_csv(p)
        # normalize types
        if "Date" in df.columns:
            df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
        if "Settlement Date" in df.columns:
            df["Settlement Date"] = pd.to_datetime(df["Settlement Date"], errors="coerce")
        df["__slug__"] = slug
        return df
    except Exception:
        return pd.DataFrame(columns=["Date","Location","Product","Value","Quote Type","Settlement Date","detail","__slug__"])

@st.cache_data(show_spinner=False, ttl=5)
def read_all_products() -> pd.DataFrame:
    dfs = []
    for slug in JOB_PRODUCT_MAP.values():
        dfs.append(read_product_csv(slug))
    if not dfs:
        return pd.DataFrame()
    return pd.concat(dfs, ignore_index=True)

# ===== Runner =====
def compute_job_metric_from_product(script: str) -> Tuple[str, Any]:
    slug = JOB_PRODUCT_MAP.get(script)
    if not slug:
        return ("-", 0)
    meta = read_product_metrics(slug)
    if meta and "last_value" in meta and meta["last_value"] is not None:
        return (f"{slug} last settlement", float(meta["last_value"]))
    if meta and "rows" in meta:
        return (f"{slug} rows", int(meta["rows"]))
    df = read_product_csv(slug)
    if not df.empty and "Value" in df.columns:
        val = pd.to_numeric(df["Value"], errors="coerce").dropna()
        if not val.empty:
            return (f"{slug} last settlement", float(val.iloc[-1]))
        return (f"{slug} rows", int(len(df)))
    return ("-", 0)

def run_job_with_started(script, job_title, started_at=None):
    job_sema.acquire()
    running_jobs[job_title] = datetime.now().strftime("%H:%M:%S")
    try:
        path = os.path.join(JOBS_DIR, script)
        if not os.path.isfile(path):
            raise FileNotFoundError(path)
        if started_at is None:
            started_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            log_started(job_title, started_at)

        cmd = [sys.executable, path]
        write_job_log(script, f"[{started_at}] ▶ Started {job_title} -> {cmd}")
        result = subprocess.run(cmd, check=True, capture_output=True, text=True, cwd=BASE_DIR, timeout=SUBPROCESS_TIMEOUT_SEC)
        if result.stdout.strip():
            write_job_log(script, f"[STDOUT]\n{result.stdout}")
        if result.stderr.strip():
            write_job_log(script, f"[STDERR]\n{result.stderr}")

        finished_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        desc, val = compute_job_metric_from_product(script)
        # record outcome (description/value visible in sidebar via metrics json)
        update_status_and_history(job_title, "✅ Success", started_at=started_at, finished_at=finished_at)
        write_job_log(script, f"[{finished_at}] ✅ Success • {desc}: {val}")

    except subprocess.CalledProcessError as e:
        finished_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        update_status_and_history(job_title, f"❌ Failed: {e}", started_at=started_at, finished_at=finished_at)
        write_job_log(script, f"[{finished_at}] ❌ Failed: {e}")
    except subprocess.TimeoutExpired:
        finished_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        update_status_and_history(job_title, "❌ Failed: Timeout", started_at=started_at, finished_at=finished_at)
        write_job_log(script, f"[{finished_at}] ❌ Failed: Timeout after {SUBPROCESS_TIMEOUT_SEC}s")
    except Exception as e:
        finished_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        update_status_and_history(job_title, f"❌ Failed: {type(e).__name__}: {e}", started_at=started_at, finished_at=finished_at)
        write_job_log(script, f"[{finished_at}] ❌ Failed: {type(e).__name__}: {e}")
    finally:
        running_jobs.pop(job_title, None)
        job_sema.release()

def run_all_now():
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    for s, meta in JOB_SCRIPTS.items():
        log_started(meta["title"], ts)
    for s, meta in JOB_SCRIPTS.items():
        threading.Thread(target=run_job_with_started, args=(s, meta["title"], ts), daemon=True).start()

def run_new_jobs_once() -> int:
    """Run only jobs whose product CSV doesn't exist yet."""
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    ran = 0
    for s in JOB_ORDER:
        slug = JOB_PRODUCT_MAP.get(s)
        csvp = os.path.join(DATA_DIR, f"{slug}.csv")
        if not os.path.exists(csvp) or os.path.getsize(csvp) == 0:
            meta = JOB_SCRIPTS[s]
            log_started(meta["title"], ts)
            threading.Thread(target=run_job_with_started, args=(s, meta["title"], ts), daemon=True).start()
            ran += 1
    return ran

# ===== Scheduler / Config =====
def default_config() -> Dict[str, Any]:
    if TEST_MODE:
        cadence = {"job1.py":("seconds",15),"job2.py":("seconds",20),"job3.py":("seconds",25),"job4.py":("seconds",30)}
    else:
        cadence = {"job1.py":("minutes",30),"job2.py":("minutes",30),"job3.py":("minutes",30),"job4.py":("minutes",30)}
    return {
        "max_concurrency": 2,
        "kickoff_on_start": False,
        "jobs": {
            s: {"title": JOB_SCRIPTS[s]["title"], "enabled": True, "every": cadence[s][1], "unit": cadence[s][0]}
            for s in JOB_SCRIPTS
        }
    }

def load_config() -> Dict[str, Any]:
    cfg = safe_read_json(CONFIG_FILE, default_config())
    base = default_config()
    cfg.setdefault("max_concurrency", base["max_concurrency"])
    cfg.setdefault("kickoff_on_start", base["kickoff_on_start"])
    cfg.setdefault("jobs", base["jobs"])
    for s in JOB_SCRIPTS:
        cfg["jobs"].setdefault(s, base["jobs"][s])
        for k, v in base["jobs"][s].items():
            cfg["jobs"][s].setdefault(k, v)
    safe_write_json(CONFIG_FILE, cfg)
    return cfg

def apply_max_concurrency(n: int):
    global job_sema
    job_sema = threading.Semaphore(max(1, n))

def schedule_from_config(cfg: Dict[str, Any]):
    global scheduled_handles
    scheduled_handles = {}
    try:
        schedule.clear()
    except Exception:
        pass

    apply_max_concurrency(int(cfg.get("max_concurrency", 2)))

    for s, meta in cfg["jobs"].items():
        if not meta.get("enabled", True):
            continue
        every = int(meta.get("every", 30))
        unit = meta.get("unit", "minutes")
        title = meta.get("title", JOB_SCRIPTS[s]["title"])
        try:
            job = getattr(schedule.every(every), unit).do(run_job_with_started, s, title)
            scheduled_handles[s] = job
        except Exception as e:
            logging.warning("Unable to schedule %s: %s", s, e)

def next_run_for(script: str) -> Optional[datetime]:
    h = scheduled_handles.get(script)
    try:
        return getattr(h, "next_run", None)
    except Exception:
        return None

def start_scheduler_from_config():
    cfg = load_config()
    schedule_from_config(cfg)
    if cfg.get("kickoff_on_start", False):
        run_all_now()

    def loop():
        while True:
            try:
                schedule.run_pending()
            except Exception:
                logging.exception("schedule.run_pending error")
            time.sleep(1)

    threading.Thread(target=loop, daemon=True).start()

def restart_scheduler():
    try:
        schedule.clear()
    except Exception:
        pass
    start_scheduler_from_config()

# Start scheduler once (no duplicate loops on reruns)
if not hasattr(st, "scheduler_started"):
    start_scheduler_from_config()
    st.scheduler_started = True

# ===== Sidebar =====
with st.sidebar:
    st.title("Controls")
    if st.button("▶ Run All Now"):
        run_all_now()
    if st.button("🆕 Run NEW Jobs Once"):
        n = run_new_jobs_once()
        st.success(f"Triggered {n} new jobs." if n else "No new jobs to initialize.")
    if st.button("🔁 Restart Scheduler"):
        restart_scheduler()
        st.success("Scheduler restarted.")
    if st.button("Reset All Logs 🔄"):
        reset_logs()
    st.markdown("—")
    st.subheader("Running")
    if running_jobs:
        for j, t in running_jobs.items():
            st.write(f"⏳ {j} (since {t})")
    else:
        st.caption("No jobs running.")
    st.markdown("—")
    with st.expander("📜 UI Log (tail)", expanded=False):
        st.code(tail_file(LOG_FILE, 200), language="log")

# ===== Load meta/history (with light safety) =====
latest = safe_read_json(STATUS_FILE, {})
history = safe_read_json(HISTORY_FILE, [])
df_latest = pd.DataFrame([{"Job": j, "Last Run": i.get("last_run"), "Status": i.get("status")} for j, i in latest.items()])
df_hist = pd.DataFrame(history)
if not df_hist.empty:
    if "timestamp" in df_hist.columns:
        df_hist["timestamp"] = pd.to_datetime(df_hist["timestamp"], errors="coerce")
    if "started_at" in df_hist.columns:
        df_hist["started_at"] = pd.to_datetime(df_hist["started_at"], errors="coerce")
    df_hist["date"] = df_hist["timestamp"].dt.date

# ===== Tabs =====
tab_overview, tab_data, tab_jobs, tab_sched, tab_logs = st.tabs(["Overview", "Data Explorer", "Jobs", "Schedules", "Logs"])

# ===== Overview =====
with tab_overview:
    st.subheader("Platform Overview")

    successes = df_hist['status'].str.contains("✅").sum() if "status" in df_hist else 0
    failures = df_hist['status'].str.contains("❌").sum() if "status" in df_hist else 0
    last_run = df_hist['timestamp'].max() if "timestamp" in df_hist else None

    c1, c2, c3, c4 = st.columns(4)
    c1.markdown(f"<div class='kpi neutral'>📂 Jobs<br>{len(JOB_SCRIPTS)}</div>", unsafe_allow_html=True)
    c2.markdown(f"<div class='kpi success'>✅ Success<br>{successes}</div>", unsafe_allow_html=True)
    c3.markdown(f"<div class='kpi fail'>❌ Failures<br>{failures}</div>", unsafe_allow_html=True)
    c4.markdown(f"<div class='kpi timing'>⏱ Last Run<br>{last_run}</div>", unsafe_allow_html=True)

    # Latest status donut
    if not df_hist.empty:
        df_last = df_hist.sort_values("timestamp").groupby("job").tail(1).copy()
        df_last["ok"] = df_last["status"].str.contains("✅", na=False)
        donut = (
            df_last["ok"]
            .value_counts(dropna=False)
            .rename(index={True: "Success", False: "Other"})
            .rename_axis("label")
            .reset_index(name="count")
        )
        fig_donut = px.pie(
            donut, names="label", values="count", hole=0.55, color="label",
            color_discrete_map={"Success": "#21ba45", "Other": "#db2828"},
            title="Latest status by job"
        )
        st.plotly_chart(fig_donut, use_container_width=True)

        grp = df_hist.groupby(["date", "status"]).size().reset_index(name="count")
        fig_bar = px.bar(
            grp, x="date", y="count", color="status",
            color_discrete_map={"✅ Success": "green", "❌ Failed": "red", "▶ Started": "dodgerblue"},
            barmode="group", title="Daily counts"
        )
        st.plotly_chart(fig_bar, use_container_width=True)

    # Product snapshot table (latest values from metrics)
    rows = []
    for s, slug in JOB_PRODUCT_MAP.items():
        meta = read_product_metrics(slug)
        rows.append({
            "Product": slug,
            "Rows": meta.get("rows"),
            "Last Value": meta.get("last_value"),
            "Updated": meta.get("generated_at")
        })
    st.markdown("### Products Snapshot")
    st.dataframe(pd.DataFrame(rows), use_container_width=True)

# ===== Data Explorer =====
with tab_data:
    st.subheader("📑 Data Explorer (products)")
    combined = read_all_products()
    if combined.empty:
        st.info("No product files yet. Run NEW Jobs Once to initialize.")
    else:
        # Filters
        products = sorted(combined["__slug__"].dropna().unique().tolist())
        f1, f2, f3 = st.columns([2,2,1])
        sel_products = f1.multiselect("Select products", products, default=products)
        min_d = pd.to_datetime(combined["Date"]).min()
        max_d = pd.to_datetime(combined["Date"]).max()
        d_from, d_to = f2.date_input("Date range", value=(min_d.date() if isinstance(min_d, pd.Timestamp) else date.today(), max_d.date() if isinstance(max_d, pd.Timestamp) else date.today()))
        n_rows = f3.slider("Rows", 5, MAX_PREVIEW_ROWS, min(MAX_PREVIEW_ROWS, len(combined)))

        dfv = combined.copy()
        if sel_products:
            dfv = dfv[dfv["__slug__"].isin(sel_products)]
        if isinstance(d_from, date) and isinstance(d_to, date) and "Date" in dfv.columns:
            dfv = dfv[(dfv["Date"] >= pd.to_datetime(d_from)) & (dfv["Date"] <= pd.to_datetime(d_to))]

        st.dataframe(dfv.tail(n_rows), use_container_width=True)
        # Compare line chart
        if "Date" in dfv.columns and "Value" in dfv.columns:
            try:
                dfp = dfv[["Date","Value","__slug__"]].dropna()
                fig = px.line(dfp.sort_values("Date"), x="Date", y="Value", color="__slug__", title="Settlement over time")
                st.plotly_chart(fig, use_container_width=True)
            except Exception:
                pass

        # Download combined selection
        csv = dfv.to_csv(index=False).encode("utf-8")
        st.download_button("📥 Download filtered data (CSV)", data=csv, file_name="products_filtered.csv", mime="text/csv")

# ===== Jobs =====
with tab_jobs:
    st.subheader("🛠 Jobs")
    if "selected_job" not in st.session_state:
        st.session_state["selected_job"] = None

    cols = st.columns(4)
    for i, script in enumerate(JOB_ORDER):
        title = JOB_SCRIPTS[script]["title"]
        slug = JOB_PRODUCT_MAP[script]
        with cols[i]:
            df_sel = df_hist[df_hist["job"] == title] if not df_hist.empty else pd.DataFrame()
            runs = len(df_sel)
            succ = df_sel["status"].str.contains("✅").sum() if not df_sel.empty else 0
            fail = df_sel["status"].str.contains("❌").sum() if not df_sel.empty else 0
            avg_dur = df_sel["duration_sec"].mean() if "duration_sec" in df_sel.columns and runs else None

            # last metric
            meta = read_product_metrics(slug)
            last_val = meta.get("last_value", meta.get("rows", "-"))

            running_badge = "<div class='job-stat'>⏳ Running</div>" if title in running_jobs else ""
            html = (
                "<div class='jobframe'>"
                f"<div class='job-title'>{title}</div>"
                f"<div class='job-stat'>Runs: {runs}</div>"
                f"<div class='job-stat'>✅ {succ}</div>"
                f"<div class='job-stat'>❌ {fail}</div>"
                f"<div class='job-stat'>Last: {last_val}</div>"
                f"{running_badge}"
                "</div>"
            )
            st.markdown(html, unsafe_allow_html=True)

            cba, cbb = st.columns(2)
            if cba.button("View", key=f"view_{i}"):
                st.session_state["selected_job"] = title
            if cbb.button("Run Now", key=f"run_{i}"):
                ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                log_started(title, ts)
                threading.Thread(target=run_job_with_started, args=(script, title, ts), daemon=True).start()
                st.success("Triggered.")

            # small product preview
            try:
                dfp = read_product_csv(slug)
                if not dfp.empty:
                    st.caption("Latest rows:")
                    st.dataframe(dfp.tail(5), use_container_width=True)
                else:
                    st.caption("No data file yet.")
            except Exception:
                st.caption("Preview not available.")

    # Timeline
    st.markdown("### 🕒 Execution Timeline (click to filter)")
    color_map = {"✅ Success": "green", "❌ Failed": "red", "▶ Started": "dodgerblue"}
    if not df_hist.empty:
        x_series = df_hist["started_at"].fillna(df_hist.get("timestamp")) if "started_at" in df_hist.columns else df_hist.get("timestamp")
        fig_tl = px.scatter(df_hist, x=x_series, y="job", color="status", color_discrete_map=color_map, size=[12]*len(df_hist))
        fig_tl.update_layout(margin=dict(l=10, r=10, t=10, b=10))
        if PLOT_CLICKS:
            events = plotly_events(fig_tl, click_event=True, hover_event=False, select_event=False, key="tl_clicks", override_height=420, override_width="100%")
            if events:
                clicked_job = events[0].get("y")
                if clicked_job:
                    st.session_state["selected_job"] = clicked_job
        else:
            st.plotly_chart(fig_tl, use_container_width=True)
    else:
        st.info("No history yet.")

    # Detailed view
    sel = st.session_state["selected_job"]
    if sel:
        st.markdown(f"## 🔍 {sel} • Details")
        df_sel = df_hist[df_hist["job"] == sel].copy() if not df_hist.empty else pd.DataFrame()
        cc1, _ = st.columns([1, 5])
        if cc1.button("Clear Selection"):
            st.session_state["selected_job"] = None

        if df_sel.empty:
            st.info("No runs yet for this job.")
        else:
            succ_sel = df_sel['status'].str.contains("✅").sum()
            fail_sel = df_sel['status'].str.contains("❌").sum()
            avg_dur = df_sel['duration_sec'].mean() if "duration_sec" in df_sel.columns else None
            k1, k2, k3, k4 = st.columns(4)
            k1.metric("Total Runs", len(df_sel))
            k2.metric("✅ Success", succ_sel)
            k3.metric("❌ Failures", fail_sel)
            k4.metric("Avg Duration (s)", f"{avg_dur:.1f}" if avg_dur else "-")

            r1c1, r1c2 = st.columns([2, 1])
            with r1c1:
                st.markdown("#### Timeline")
                x_s = df_sel["started_at"].fillna(df_sel.get("timestamp")) if "started_at" in df_sel.columns else df_sel.get("timestamp")
                fig_one = px.scatter(df_sel, x=x_s, y="job", color="status", color_discrete_map=color_map, size=[12]*len(df_sel))
                fig_one.update_yaxes(visible=False, showticklabels=False)
                st.plotly_chart(fig_one, use_container_width=True)
            with r1c2:
                st.markdown("#### Duration")
                if "duration_sec" in df_sel.columns:
                    fig_d = px.line(df_sel.sort_values("timestamp"), x="timestamp", y="duration_sec", markers=True)
                    st.plotly_chart(fig_d, use_container_width=True)
                else:
                    st.info("No duration captured yet.")

            # product data for this job
            sel_slug = None
            for s, meta in JOB_SCRIPTS.items():
                if meta["title"] == sel:
                    sel_slug = JOB_PRODUCT_MAP[s]
            if sel_slug:
                dfp = read_product_csv(sel_slug)
                if not dfp.empty:
                    st.markdown("#### 📈 Product data (last 50 rows)")
                    st.dataframe(dfp.tail(50), use_container_width=True)
                    if "Date" in dfp.columns and "Value" in dfp.columns:
                        try:
                            figp = px.line(dfp.sort_values("Date").tail(200), x="Date", y="Value", color_discrete_sequence=["#6C63FF"], title="Settlement over time")
                            st.plotly_chart(figp, use_container_width=True)
                        except Exception:
                            pass

            st.markdown("#### Latest Status")
            df_latest_sel = df_latest[df_latest["Job"] == sel] if not df_latest.empty else pd.DataFrame()
            st.dataframe(df_latest_sel, use_container_width=True)

            st.markdown("#### Full History (Selected Job)")
            st.dataframe(df_sel.sort_values("timestamp", ascending=False), use_container_width=True)

            csvx = df_sel.to_csv(index=False).encode("utf-8")
            st.download_button("📥 Download Selected Job History (CSV)", data=csvx, file_name=f"{sel.replace(' ','_')}_history.csv", mime="text/csv")

# ===== Schedules =====
with tab_sched:
    st.subheader("🗓 Schedules & Settings")
    cfg = load_config()
    mc = st.slider("Max concurrent jobs", 1, 8, int(cfg.get("max_concurrency", 2)))
    kickoff = st.checkbox("Kickoff on start (run all immediately)", value=bool(cfg.get("kickoff_on_start", False)))
    cfg["max_concurrency"] = mc
    cfg["kickoff_on_start"] = kickoff

    st.markdown("### Jobs")
    units = ["seconds", "minutes", "hours"]
    for s in JOB_ORDER:
        c = cfg["jobs"][s]
        u = c.get("unit", "minutes")
        if u not in units:
            u = "minutes"
        c1, c2, c3, c4 = st.columns([3, 1, 1, 2])
        c1.checkbox(JOB_SCRIPTS[s]["title"], value=c.get("enabled", True), key=f"en_{s}")
        c2.number_input("Every", min_value=1, value=int(c.get("every", 30)), key=f"ev_{s}")
        c3.selectbox("Unit", units, index=units.index(u), key=f"un_{s}")
        c4.write(f"Next: {next_run_for(s)}")

    if st.button("💾 Save & Restart Scheduler"):
        for s in JOB_ORDER:
            cfg["jobs"][s]["enabled"] = st.session_state[f"en_{s}"]
            cfg["jobs"][s]["every"] = int(st.session_state[f"ev_{s}"])
            cfg["jobs"][s]["unit"] = st.session_state[f"un_{s}"]
        safe_write_json(CONFIG_FILE, cfg)
        restart_scheduler()
        st.success("Saved and restarted.")

# ===== Logs =====
with tab_logs:
    st.subheader("📜 Logs")
    job_names = [JOB_SCRIPTS[s]["title"] for s in JOB_ORDER]
    title_to_script = {JOB_SCRIPTS[s]["title"]: s for s in JOB_ORDER}
    sel_job_title = st.selectbox("Job log", job_names)
    sel_script = title_to_script[sel_job_title]
    st.code(tail_file(job_log_path(sel_script), 400), language="log")
    st.download_button("Download job log", data=open(job_log_path(sel_script), "rb"), file_name=os.path.basename(job_log_path(sel_script)))

# ===== Auto refresh & Footer =====
st_autorefresh(interval=REFRESH_INTERVAL_MS, key="refresh")
st.caption(f"⏱ Mode: {'TEST (sec)' if TEST_MODE else 'PRODUCTION'} • Background jobs active • Refresh {REFRESH_INTERVAL_MS/1000:.0f}s • BASE_DIR={BASE_DIR}")