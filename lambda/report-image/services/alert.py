import os
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from config import S3_BASE_PREFIX, ALERT_WINDOW_MIN, ATHENA_DB, ATHENA_TABLE
from utils.s3_utils import upload_png_only, make_short_url

from utils.utils import make_url_shorter

THRESHOLDS = {
    "temperature": {
        "normal":    (20.0, 22.0, "green",  0.18, "Normal"),
        "warn_low":  (19.0, 20.0, "yellow", 0.12, "Warning"),
        "warn_high": (22.0, 24.0, "yellow", 0.12, "Warning"),
        "alert_low": (float("-inf"), 19.0, "red", 0.10, "Alert"),
        "alert_high":(24.0, float("inf"), "red", 0.10, "Alert"),
    },
    "humidity": {
        "normal":    (40.0, 50.0, "green",  0.18, "Normal"),
        "warn_low":  (32.0, 40.0, "yellow", 0.12, "Warning"),
        "warn_high": (50.0, 52.0, "yellow", 0.12, "Warning"),
        "alert_low": (float("-inf"), 32.0, "red", 0.10, "Alert"),
        "alert_high":(52.0, float("inf"), "red", 0.10, "Alert"),
    },
    "winddirection": {
        "normal":    (-14.0, 14.0, "green",  0.18, "Normal"),
        "warn_low":  (-20.0, -14.0, "yellow", 0.12, "Warning"),
        "warn_high": (14.0, 20.0,   "yellow", 0.12, "Warning"),
        "alert_low": (float("-inf"), -20.0, "red", 0.10, "Alert"),
        "alert_high":(20.0, float("inf"),  "red", 0.10, "Alert"),
    },
    "electrostatic": {
        "normal":    (30.0, 80.0, "green",  0.18, "Normal"),
        "warn_high": (80.0, 100.0,"yellow", 0.12, "Warning"),
        "alert_high":(100.0, float("inf"), "red", 0.10, "Alert"),
    },
    "particle": {
        "good":      (0.0, 15.0,  "green",  0.18, "Good"),
        "moderate":  (15.0, 35.0, "yellow", 0.12, "Moderate"),
        "unhealthy": (35.0, float("inf"), "red", 0.10, "Unhealthy"),
    },
}
YLABEL = {
    "temperature": "Temperature (°C)",
    "humidity": "Humidity (%)",
    "winddirection": "Direction Deviation (°)",
    "electrostatic": "Electrostatic (V)",
    "particle": "PM2.5 (μg/m³)",
}

def _ensure_finite_ylim(ax):
    y_min, y_max = ax.get_ylim()
    if not (np.isfinite(y_min) and np.isfinite(y_max)) or y_min == y_max:
        ys = []
        for ln in ax.lines:
            y = ln.get_ydata()
            if y is not None:
                ys.append(np.asarray(y, dtype=float))
        if ys:
            ys = np.concatenate([y[np.isfinite(y)] for y in ys])
            if ys.size:
                y_min, y_max = float(np.min(ys)), float(np.max(ys))
                if y_min == y_max:
                    y_min -= 1.0; y_max += 1.0
                ax.set_ylim(y_min, y_max); return y_min, y_max
        ax.set_ylim(0.0, 1.0); return 0.0, 1.0
    return y_min, y_max

def draw_bands_for_type(sensor_type: str):
    bands = THRESHOLDS.get(sensor_type)
    if not bands: return
    ax = plt.gca()
    y_min, y_max = _ensure_finite_ylim(ax)
    used = set()
    for _, (ymin, ymax, color, alpha, label) in bands.items():
        lo = ymin if np.isfinite(ymin) else y_min
        hi = ymax if np.isfinite(ymax) else y_max
        lo = max(lo, y_min); hi = min(hi, y_max)
        if hi <= lo: continue
        lbl = label if label not in used else None
        ax.axhspan(lo, hi, color=color, alpha=alpha, label=lbl)
        used.add(label)

def build_sql_kst_window_single_sensor(start_kst: str, end_kst: str,
                                       zone_exact: str,
                                       sensor_type: str, sensor_id: str) -> str:
    esc = lambda s: (s or "").replace("'", "''")
    sensor_type = esc(sensor_type); sensor_id = esc(sensor_id); zone_exact = esc(zone_exact)
    return f"""
    SELECT
      from_iso8601_timestamp("timestamp") + INTERVAL '9' HOUR AS ts_kst,
      sensor_type,
      thing_attributes.sensor_id AS sensor_id,
      thing_attributes.zone_id   AS zone_id,
      val, unit
    FROM "{ATHENA_DB}"."{ATHENA_TABLE}"
    WHERE lower(sensor_type) = '{sensor_type.lower()}'
      AND lower(thing_attributes.sensor_id) = '{sensor_id.lower()}'
      AND lower(thing_attributes.zone_id) = '{zone_exact.lower()}'
      AND (from_iso8601_timestamp("timestamp") + INTERVAL '9' HOUR)
            BETWEEN TIMESTAMP '{start_kst}' AND TIMESTAMP '{end_kst}'
    ORDER BY ts_kst
    """

def plot_single_sensor_and_upload(df: pd.DataFrame, zone_label: str,
                                  start_kst: str, end_kst: str,
                                  sensor_type: str, sensor_id: str) -> str | None:
    df["ts_kst"] = pd.to_datetime(df["ts_kst"], errors="coerce")
    df["val"]    = pd.to_numeric(df["val"], errors="coerce")
    df = df.dropna(subset=["ts_kst","val"]).sort_values(["ts_kst"])
    if df.empty:
        return None

    fig, ax = plt.subplots(figsize=(20,5))
    ax.plot(df["ts_kst"], df["val"], label=sensor_id)
    ax.relim(); ax.autoscale_view()
    draw_bands_for_type(sensor_type)
    ax.set_title(f"[Alert] Zone {zone_label} {sensor_type}:{sensor_id} — {start_kst} ~ {end_kst} (KST)")
    ax.set_xlabel("KST Time"); ax.set_ylabel(YLABEL.get(sensor_type, "Value"))
    ax.legend(title="sensor_id"); plt.xticks(rotation=45)
    ax.grid(True, alpha=0.3); fig.tight_layout()

    safe = lambda s: s.replace(":","").replace(" ","")
    fname = f"{zone_label}_{sensor_type}_{sensor_id}_{safe(start_kst)}_{safe(end_kst)}.png"
    local_dir = "/tmp/image"; os.makedirs(local_dir, exist_ok=True)
    local_path = os.path.join(local_dir, fname)
    fig.savefig(local_path); plt.close(fig)

    s3_key = f"{S3_BASE_PREFIX}/alert/{zone_label}/{fname}"
    upload_png_only(local_path, s3_key)
    try:
        os.remove(local_path)
    except:
        pass

    # url pyshort로 다시 줄임
    return make_short_url(s3_key)
    # return make_url_shorter(make_short_url(s3_key))
