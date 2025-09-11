import os
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from config import S3_BASE_PREFIX
from utils.s3_utils import sanitize_for_key, upload_png_only, make_short_url

from utils.utils import make_url_shorter

def draw_and_upload_summary(df: pd.DataFrame, zone_like: str, start_iso: str, end_iso: str) -> dict:
    if df.empty:
        return {}

    df["ts"] = pd.to_datetime(df["ts"], errors="coerce")
    df["val"] = pd.to_numeric(df["val"], errors="coerce")
    df = df.dropna(subset=["ts", "val"]).sort_values(["sensor_type", "sensor_id", "ts"])

    zone_key = sanitize_for_key(zone_like.replace("%", "ALL"))
    period_key = sanitize_for_key(
        f"{start_iso.replace(' ','').replace(':','').replace('-','')}-{end_iso.replace(' ','').replace(':','').replace('-','')}"
    )
    base_prefix = f"{S3_BASE_PREFIX}/summary/{zone_key}/{period_key}/"
    local_dir = "/tmp/image"; os.makedirs(local_dir, exist_ok=True)

    url_map = {}
    for stype, g in df.groupby("sensor_type"):
        plt.figure(figsize=(10, 5))
        for sid, sub in g.groupby("sensor_id"):
            plt.plot(sub["ts"], sub["val"], label=str(sid))
        plt.title(f"[Summary] Zone LIKE {zone_like} – {stype} ( {start_iso} ~ {end_iso} )")
        plt.xlabel("Time"); plt.ylabel("Value")
        plt.legend(title="sensor_id", ncol=2)
        plt.xticks(rotation=45); plt.grid(True, alpha=0.3)
        plt.tight_layout()

        fname = f"{zone_key}_{sanitize_for_key(stype)}_{period_key}.png"
        local_path = os.path.join(local_dir, fname)
        plt.savefig(local_path); plt.close()

        s3_key = base_prefix + fname
        upload_png_only(local_path, s3_key)

        # url pyshort로 다시 줄임
        url_map[stype] = make_short_url(s3_key)
        # url_map[stype] = make_url_shorter(make_short_url(s3_key))
        try:
            os.remove(local_path)
        except:
            pass

    return url_map
