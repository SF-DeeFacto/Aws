import time
import pymysql
import pandas as pd
from config import RDS_HOST, RDS_PORT, RDS_USER, RDS_PASS, RDS_DB

def _conn():
    return pymysql.connect(
        host=RDS_HOST, port=RDS_PORT, user=RDS_USER, password=RDS_PASS,
        db=RDS_DB, cursorclass=pymysql.cursors.DictCursor, autocommit=True,
        ssl={"ssl": {}}  # TLS
    )

SQL_SERIES_LIKE = """
SELECT DATE_FORMAT(minute,'%%Y-%%m-%%d %%H:%%i:00') AS ts,
       zone_id, sensor_type, sensor_id, ROUND(avg_val,2) AS val
FROM sensor_summary
WHERE LOWER(zone_id) LIKE LOWER(CONCAT(%s, '%%'))
  AND minute >= %s AND minute < %s
ORDER BY minute, sensor_type, sensor_id
"""

def get_series(zone_like: str, start_iso: str, end_iso: str) -> pd.DataFrame:
    t0 = time.time()
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(SQL_SERIES_LIKE, (zone_like, start_iso, end_iso))
        rows = cur.fetchall()
    print(f"[PERF] RDS summary SQL {time.time()-t0:.3f}s, rows={len(rows)}")
    return pd.DataFrame(rows)

SQL_ALERTS_LIKE = """
SELECT
    id,
  sensor_type,
  sensor_id,
  LOWER(zone_id) AS zone_id,
  DATE_FORMAT(alert_at_kst, '%%Y-%%m-%%d %%H:%%i:%%s') AS alert_at_kst
FROM sensor_alerts
WHERE LOWER(zone_id) LIKE LOWER(CONCAT(%s, '%%'))
  AND alert_at_kst >= %s
  AND alert_at_kst <  %s
ORDER BY alert_at_kst ASC
"""

def get_alerts_for_zone_like(zone_like: str, start_iso: str, end_iso: str) -> list[dict]:
    t0 = time.time()
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(SQL_ALERTS_LIKE, (zone_like, start_iso, end_iso))
        rows = cur.fetchall()
    print(f"[PERF] RDS alerts SQL {time.time()-t0:.3f}s, rows={len(rows)}")
    return rows
