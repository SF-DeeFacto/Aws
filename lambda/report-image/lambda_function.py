import json
import time
from datetime import datetime, timedelta

from config import ALERT_WINDOW_MIN, S3_BASE_PREFIX
from utils.s3_utils import upload_text
from infra.rds import get_series, get_alerts_for_zone_like
from infra.athena import run_athena
from services.summary import draw_and_upload_summary
from services.alert import (
    build_sql_kst_window_single_sensor,
    plot_single_sensor_and_upload,
)
from services.report import build_html_report

# from a_utils.utils import make_url_shorter  # utils 로 바꾸려면 이 줄 사용
from utils.utils import make_url_shorter

# =====================[ EC2 스케줄러 전용 헬퍼 ]=====================
def _param(event, name, default=None):
    """EC2/직접 호출 전용: top-level만 사용"""
    return event.get(name, default)

def _ok(body: dict, code=200):
    """스케줄러에서 바로 파싱하기 쉬운 형식"""
    return {"statusCode": code, "body": json.dumps(body, ensure_ascii=False)}

def _err(msg, code=400):
    return _ok({"ok": False, "error": msg}, code)

# =====================[ Handler ]=====================
def lambda_handler(event, context):
    try:
        # func 분기 제거: 매 호출마다 Summary + Alerts 모두 수행
        zone_like = _param(event, "zone") or _param(event, "zone_like") or _param(event, "zone_id")
        start = _param(event, "start") or _param(event, "start_kst")
        end   = _param(event, "end")   or _param(event, "end_kst")

        missing = [n for n, v in {"zone": zone_like, "start": start, "end": end}.items() if not v]
        if missing:
            return _err(f"Missing params: {', '.join(missing)}", 400)

        # 1) Summary
        df_sum = get_series(zone_like, start, end)
        summary_urls = draw_and_upload_summary(df_sum, zone_like, start, end)

        # 2) Alerts
        alerts = get_alerts_for_zone_like(zone_like, start, end)
        alert_items = []
        for a in alerts:
            aid, styp, sid, z_exact, at = a["id"], a["sensor_type"], a["sensor_id"], a["zone_id"], a["alert_at_kst"]
            t = datetime.strptime(at, "%Y-%m-%d %H:%M:%S")
            start_kst = (t - timedelta(minutes=ALERT_WINDOW_MIN)).strftime("%Y-%m-%d %H:%M:%S")
            end_kst   = (t + timedelta(minutes=ALERT_WINDOW_MIN)).strftime("%Y-%m-%d %H:%M:%S")
            sql = build_sql_kst_window_single_sensor(start_kst, end_kst, z_exact, styp, sid)
            df_alert = run_athena(sql)
            url = plot_single_sensor_and_upload(df_alert, z_exact.upper(), start_kst, end_kst, styp, sid)
            alert_items.append({
                "id": aid,
                # "zone": z_exact,
                # "sensorType": styp,
                # "sensorId": sid,
                # "alertAtKst": at,
                # "window": [start_kst, end_kst],
                "imageUrl": url
            })

        # 3) HTML Report (기존 generate_report와 동일)
        report_key = f"{S3_BASE_PREFIX}/report/{zone_like}/{int(time.time())}.html"
        meta = {
          "summary": {"zone_like": zone_like, "start": start, "end": end,
                      "rows": int(len(df_sum)) if not df_sum.empty else 0},
          "alerts": {"count": len(alert_items)}
        }
        # html = build_html_report(meta, summary_urls, alert_items=alert_items)

        # 필요 시 짧은 URL로 래핑(프로젝트 환경에 맞게 유지)
        # report_url = upload_text(report_key, html)
        # report_url = make_url_shorter(upload_text(report_key, html))

        return _ok({
          "ok": True,
          "type": "full-report",
          # "reportUrl": report_url,
          "period": {"zone_like": zone_like, "start": start, "end": end},
          "summary": {"row_count": meta["summary"]["rows"], "chart_urls": summary_urls},
          "alerts": alert_items
        }, 200)

    except Exception as e:
        return _err(f"{type(e).__name__}: {e}", 500)
