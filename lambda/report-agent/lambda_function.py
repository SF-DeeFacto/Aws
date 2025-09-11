import json
from datetime import datetime, timedelta
from config import ALERT_WINDOW_MIN, S3_BASE_PREFIX
from infra.rds import get_series, get_alerts_for_zone_like


# =====================[ Bedrock Action Group ]=====================
def _param(event, name, default=None):
    for p in event.get("parameters", []):
        if p.get("name") == name:
            return p.get("value")
    rb = event.get("requestBody", {}).get("content", {}).get("application/json", {}).get("properties", [])
    for prop in rb:
        if prop.get("name") == name:
            return prop.get("value")
    return default

def _ok(event, body: dict, code=200):
    return {
        "messageVersion": "1.0",
        "response": {
            "actionGroup": event.get("actionGroup") or "cleanroom-report",
            "function": event.get("function") or "unknown",
            "functionResponse": {
                "responseBody": {"TEXT": {"body": json.dumps(body, ensure_ascii=False)}}
            }
        },
        "sessionAttributes": event.get("sessionAttributes", {}),
        "promptSessionAttributes": event.get("promptSessionAttributes", {})
    }

def _err(event, msg, code=500):
    return _ok(event, {"ok": False, "error": msg, "code": code}, code)

# =====================[ Handler ]=====================
def lambda_handler(event, context):
    try:
        func = (event.get("function") or "").lower()

        # ---------- 리포트: Summary + Alerts (LIKE) ----------
        if func == "generate_report":
            zone_like  = _param(event, "zone")   # 예: 'a__', 'b%', 'b01'
            start = _param(event, "start")
            end   = _param(event, "end")
            missing = [n for n,v in {"zone": zone_like, "start": start, "end": end}.items() if not v]
            if missing:
                return _err(event, f"Missing params: {', '.join(missing)}", 400)

            # 1) Summary
            summaries = get_series(zone_like, start, end)
            summary_items = []
            for s in summaries:
                sensor_type, unit, avg_val, max_val, min_val = s["sensor_type"], s["unit"], s["avg_avg_val"], s["max_max_val"], s["min_min_val"]
                summary_items.append({
                    "sensorType": sensor_type,
                    "unit": unit,
                    "avgVal": round(float(avg_val), 1) if avg_val is not None else None,
                    "maxVal": round(float(max_val), 1) if max_val is not None else None,
                    "minVal": round(float(min_val), 1) if min_val is not None else None,
                })

            # summary_urls = draw_and_upload_summary(df_sum, zone_like, start, end)

            # 2) Alerts
            alerts = get_alerts_for_zone_like(zone_like, start, end)
            alert_items = []
            for a in alerts:
                aid, styp, sid, z_exact, at, val, unit = a["id"], a["sensor_type"], a["sensor_id"], a["zone_id"], a["alert_at_kst"], a["val"], a["unit"]
                t = datetime.strptime(at, "%Y-%m-%d %H:%M:%S")
                start_kst = (t - timedelta(minutes=ALERT_WINDOW_MIN)).strftime("%Y-%m-%d %H:%M:%S")
                end_kst   = (t + timedelta(minutes=ALERT_WINDOW_MIN)).strftime("%Y-%m-%d %H:%M:%S")
                # sql = build_sql_kst_window_single_sensor(start_kst, end_kst, z_exact, styp, sid)
                # df_alert = run_athena(sql)
                # url = plot_single_sensor_and_upload(df_alert, z_exact.upper(), start_kst, end_kst, styp, sid)
                alert_items.append({
                    "id": aid,
                    "zone": z_exact,
                    "sensorType": styp,
                    "sensorId": sid,
                    "alertAtKst": at,
                    "value": val,
                    "unit": unit
                    # "window": [start_kst, end_kst],
                    # "imageUrl": url,
                    # "row_count": int(len(df_alert)) if not df_alert.empty else 0
                })

            # 3) HTML Report
            # report_key = f"{S3_BASE_PREFIX}/report/{zone_like}/{int(time.time())}.html"
            # meta = {
            #   "summary": {"zone_like": zone_like, "start": start, "end": end,
            #               "rows": int(len(df_sum)) if not df_sum.empty else 0},
            #   "alerts": {"count": len(alert_items)}
            # }
            # html = build_html_report(meta, summary_urls, alert_items=alert_items)

            # url pyshort로 다시 줄임
            # report_url = upload_text(report_key, html)
            # report_url = make_url_shorter(upload_text(report_key, html))

            return _ok(event, {
              "ok": True,
              "type": "full-report",
              # "reportUrl": report_url,
              "period": {"zone_like": zone_like, "start": start, "end": end},
              "summary": summary_items,
              "alerts": alert_items
            }, 200)

        else:
            return _err(event, f"Unsupported function: {func}", 404)

    except Exception as e:
        return _err(event, f"{type(e).__name__}: {e}", 500)