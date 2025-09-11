import os, json, time, boto3
import pymysql

ATHENA_WORKGROUP = os.environ.get("ATHENA_WORKGROUP", "primary")
ATHENA_DATABASE  = os.environ.get("ATHENA_DATABASE", "default")
ATHENA_OUTPUT    = os.environ.get("ATHENA_OUTPUT")  # WorkGroup enforce OFF 대비

athena = boto3.client("athena")

def _param(event, name, default=None):
    for p in event.get("parameters", []):
      if p.get("name") == name:
        return p.get("value")

    body = (event.get("requestBody", {})
              .get("content", {})
              .get("application/json", {})
              .get("body", {}))
    if name in body:
      return body.get(name)

    return event.get(name, default)

# -------------------- RDS (thresholds) --------------------
RDS_HOST = os.environ.get("RDS_HOST", "")
RDS_PORT = int(os.environ.get("RDS_PORT", "3306"))
RDS_USER = os.environ.get("RDS_USER", "")
RDS_PASS = os.environ.get("RDS_PASS", "")
RDS_DB   = os.environ.get("RDS_DB", "")

def _conn():
    return pymysql.connect(
        host=RDS_HOST, port=RDS_PORT, user=RDS_USER, password=RDS_PASS,
        db=RDS_DB, cursorclass=pymysql.cursors.DictCursor, autocommit=True,
        ssl={"ssl": {}}  # TLS
    )

SQL_THRESHOLDS = """
SELECT zone_id, sensor_type, warning_high, warning_low, alert_high, alert_low
FROM sensor_threshold
WHERE LOWER(zone_id) = LOWER(%s)
"""

def get_sensor_thresholds_json(zone: str):
    """RDS에서 임계치 목록을 JSON(dict[sensor_type: dict])으로 반환"""
    t0 = time.time()
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(SQL_THRESHOLDS, (zone,))
        rows = cur.fetchall()  # rows: list[dict]
    print(f"[PERF] RDS THRESHOLDS SQL {time.time()-t0:.3f}s, rows={len(rows)}")

    result = {}
    for row in rows:
        stype = row.get("sensor_type")
        result[stype] = {
            "warning_high": row.get("warning_high"),
            "warning_low": row.get("warning_low"),
            "alert_high": row.get("alert_high"),
            "alert_low": row.get("alert_low"),
        }

    return result

# -------------------- Lambda Handler --------------------
def lambda_handler(event, context):
    # ---- 파라미터 ----
    zone = _param(event, "zone")  # "b01" 또는 "b%"
    if not zone:
        return _wrap({"ok": False, "error": "Missing params: zone"})

    # ---- Athena 쿼리 ----
    # 필요 없으면 이 블록을 삭제/주석 처리해도 됨.
    sql = f'SELECT * FROM "{ATHENA_DATABASE}"."{zone}"'
    params = {
        "QueryString": sql,
        "WorkGroup": ATHENA_WORKGROUP,
        "QueryExecutionContext": {"Database": ATHENA_DATABASE},
    }
    if ATHENA_OUTPUT:
        params["ResultConfiguration"] = {"OutputLocation": ATHENA_OUTPUT}

    qid = athena.start_query_execution(**params)["QueryExecutionId"]

    t0 = time.time()
    while True:
        qinfo = athena.get_query_execution(QueryExecutionId=qid)
        status = qinfo["QueryExecution"]["Status"]
        state  = status["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        if time.time() - t0 > 180:
            athena.stop_query_execution(QueryExecutionId=qid)
            return _wrap({"ok": False, "error": "Athena timeout", "qid": qid})
        time.sleep(1.0)

    if state != "SUCCEEDED":
        reason = status.get("StateChangeReason", "")
        aerr   = status.get("AthenaError", {})
        outloc = qinfo["QueryExecution"].get("ResultConfiguration", {}).get("OutputLocation")
        query  = qinfo["QueryExecution"].get("Query")
        return _wrap({
            "ok": False,
            "error": f"Athena {state}",
            "reason": reason,
            "athena_error": aerr,
            "workgroup": ATHENA_WORKGROUP,
            "database": ATHENA_DATABASE,
            "output_location": outloc,
            "qid": qid,
            "query": query
        })

    # ---- Athena 결과 수집 (열이름: [값들]) ----
    cols, next_token = None, None
    colwise, header_skipped = None, False

    while True:
        kw = {"QueryExecutionId": qid, "MaxResults": 1000}
        if next_token: kw["NextToken"] = next_token
        gr = athena.get_query_results(**kw)

        if cols is None:
            cols = [c["Name"] for c in gr["ResultSet"]["ResultSetMetadata"]["ColumnInfo"]]
            colwise = {c: [] for c in cols}

        for r in gr["ResultSet"]["Rows"]:
            data = [d.get("VarCharValue") if "VarCharValue" in d else None
                    for d in r.get("Data", [])]
            if not header_skipped and data == cols:
                header_skipped = True
                continue
            if len(data) < len(cols):
                data += [None] * (len(cols) - len(data))
            for idx, c in enumerate(cols):
                colwise[c].append(data[idx])

        next_token = gr.get("NextToken")
        if not next_token:
            break

    # ---- RDS 임계치 JSON 가져오기 ----
    try:
        thresholds = get_sensor_thresholds_json(zone)
    except Exception as e:
        # 임계치 조회 실패해도 본문은 전달하고, 에러 정보 추가
        thresholds = None
        thresholds_error = str(e)
    else:
        thresholds_error = None

    payload = {
        "ok": True,
        "zone": zone,
        "data": colwise,             # Athena 결과 (열이름: 배열)
        "thresholds": thresholds,    # RDS 결과 (list[dict])
        "thresholds_error": thresholds_error  # 실패 시 메시지, 성공 시 None
    }
    return _wrap(payload)

def _wrap(obj: dict):
    # Bedrock Agent 함수 응답 규격(TEXT body에 JSON 문자열)
    return {
        "messageVersion": "1.0",
        "response": {
            "actionGroup": "mes-data-fetch",   # 본인 AG 이름
            "function": "fetch_mesdata",       # 본인 함수명
            "functionResponse": {
                "responseBody": { "TEXT": { "body": json.dumps(obj, ensure_ascii=False) } }
            }
        }
    }
