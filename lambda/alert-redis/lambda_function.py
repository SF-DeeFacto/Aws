import os, json, base64, time, logging, traceback
from datetime import datetime, timezone, timedelta
import redis
import boto3
import pymysql

# =========[ 환경변수 ]=========
REDIS_HOST = os.environ.get('REDIS_HOST', '')
REDIS_PORT = int(os.environ.get('REDIS_PORT', '6379'))
TTL_SECONDS = int(os.environ.get('TTL_SECONDS', '300'))

THRESHOLD_COUNT = int(os.environ.get('THRESHOLD_COUNT', '5'))
SENSOR_TYPES = ["electrostatic", "temperature", "humidity", "particle", "winddirection"]
PARTICLE_PREFIXES = ["particle_0_1", "particle_0_3", "particle_0_5"]
PREFIX_MAP = {"particle": PARTICLE_PREFIXES}

SQS_QUEUE_URL = os.environ.get('SQS_QUEUE_URL')  # optional
IS_FIFO = bool(SQS_QUEUE_URL and SQS_QUEUE_URL.endswith('.fifo'))
SNS_TOPIC_ARN = os.environ.get('SNS_TOPIC_ARN')  # optional

DB_HOST = os.environ.get('DB_HOST')
DB_PORT = int(os.environ.get('DB_PORT', '3306'))
DB_USER = os.environ.get('DB_USER')
DB_PASS = os.environ.get('DB_PASS')
DB_NAME = os.environ.get('DB_NAME')
DB_TABLE = os.environ.get('DB_TABLE', 'sensor_alerts')

LOG_LEVEL = os.getenv("LOG_LEVEL", "ERROR").upper()

INITIAL_THRESHOLDS = {
    "temperature": {"rule_type": "range", "min": 19.0, "max": 24.0},
    "humidity": {"rule_type": "range", "min": 32.0, "max": 52.0},
    "winddirection": {"rule_type": "range", "min": -20.0, "max": 20.0},
    "electrostatic": {"rule_type": "ge", "value": 100.0},
    "particle_0_1": {"rule_type": "ge", "value": 1045.0},
    "particle_0_3": {"rule_type": "ge", "value": 108.0},
    "particle_0_5": {"rule_type": "ge", "value": 39.0},
}

# =========[ 로거/클라이언트 ]=========
logger = logging.getLogger()
logger.setLevel(getattr(logging, LOG_LEVEL, logging.ERROR))
sqs = boto3.client('sqs') if SQS_QUEUE_URL else None
sns = boto3.client('sns') if SNS_TOPIC_ARN else None
KST = timezone(timedelta(hours=9))


def logi(stage, **kw):
    """INFO 레벨 구조 로그(필요 시만 출력)."""
    if logger.isEnabledFor(logging.INFO):
        kw["stage"] = stage
        logger.info(json.dumps(kw, default=str, ensure_ascii=False))


def logw(stage, **kw):
    if logger.isEnabledFor(logging.WARNING):
        kw["stage"] = stage
        logger.warning(json.dumps(kw, default=str, ensure_ascii=False))


def loge(stage, **kw):
    kw["stage"] = stage
    kw["level"] = "ERROR"
    kw["trace"] = kw.get("trace") or traceback.format_exc(limit=5)
    logger.error(json.dumps(kw, default=str, ensure_ascii=False))


# =========[ 공통 유틸 ]=========
def _norm(s: str) -> str:
    return (s or "").strip().lower()


def _iso_to_epoch_seconds(s):
    try:
        return int(datetime.fromisoformat((s or "").replace("Z", "+00:00")).timestamp())
    except Exception:
        return None


def _epoch_to_kst_dt(epoch: int):
    try:
        dt = datetime.fromtimestamp(int(epoch), tz=timezone.utc)
        return dt.astimezone(KST).replace(tzinfo=None)
    except Exception:
        return None


def _iso_to_kst_dt(s: str):
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(KST).replace(tzinfo=None)
    except Exception:
        return None


def _is_alert(sensor_key: str, v) -> bool:
    if v is None:
        return False
    try:
        v = float(v)
    except Exception:
        return False
    if sensor_key == "temperature":   return v < INITIAL_THRESHOLDS["temperature"]["min"] or v > \
        INITIAL_THRESHOLDS["temperature"]["max"]
    if sensor_key == "humidity":      return v < INITIAL_THRESHOLDS["humidity"]["min"] or v > \
        INITIAL_THRESHOLDS["humidity"]["max"]
    if sensor_key == "winddirection": return v < INITIAL_THRESHOLDS["winddirection"]["min"] or v > \
        INITIAL_THRESHOLDS["winddirection"]["max"]
    if sensor_key == "electrostatic": return v >= INITIAL_THRESHOLDS["electrostatic"]["value"]
    if sensor_key == "particle_0_1":  return v >= INITIAL_THRESHOLDS["particle_0_1"]["value"]
    if sensor_key == "particle_0_3":  return v >= INITIAL_THRESHOLDS["particle_0_3"]["value"]
    if sensor_key == "particle_0_5":  return v >= INITIAL_THRESHOLDS["particle_0_5"]["value"]
    return False


# =========[ DB 커넥션 재사용 ]=========
_db_conn = None


def get_db():
    global _db_conn
    if _db_conn:
        try:
            _db_conn.ping(reconnect=True)
            return _db_conn
        except Exception:
            _db_conn = None
    if not all([DB_HOST, DB_USER, DB_PASS, DB_NAME]):
        raise RuntimeError("DB connection env missing")
    _db_conn = pymysql.connect(
        host=DB_HOST, port=DB_PORT, user=DB_USER, password=DB_PASS, db=DB_NAME,
        charset='utf8mb4', autocommit=False, cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=5
    )
    try:
        with _db_conn.cursor() as cur:
            cur.execute("SET time_zone = '+09:00'")
    except Exception:
        pass
    return _db_conn


def _get_thresholds(zone_id: str):
    z = (zone_id or "").strip().lower()
    z = z[0]
    sql = """
          SELECT sensor_type, warning_high, warning_low, alert_high, alert_low
          FROM sensor_threshold
          WHERE zone_id = %s \
          """

    conn = get_db()

    try:
        with conn.cursor() as cur:
            cur.execute(sql, (z,))
            rows = cur.fetchall()

            for r in rows:
                stype = (r["sensor_type"] or "").strip().lower()
                if not stype or stype not in INITIAL_THRESHOLDS:
                    continue

                # range 타입
                if INITIAL_THRESHOLDS[stype]["rule_type"] == "range":
                    if r.get("alert_low") is not None:
                        INITIAL_THRESHOLDS[stype]["min"] = float(r["alert_low"])
                    if r.get("alert_high") is not None:
                        INITIAL_THRESHOLDS[stype]["max"] = float(r["alert_high"])

                # ge 타입
                elif INITIAL_THRESHOLDS[stype]["rule_type"] == "ge":
                    if r.get("alert_high") is not None:
                        INITIAL_THRESHOLDS[stype]["value"] = float(r["alert_high"])

                # le 타입
                elif INITIAL_THRESHOLDS[stype]["rule_type"] == "le":
                    if r.get("alert_low") is not None:
                        INITIAL_THRESHOLDS[stype]["value"] = float(r["alert_low"])

        # 변경된 상태 로그 출력
        # print(json.dumps({
        #         "stage": "THRESHOLDS.UPDATED",
        #         "zone": z,
        #         "thresholds": INITIAL_THRESHOLDS
        #     }, ensure_ascii=False))


    except Exception as e:
        logw("THRESHOLDS.QUERY_FAIL", zone=z, err=str(e))


def save_rows_to_rds(rows):
    if not rows:
        return 0
    sql = f"""
    INSERT INTO {DB_TABLE}
        (sensor_type, sensor_id, alert_at_kst, val, unit, zone_id)
    VALUES (%s,%s,%s,%s,%s,%s)
    ON DUPLICATE KEY UPDATE
        alert_at_kst = VALUES(alert_at_kst),
        val = VALUES(val),
        unit = VALUES(unit),
        zone_id = VALUES(zone_id)
    """
    t0 = time.perf_counter()
    conn = get_db()
    with conn.cursor() as cur:
        cur.executemany(sql, rows)
    conn.commit()
    ms = int((time.perf_counter() - t0) * 1000)
    logi("DISPATCH.RDS", saved=len(rows), ms=ms)
    return len(rows)


def _publish_error(subject, message_dict):
    if not sns:
        return
    try:
        sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject[:100],
            Message=json.dumps(message_dict)[:240000]
        )
    except Exception:
        # SNS 실패는 조용히 통과
        pass


# =========[ Redis 클라이언트 ]=========
def _redis():
    return redis.Redis(
        host=REDIS_HOST, port=REDIS_PORT, decode_responses=True,
        ssl=True, ssl_cert_reqs=None,
        socket_connect_timeout=3, socket_timeout=10
    )


# =========[ 1) payload 적재 ]=========
def ingest_alerts_from_payload(r, event, req_id):
    stats = {"ingest_alerts": 0, "skipped_parse": 0, "no_records": False, "lines": 0}
    payload = event.get("payload")

    if not payload:
        stats["no_records"] = True
        logger.info(json.dumps({"stage": "INGEST", "req": req_id, "no_payload": True}, ensure_ascii=False))
        return stats, {}

    try:
        decoded = base64.b64decode(payload)
        text = decoded.decode("utf-8").strip()
        lines = text.splitlines()
        stats["lines"] = len(lines)
        logger.info(json.dumps({"stage": "INGEST", "req": req_id, "lines": len(lines), "first_80": text[:80]},
                               ensure_ascii=False))
    except Exception as e:
        logger.error(json.dumps({"stage": "INGEST", "req": req_id, "error": "payload_decode_failed", "msg": str(e)},
                                ensure_ascii=False))
        return stats, {}

    touched = {}

    def _touch(prefix, sid):
        s = touched.get(prefix)
        if s is None:
            s = set()
            touched[prefix] = s
        s.add(sid)

    t0 = time.perf_counter()
    for ln in lines:
        try:
            data = json.loads(ln)
        except Exception:
            stats["skipped_parse"] += 1
            continue

        sensor_type = _norm(data.get("sensor_type"))
        ta = data.get("thing_attributes", {}) or {}
        sensor_id = (ta.get("sensor_id") or "").upper()
        zone_id = (ta.get("zone_id") or "").lower()
        tssec = _iso_to_epoch_seconds(data.get("timestamp")) or int(time.time())

        _get_thresholds(zone_id)

        if sensor_type == "particle":
            size_val_map = {
                "particle_0_1": data.get("val_0_1_um"),
                "particle_0_3": data.get("val_0_3_um"),
                "particle_0_5": data.get("val_0_5_um"),
            }
            for size_key, val in size_val_map.items():
                if _is_alert(size_key, val):
                    key = f"alert:{size_key}:{sensor_id}:{tssec}"
                    doc = {
                        "timestamp": data.get("timestamp"),
                        "sensor_type": "particle",
                        "sensor_key": size_key,
                        "unit": data.get("unit", ""),
                        "val": val,
                        "sensor_id": sensor_id,
                        "zone_id": zone_id,
                    }
                    if r:
                        r.set(key, json.dumps(doc), ex=TTL_SECONDS)
                    stats["ingest_alerts"] += 1
                    _touch(size_key, sensor_id)
        else:
            sensor_key = sensor_type
            val = data.get("val")
            if _is_alert(sensor_key, val):
                key = f"alert:{sensor_key}:{sensor_id}:{tssec}"
                doc = {
                    "timestamp": data.get("timestamp"),
                    "sensor_type": sensor_type,
                    "sensor_key": sensor_key,
                    "unit": data.get("unit", ""),
                    "val": val,
                    "sensor_id": sensor_id,
                    "zone_id": zone_id,
                }
                if r:
                    r.set(key, json.dumps(doc), ex=TTL_SECONDS)
                stats["ingest_alerts"] += 1
                _touch(sensor_key, sensor_id)

    ms = int((time.perf_counter() - t0) * 1000)
    logger.info(json.dumps({
        "stage": "INGEST.DONE", "req": req_id,
        "lines": stats["lines"], "alerts": stats["ingest_alerts"], "skipped": stats["skipped_parse"],
        "touched": {k: list(v) for k, v in touched.items()}, "ms": ms
    }, ensure_ascii=False))
    return stats, touched


# =========[ 2)+3) 스캔→SQS/RDS ]=========
def process_redis_and_dispatch(r, req_id, targets):
    stats = {
        "checked_keys": 0, "alerts_sent": 0, "rds_saved": 0,
        "sqs_failures": 0, "rds_map_failures": 0, "ts_mismatch": 0
    }

    if not targets:
        logger.info(json.dumps({"stage": "SCAN.SKIP", "req": req_id, "reason": "no_targets"}, ensure_ascii=False))
        return stats
    if not r:
        logger.info(json.dumps({"stage": "SCAN.SKIP", "req": req_id, "reason": "no_redis_dry_run"}, ensure_ascii=False))
        return stats

    try:
        r.ping()
        logger.info(json.dumps({"stage": "SCAN.START", "req": req_id}, ensure_ascii=False))
    except Exception as e:
        logger.error(json.dumps({"stage": "SCAN", "req": req_id, "error": "redis_ping_failed", "msg": str(e)},
                                ensure_ascii=False))
        return stats

    rds_rows = []
    for prefix, sensor_ids in targets.items():
        for sensor_id in sensor_ids:
            pattern = f"alert:{prefix}:{sensor_id}:*"
            latest_ts = None
            latest_key = None
            count = 0

            for k in r.scan_iter(match=pattern, count=200):
                parts = k.split(':')
                if len(parts) < 4:
                    continue
                try:
                    ts = int(parts[-1])
                except ValueError:
                    continue
                count += 1
                if (latest_ts is None) or (ts > latest_ts):
                    latest_ts, latest_key = ts, k
                stats["checked_keys"] += 1

            if count < THRESHOLD_COUNT or not latest_key:
                logger.info(json.dumps(
                    {"stage": "SCAN.TARGET", "req": req_id, "prefix": prefix, "sensor_id": sensor_id, "count": count,
                     "hit": False}, ensure_ascii=False))
                continue

            body = r.get(latest_key)

            # SQS 전송
            if body and sqs:
                try:
                    params = {"QueueUrl": SQS_QUEUE_URL, "MessageBody": body}
                    if IS_FIFO:
                        params["MessageGroupId"] = f"{prefix}:{sensor_id}"
                        params["MessageDeduplicationId"] = str(latest_ts)
                    sqs.send_message(**params)
                    stats["alerts_sent"] += 1
                except Exception as e:
                    stats["sqs_failures"] += 1
                    logger.warning(
                        json.dumps({"stage": "DISPATCH.SQS", "req": req_id, "warn": "send_failed", "err": str(e)},
                                   ensure_ascii=False))

            # RDS 버퍼 적재
            try:
                if not body:
                    continue
                doc = json.loads(body)
                rds_sensor_type = (doc.get("sensor_key") or doc.get("sensor_type") or str(prefix))
                unit = str(doc.get("unit") or "")
                zone_id = str(doc.get("zone_id") or "").strip().lower()
                iso_ts = doc.get("timestamp") or ""
                dt_kst = _iso_to_kst_dt(iso_ts) or _epoch_to_kst_dt(latest_ts)
                doc_epoch = _iso_to_epoch_seconds(iso_ts)
                if doc_epoch is not None and int(latest_ts) != int(doc_epoch):
                    stats["ts_mismatch"] += 1
                val = None
                if "val" in doc and doc["val"] is not None:
                    try:
                        val = float(doc["val"])
                    except Exception:
                        pass
                rds_rows.append((rds_sensor_type, str(sensor_id), dt_kst, val, unit, zone_id))
                logger.info(json.dumps(
                    {"stage": "SCAN.TARGET", "req": req_id, "prefix": prefix, "sensor_id": sensor_id, "count": count,
                     "hit": True}, ensure_ascii=False))
            except Exception as e:
                stats["rds_map_failures"] += 1
                logger.warning(json.dumps({"stage": "DISPATCH.RDS", "req": req_id, "warn": "map_failed", "err": str(e)},
                                          ensure_ascii=False))

    # RDS 일괄 저장
    if rds_rows:
        try:
            stats["rds_saved"] = save_rows_to_rds(rds_rows)
        except Exception as e:
            logger.error(json.dumps(
                {"stage": "DISPATCH.RDS", "req": req_id, "error": "save_failed", "rows": len(rds_rows), "msg": str(e)},
                ensure_ascii=False))

    logger.info(json.dumps({"stage": "SCAN.DONE", "req": req_id, **stats}, ensure_ascii=False))
    return stats


# =========[ 메인 핸들러 ]=========
def lambda_handler(event, context):
    start = time.perf_counter()

    req_id = getattr(context, "aws_request_id", "n/a")

    result = {
        "ingest": {"ingest_alerts": 0, "skipped_parse": 0, "no_records": False, "lines": 0},
        "process": {
            "checked_keys": 0, "alerts_sent": 0, "rds_saved": 0,
            "sqs_failures": 0, "rds_map_failures": 0, "ts_mismatch": 0
        },
        "execution_time_sec": 0.0
    }

    logger.info(json.dumps({
        "stage": "START", "req": req_id,
        "has_payload": bool(event.get("payload")),
        "payload_len": len(event.get("payload", "")),
        "env": {"REDIS_HOST": REDIS_HOST, "REDIS_PORT": REDIS_PORT,
                "TTL_SECONDS": TTL_SECONDS, "THRESHOLD_COUNT": THRESHOLD_COUNT,
                "IS_FIFO": IS_FIFO, "DB_TABLE": DB_TABLE}
    }, ensure_ascii=False))

    try:
        r = _redis()
        if r:
            t_ping = time.perf_counter()
            r.ping()
            logger.info(
                json.dumps({"stage": "REDIS.PING", "req": req_id, "ms": int((time.perf_counter() - t_ping) * 1000)},
                           ensure_ascii=False))

        start_time = time.time()

        # 1) 적재 → touched 수집
        ingest_stats, touched = ingest_alerts_from_payload(r, event, req_id)
        result["ingest"] = ingest_stats

        middle_time = time.time()

        # 2)+3) touched 대상만 처리
        result["process"] = process_redis_and_dispatch(r, req_id, touched)

        end_time = time.time()

        print(f"[TIMING] ingest={middle_time - start_time:.3f}s, process={end_time - middle_time:.3f}s")

        result["execution_time_sec"] = round(time.perf_counter() - start, 3)
        logger.info(json.dumps({"stage": "END", "req": req_id, "summary": result}, ensure_ascii=False))
        return {"statusCode": 200, "body": json.dumps(result, default=str)}

    except Exception as e:
        result["execution_time_sec"] = round(time.perf_counter() - start, 3)
        _publish_error(
            subject=f"[LAMBDA ERROR] {getattr(context, 'function_name', '')}",
            message_dict={"error": str(e), "partial": result, "event_sample": str(event)[:2000]}
        )
        logger.error(
            json.dumps({"stage": "END", "req": req_id, "error": str(e), "summary": result}, ensure_ascii=False))
        return {"statusCode": 500, "body": json.dumps({"error": "Lambda failed", **result}, default=str)}