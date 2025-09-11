import json, base64, gzip, time
import boto3, requests
from requests_aws4auth import AWS4Auth
import logging

# ===== 설정 =====
region, service = 'ap-northeast-2', 'es'
host = ''
INDEX_PREFIX = 'iot'

# ===== 로깅 최소화 =====
LOG_LEVEL = "ERROR"  # 필요 시 환경변수로 INFO 등 올려서 디버그
logger = logging.getLogger()
logger.setLevel(getattr(logging, LOG_LEVEL, logging.ERROR))

# ===== 연결 재사용 =====
session = requests.Session()
_creds = boto3.Session().get_credentials().get_frozen_credentials()
awsauth = AWS4Auth(_creds.access_key, _creds.secret_key, region, service, session_token=_creds.token)

def _sanitize(s):
    s = (s or '').strip().lower()
    return ''.join(ch if ch.isalnum() or ch == '-' else '-' for ch in s).strip('-') or 'unknown'

def lambda_handler(event, context):
    t0 = time.perf_counter()
    try:
        lines = base64.b64decode(event['payload']).decode('utf-8').strip().splitlines()
        if not lines:
            return {'statusCode': 200, 'body': 'No records'}

        first = json.loads(lines[0])
        st = _sanitize(first.get('sensor_type', ''))
        index_name = f"{INDEX_PREFIX}-{st}" if INDEX_PREFIX else st

        parts = []
        out_docs = 0
        for ln in lines:
            r = json.loads(ln)
            ta = (r.get("thing_attributes", {}) or {})
            doc = {
                "timestamp": r.get("timestamp"),
                "sensor_type": str(r.get("sensor_type", "")).lower(),
                "unit": r.get("unit", ""),
                "sensor_id": (ta.get("sensor_id", "") or "").upper(),
                "zone_id": (ta.get("zone_id", "") or "").upper(),
            }
            if doc["sensor_type"] == "particle":
                if r.get("val_0_1_um") is not None: doc["val_0_1um"] = r["val_0_1_um"]
                if r.get("val_0_3_um") is not None: doc["val_0_3um"] = r["val_0_3_um"]
                if r.get("val_0_5_um") is not None: doc["val_0_5um"] = r["val_0_5_um"]
            else:
                doc["val"] = r.get("val")
            parts.append('{"index":{}}')
            parts.append(json.dumps(doc, separators=(',', ':')))
            out_docs += 1

        ndjson = ("\n".join(parts) + "\n").encode('utf-8')
        gz = gzip.compress(ndjson)

        url = f"{host}/{index_name}/_bulk"
        headers = {"Content-Type": "application/x-ndjson", "Content-Encoding": "gzip"}
        resp = session.post(url, auth=awsauth, data=gz, headers=headers, timeout=10)

        elapsed = time.perf_counter() - t0
        logger.info(f"Indexed {out_docs} docs into {index_name} in {elapsed:.3f}s")

        return {
            'statusCode': resp.status_code,
            'body': resp.text
        }

    except Exception as e:
        # 에러일 때만 한 줄 로그
        logger.exception("Lambda failed")
        return {"statusCode": 500, "body": str(e)}
