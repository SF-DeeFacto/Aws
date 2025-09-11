import re
import base64
from . import __init__  # noqa
from config import s3, S3_BUCKET, SHORT_BASE

def sanitize_for_key(s: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]", "", s or "")

def upload_png_only(local_path: str, key: str):
    s3.upload_file(local_path, S3_BUCKET, key, ExtraArgs={"ContentType": "image/png"})

def make_short_url(key: str, expires=7*24*3600) -> str:
    """SHORT_BASE 있으면 base64url로 숏링크, 없으면 presigned S3 URL"""
    if SHORT_BASE:
        enc = base64.urlsafe_b64encode(key.encode()).decode().rstrip("=")
        return f"{SHORT_BASE.rstrip('/')}/{enc}"
    return s3.generate_presigned_url(
        "get_object", Params={"Bucket": S3_BUCKET, "Key": key}, ExpiresIn=expires
    )

def upload_text(key: str, text: str, content_type="text/html; charset=utf-8") -> str:
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=text.encode("utf-8"),
                  ContentType=content_type)
    return make_short_url(key)