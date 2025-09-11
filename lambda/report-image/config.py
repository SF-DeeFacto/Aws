import os
import base64
import boto3
from botocore.config import Config

# =====================[ ENV ]=====================
# RDS
RDS_HOST = os.environ.get("RDS_HOST", "")
RDS_PORT = int(os.environ.get("RDS_PORT", "3306"))
RDS_USER = os.environ.get("RDS_USER", "")
RDS_PASS = os.environ.get("RDS_PASS", "")
RDS_DB   = os.environ.get("RDS_DB", "")

# S3 (공통 출력)
S3_BUCKET      = "deefacto-s3-report"
S3_REGION      = os.environ.get("S3_REGION")
S3_BASE_PREFIX = os.environ.get("S3_BASE_PREFIX", "reports")
SHORT_BASE     = os.environ.get("SHORT_BASE")  # e.g. https://img.example.com/r

# Athena (alert window raw)
ATHENA_REGION = os.environ.get("ATHENA_REGION")
ATHENA_DB     = os.environ.get("ATHENA_DB", "")
ATHENA_TABLE  = os.environ.get("ATHENA_TABLE")
ATHENA_OUTPUT = os.environ.get("ATHENA_OUTPUT")  # s3://bucket/prefix/

# 윈도우는 고정 10분이고 필요시 환경변수로만 조절.
ALERT_WINDOW_MIN = int(os.environ.get("ALERT_WINDOW_MIN", "10"))

# =====================[ Clients ]=====================
s3 = boto3.client("s3", region_name=S3_REGION, config=Config(signature_version="s3v4"))
athena = boto3.client("athena", region_name=ATHENA_REGION)