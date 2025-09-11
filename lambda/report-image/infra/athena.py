import time
import io
import pandas as pd
import boto3
from config import athena as athena_client, ATHENA_DB, ATHENA_OUTPUT

def run_athena(query: str) -> pd.DataFrame:
    if not ATHENA_DB or not ATHENA_OUTPUT:
        raise RuntimeError("ATHENA_DB/ATHENA_OUTPUT env not set")
    t0 = time.time()
    resp = athena_client.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": ATHENA_DB},
        ResultConfiguration={"OutputLocation": ATHENA_OUTPUT},
    )
    qid = resp["QueryExecutionId"]
    while True:
        st = athena_client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if st["State"] in ("SUCCEEDED","FAILED","CANCELLED"):
            if st["State"] != "SUCCEEDED":
                raise RuntimeError(f"Athena {st['State']}: {st.get('StateChangeReason')}")
            break
        time.sleep(0.4)

    out = ATHENA_OUTPUT.replace("s3://","")
    bucket = out.split("/",1)[0]
    prefix = out.split("/",1)[1] if "/" in out else ""
    key = f"{prefix}{qid}.csv"

    body = boto3.resource("s3").Object(bucket, key).get()["Body"].read()
    df = pd.read_csv(io.BytesIO(body))
    print(f"[PERF] Athena {time.time()-t0:.3f}s, rows={len(df)}")
    return df
