# orch_lock.py (6 Dec 2026) - ONE orchestrator at a time (GitHub runs chain one after another; laptop is the follower).
#   take | refresh | release | stopasked | next      (R2 s2work/orch/lock.json, stop request s2work/orch/STOP)
import os, sys, json, time, urllib.request, boto3
from botocore.config import Config
B = os.environ.get("R2_BUCKET", "eduorbex-media"); K = "s2work/orch/lock.json"; ME = os.environ.get("GITHUB_RUN_ID", "local")
s3 = boto3.client("s3", endpoint_url=os.environ["CF_R2_ENDPOINT"], aws_access_key_id=os.environ["CF_R2_ACCESS_KEY_ID"],
                  aws_secret_access_key=os.environ["CF_R2_SECRET_ACCESS_KEY"], region_name="auto", config=Config(signature_version="s3v4"))
def cur():
    try: o = s3.get_object(Bucket=B, Key=K); return json.loads(o["Body"].read()), o["ETag"]
    except s3.exceptions.NoSuchKey: return None, None
def put(**kw): return s3.put_object(Bucket=B, Key=K, Body=json.dumps({"holder": ME, "t": time.time()}).encode(), ContentType="application/json", **kw)
cmd = sys.argv[1]
if cmd == "take":
    for _ in range(30):   # the previous run may still be saving its snapshot: wait up to ~15 min
        c, et = cur()
        if c is None or c.get("holder") == ME or time.time() - c.get("t", 0) > 10 * 60:
            try: put(IfNoneMatch="*") if c is None else put(IfMatch=et); print("lock taken"); sys.exit(0)
            except Exception: pass
        time.sleep(30)
    sys.exit(1)
if cmd == "refresh":
    c, et = cur()
    if c and c.get("holder") == ME: put(IfMatch=et)
    else: print("lock lost!")
if cmd == "release":
    c, et = cur()
    if c and c.get("holder") == ME: s3.delete_object(Bucket=B, Key=K)
if cmd == "stopasked":
    try: s3.head_object(Bucket=B, Key="s2work/orch/STOP"); sys.exit(0)
    except Exception: sys.exit(1)
if cmd == "next":
    r = urllib.request.Request(f"https://api.github.com/repos/{os.environ['GITHUB_REPOSITORY']}/actions/workflows/orch.yml/dispatches", method="POST",
                               data=json.dumps({"ref": "main", "inputs": {"dry": "0"}}).encode(),
                               headers={"Authorization": "Bearer " + os.environ["GITHUB_TOKEN"], "Accept": "application/vnd.github+json"})
    urllib.request.urlopen(r, timeout=30)
