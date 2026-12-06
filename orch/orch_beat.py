# orch_beat.py (6 Dec 2026) - heartbeat of the GitHub orchestrator, same shape as the laptop's health/laptop.json
#   (no arg) -> R2 s2work/ai_lane/health/github.json      logs -> upload log tails to s2work/orch/logs/<run>/
#   counts   -> one line of counts for the public Actions log
import os, sys, json, time, glob, boto3
from botocore.config import Config
D = os.environ["MB_DATA"].rstrip("/"); L = D + "/orchlogs"; AL = D + "/E/mb_builds/shorts_v1/ai_lane"
B = os.environ.get("R2_BUCKET", "eduorbex-media"); RUN = os.environ.get("GITHUB_RUN_ID", "local"); DRY = os.environ.get("ORCH_DRY") == "1"
LANES = {"lane (Meta feeder)": (AL + "/lane.log", 20), "app LANG4": (L + "/lang4_loop_console.txt", 45), "app MOCKQ": (L + "/mockq_loop_console.txt", 60),
         "app REVIEW1": (L + "/review_loop_console.txt", 60), "app REVIEW2/TEACH": (L + "/review2_loop_console.txt", 60),
         "app FINAL": (L + "/final_loop_console.txt", 45), "app STYLE": (L + "/style_loop_console.txt", 45),
         "app POLISH": (L + "/polish_loop_console.txt", 45), "R2 sync (15 min)": (L + "/sync.log", 25)}
def s3():
    return boto3.client("s3", endpoint_url=os.environ["CF_R2_ENDPOINT"], aws_access_key_id=os.environ["CF_R2_ACCESS_KEY_ID"],
                        aws_secret_access_key=os.environ["CF_R2_SECRET_ACCESS_KEY"], region_name="auto", config=Config(signature_version="s3v4"))
def since_start(pat):
    t0 = os.path.getmtime(L + "/restore.log") if os.path.exists(L + "/restore.log") else 0
    try:
        n = 0
        with open(AL + "/lane.log", encoding="utf-8", errors="ignore") as f:
            for line in f:
                if pat in line: n += 1
        return n
    except OSError: return 0
arg = sys.argv[1] if len(sys.argv) > 1 else ""
if arg == "counts":
    print(f"answers saved {since_start(' DONE ')} | feeds {since_start('FEED Meta')} | starts {since_start('WORKER START')}"); sys.exit()
if arg == "logs":
    c = s3()
    for p in glob.glob(L + "/*") + [AL + "/lane.log"]:
        try:
            with open(p, "rb") as f: f.seek(max(0, os.path.getsize(p) - 300000)); b = f.read()
            if not DRY: c.put_object(Bucket=B, Key=f"s2work/orch/logs/{RUN}/{os.path.basename(p)}", Body=b)
        except OSError: pass
    sys.exit()
now = time.time(); lanes = {}
for name, (p, mx) in LANES.items():
    age = (now - os.path.getmtime(p)) / 60 if os.path.exists(p) else None
    lanes[name] = {"age_min": None if age is None else round(age, 1), "max_min": mx, "ok": age is not None and age <= mx, "error_in_last_line": False}
body = {"t": now, "when": time.strftime("%d %b %H:%M UTC"), "run": RUN, "dry": DRY, "lane_pid_alive": True, "lanes": lanes}
if not DRY: s3().put_object(Bucket=B, Key="s2work/ai_lane/health/github.json", Body=json.dumps(body).encode(), ContentType="application/json")
print(time.strftime("%H:%M"), "beat", sum(1 for v in lanes.values() if v["ok"]), "/", len(lanes), "ok")
