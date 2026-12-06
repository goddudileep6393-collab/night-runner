# health.py (6 Dec 2026, owner: "check every 20 minutes that all lanes are working") - runs in the PUBLIC night-runner repo
# (health.yml, cron */20, 0 private minutes). Reads R2 only (laptop heartbeat, night lock/state/plan, Meta worker heartbeats),
# starts the night manager when NOBODY is in charge, and writes the full report to the PRIVATE brain repo
# (status/LANES_STATUS.md) for the owner's phone Claude. The public log prints only one line of counts.
import os, re, json, time, base64, urllib.request, boto3
from botocore.config import Config
P = "s2work/ai_lane/"; N = P + "night/"; B = os.environ["R2_BUCKET"]
S3 = boto3.client("s3", endpoint_url=os.environ["CF_R2_ENDPOINT"], aws_access_key_id=os.environ["CF_R2_ACCESS_KEY_ID"],
                  aws_secret_access_key=os.environ["CF_R2_SECRET_ACCESS_KEY"], region_name="auto", config=Config(signature_version="s3v4"))
BRAIN = "goddudileep6393-collab/dileep-explains-brain"; META_REPO = "dileep123-droid/shorts-render"
STOPPAT = re.compile(r"LOGGED OUT|CHECKPOINT|NO PROMPT BOX|limit/login|against the rules", re.I)
def getj(k):
    try: return json.loads(S3.get_object(Bucket=B, Key=k)["Body"].read())
    except Exception: return None
def gh(m, url, token, body=None):
    r = urllib.request.Request("https://api.github.com" + url, method=m, data=json.dumps(body).encode() if body is not None else None,
                               headers={"Authorization": "Bearer " + token, "Accept": "application/vnd.github+json"})
    with urllib.request.urlopen(r, timeout=60) as x:
        t = x.read(); return json.loads(t) if t else {}
def ist(ts): return time.strftime("%d %b %H:%M", time.gmtime(ts + 5.5 * 3600))
now = time.time(); out = []; problems = []

# 1. laptop lanes
lap = getj(P + "health/laptop.json")
lap_age = (now - lap["t"]) / 60 if lap else None
if not lap or lap_age > 15:
    out.append(f"## Laptop: OFF or asleep (last heartbeat {'never' if not lap else ist(lap['t']) + f' IST, {lap_age:.0f} min ago'})")
    problems.append("laptop off")
else:
    out.append(f"## Laptop: ON (heartbeat {lap_age:.0f} min ago, E: free {lap.get('e_free_gb')} GB, lane process {'alive' if lap.get('lane_pid_alive') else 'NOT RUNNING'})")
    if not lap.get("lane_pid_alive"): problems.append("lane process not running")
    if lap.get("stop_now_file"): out.append("- note: STOP_NOW file present (lane restarting)")
    out.append("| lane | last activity | status |"); out.append("|---|---|---|")
    for name, v in lap["lanes"].items():
        st = "OK" if v["ok"] else "STOPPED"
        if v.get("error_in_last_line"): st += " (error in last line)"
        if not v["ok"] or v.get("error_in_last_line"): problems.append(name + " " + st)
        out.append(f"| {name} | {'-' if v['age_min'] is None else str(round(v['age_min'])) + ' min ago'} | {st} |")

# 2. who is in charge + kick
lock = getj(N + "lock.json"); lage = (now - lock.get("t", 0)) / 60 if lock else None
alive = lock is not None and lage < 10
night_runs = [r for s in ("in_progress", "queued") for r in
              gh("GET", f"/repos/{os.environ['GITHUB_REPOSITORY']}/actions/workflows/night.yml/runs?status={s}&per_page=5", os.environ["GITHUB_TOKEN"])["workflow_runs"]]
kicked = ""
if not alive and not night_runs:
    gh("POST", f"/repos/{os.environ['GITHUB_REPOSITORY']}/actions/workflows/night.yml/dispatches", os.environ["GITHUB_TOKEN"], {"ref": "main"})
    kicked = "STARTED the night manager now (nobody was in charge)"; problems.append("nobody was in charge -> night manager started")
out.append("")
out.append(f"## In charge: {lock['holder'] if alive else 'NOBODY'}" + (f" (lock {lage:.0f} min old)" if lock else "") +
           (f" | night-runner run {night_runs[0]['status']}" if night_runs else "") + (f" | {kicked}" if kicked else ""))
st = getj(N + "state.json")
if st:
    d = st.get("dispatched", {}); seen = sum(1 for x in d.values() if x.get("seen"))
    out.append(f"- night manager: sent {len(d)}, answered {seen}, blocked {sorted(st.get('blocked', {})) or 'none'}")

# 3. Meta workers (every account in the plan)
plan = getj(N + "plan.json") or {}; accs = plan.get("acc", {})
alive_w, dead, stopped, block = [], [], [], []
for a, acc in sorted(accs.items(), key=lambda x: int(x[0])):
    if acc.get("stopped"): stopped.append(a); continue
    best = None
    for o in S3.list_objects_v2(Bucket=B, Prefix=f"{P}workers/w{a}/hb_").get("Contents", []):
        if now - o["LastModified"].timestamp() > 600: continue
        hb = getj(o["Key"]) or {}
        if not hb.get("exited") and now - hb.get("t", 0) <= 600 and (best is None or hb["t"] > best["t"]): best = hb
    if best and STOPPAT.search(best.get("account_stop") or ""): block.append(a)
    elif best: alive_w.append(a)
    else: dead.append(a)
try: gh_busy = sum(gh("GET", f"/repos/{META_REPO}/actions/runs?status={s}&per_page=1", os.environ["META_GH_TOKEN"])["total_count"] for s in ("in_progress", "queued"))
except Exception: gh_busy = "?"
out.append("")
out.append(f"## Meta workers: {len(alive_w)}/{len(accs) - len(stopped)} alive | GitHub worker runs running/queued: {gh_busy}")
if dead: out.append(f"- no live worker (starting or down): Meta {', '.join(dead)}")
if block: out.append(f"- STOP PAGE / RULES BLOCK: Meta {', '.join(block)}"); problems.append("Meta blocked: " + ", ".join(block))
if stopped: out.append(f"- stopped by the lane (blocked/rested): Meta {', '.join(stopped)}")
if len(dead) > 5: problems.append(f"{len(dead)} Meta accounts without a live worker")

head = f"# Lanes status - {ist(now)} IST\n\n**{'ALL OK' if not problems else 'PROBLEMS: ' + '; '.join(problems)}**\n\n"
report = head + "\n".join(out) + "\n"
S3.put_object(Bucket=B, Key=P + "health/status.md", Body=report.encode("utf-8"), ContentType="text/markdown")
tok = os.environ.get("BRAIN_TOKEN")
if tok:
    path = f"/repos/{BRAIN}/contents/status/LANES_STATUS.md"
    try: sha = gh("GET", path, tok).get("sha")
    except Exception: sha = None
    body = {"message": "lanes status", "content": base64.b64encode(report.encode("utf-8")).decode(), "committer": {"name": "health-bot", "email": "health-bot@users.noreply.github.com"}}
    if sha: body["sha"] = sha
    try: gh("PUT", path, tok, body); saved = "saved to brain repo"
    except Exception as e: saved = "brain repo save failed " + type(e).__name__
else: saved = "no BRAIN_TOKEN"
print(f"{'OK' if not problems else 'PROBLEMS ' + str(len(problems))} | in charge {lock['holder'] if alive else 'NOBODY'}{' | night manager started' if kicked else ''}"
      f" | workers {len(alive_w)}/{len(accs) - len(stopped)} | {saved}")
