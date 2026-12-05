# Night manager (owner 5 Dec 18:00: goddudileep6393 PUBLIC repo, code only). Runs as a GitHub job.
# It takes over ONLY when the laptop lane is gone (its R2 lock is older than 10 min) and gives control back the moment
# the laptop lane asks (night/stop). It never collects answers: they stay in R2 and the laptop lane collects them as usual.
# What it does every minute: keep one Meta worker per account alive (GitHub, dileep123 repo) and feed its inbox from
# night/plan.json (prompts in night/prompts/). Safety: one manager only (R2 conditional lock), an account with a Meta
# stop page or a 24h rules block is rested for the night, logs print counts only (details go to R2 night/log.txt).
import os, re, sys, json, time, urllib.request, boto3
from botocore.config import Config
P = "s2work/ai_lane/"; N = P + "night/"; B = os.environ["R2_BUCKET"]
S3 = boto3.client("s3", endpoint_url=os.environ["CF_R2_ENDPOINT"], aws_access_key_id=os.environ["CF_R2_ACCESS_KEY_ID"],
                  aws_secret_access_key=os.environ["CF_R2_SECRET_ACCESS_KEY"], region_name="auto", config=Config(signature_version="s3v4"))
META_REPO = "dileep123-droid/shorts-render"; WF_W = "meta_worker.yml"
T0 = time.time(); RUN_MAX = float(os.environ.get("RUN_MAX_MIN", "330")) * 60; DRY = os.environ.get("DRY") == "1"
LAPTOP_STALE = 10 * 60; GH_STALE = 10 * 60; FEED_MAX = 40
BLOCK = re.compile(r"against the rules|try again in \d+ hours", re.I)
STOPPAT = re.compile(r"LOGGED OUT|CHECKPOINT|NO PROMPT BOX|limit/login", re.I)
DETAIL = []
def note(*a):
    DETAIL.append(time.strftime("%d %b %H:%M:%S ") + " ".join(str(x) for x in a))
def get(k):
    try: return S3.get_object(Bucket=B, Key=k)["Body"].read()
    except Exception: return None
def getj(k, d=None):
    b = get(k)
    try: return json.loads(b) if b else d
    except Exception: return d
def put(k, o, **kw): return S3.put_object(Bucket=B, Key=k, Body=json.dumps(o, ensure_ascii=False).encode("utf-8"), ContentType="application/json", **kw)
def gh(m, path, body=None, token=None):
    r = urllib.request.Request("https://api.github.com" + path, method=m, data=json.dumps(body).encode() if body is not None else None,
                               headers={"Authorization": "Bearer " + token, "Accept": "application/vnd.github+json"})
    with urllib.request.urlopen(r, timeout=60) as x:
        t = x.read(); return json.loads(t) if t else {}

# ---------- one manager only ----------
ETAG = [None]
def lock_take():
    try: o = S3.get_object(Bucket=B, Key=N + "lock.json"); cur = json.loads(o["Body"].read()); et = o["ETag"]
    except S3.exceptions.NoSuchKey: cur, et = None, None
    me = {"holder": "github", "run": os.environ.get("GITHUB_RUN_ID", "local"), "t": time.time()}
    if cur is None:
        try: ETAG[0] = put(N + "lock.json", me, IfNoneMatch="*")["ETag"]; return True
        except Exception: return False
    age = time.time() - cur.get("t", 0)
    if cur.get("holder") == "laptop" and age < LAPTOP_STALE: return False
    if cur.get("holder") == "github" and cur.get("run") != me["run"] and age < GH_STALE: return False
    try: ETAG[0] = put(N + "lock.json", me, IfMatch=et)["ETag"]; return True
    except Exception: return False
def lock_refresh():
    me = {"holder": "github", "run": os.environ.get("GITHUB_RUN_ID", "local"), "t": time.time()}
    try: ETAG[0] = put(N + "lock.json", me, IfMatch=ETAG[0])["ETag"]; return True
    except Exception: return False   # someone else holds it now -> stop at once
def lock_release():
    try:
        o = S3.head_object(Bucket=B, Key=N + "lock.json")
        if o["ETag"] == ETAG[0]: S3.delete_object(Bucket=B, Key=N + "lock.json")
    except Exception: pass

# ---------- workers ----------
def wdir(a): return f"{P}workers/w{a}/"
def gh_running():
    """names of Meta worker runs GitHub still has queued / in progress (a busy worker can go minutes without a heartbeat)."""
    names = set()
    for s in ("in_progress", "queued"):
        try:
            for r in gh("GET", f"/repos/{META_REPO}/actions/workflows/{WF_W}/runs?status={s}&per_page=100", token=os.environ["META_GH_TOKEN"])["workflow_runs"]:
                m = re.search(r"workers/(w\d+_\d+)\.json", r.get("display_title", "")); names.add(m.group(1)) if m else None
        except Exception: names.add("?")   # cannot see GitHub -> treat every account as busy (never risk a double login)
    return names
def live_worker(a, now):
    """a recent heartbeat (10 min) of ANY worker of this account (never log one Meta account in twice)."""
    best = None
    for o in S3.list_objects_v2(Bucket=B, Prefix=wdir(a) + "hb_").get("Contents", []):
        if now - o["LastModified"].timestamp() > 600: continue
        hb = getj(o["Key"], {})
        if hb.get("exited") or now - hb.get("t", 0) > 600: continue
        hb["_name"] = o["Key"].rsplit("hb_", 1)[1][:-5]
        if best is None or hb["t"] > best["t"]: best = hb
    return best
def start_worker(a, acc, st):
    ua = ((getj("s2work/meta_tunnel/" + acc["ua_file"], {}) or {}).get("ua") or "").replace("HeadlessChrome", "Chrome")
    name = f"w{a}_{time.strftime('%d%H%M%S')}"; key = f"{P}workers/{name}.json"
    cfg = {"name": name, "session": "s2work/meta_tunnel/" + acc["session"], "ua": ua, "tabs": acc["tabs"], "dir": wdir(a),
           "max_min": 285, "hard_min": 305, "idle_min": 45, "race": True}
    if DRY: note("DRY would start", name); return
    try: S3.delete_object(Bucket=B, Key=wdir(a) + "STOP_ALL")
    except Exception: pass
    put(key, cfg)
    gh("POST", f"/repos/{META_REPO}/actions/workflows/{WF_W}/dispatches", {"ref": st["branch"], "inputs": {"job": key}}, os.environ["META_GH_TOKEN"])
    st["workers"][str(a)] = {"name": name, "started": time.time()}; note("start", name)

def main():
    plan = getj(N + "plan.json")
    if not plan: print("no plan in R2 - nothing to do"); return
    if not lock_take(): print("laptop lane (or another night run) is in charge - exiting"); return
    print("night manager in charge; plan jobs", len(plan["jobs"]), "accounts", len(plan["acc"]))
    st = getj(N + "state.json") or {"dispatched": {}, "workers": {}, "rest": {}, "blocked": {}, "seen": {}}
    st["branch"] = plan.get("branch", "main")
    prompts_ok = set()
    try:
        while True:
            now = time.time()
            if get(N + "stop"): print("laptop lane is back - handing over"); break
            if now - T0 > RUN_MAX: print("6-hour GitHub limit near - next run takes over"); break
            if not lock_refresh(): print("lock lost - stopping"); break
            have = set(); inbox = set()
            for pg in S3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=P):
                for o in pg.get("Contents", []):
                    k = o["Key"]
                    if k.endswith("/result.json"): have.add(k[len(P):-len("/result.json")])
                    elif "/inbox/" in k: inbox.add(k.rsplit("/", 1)[1][:-5])
            # safety: read every NEW night result that is not DONE - a Meta rules block or stop page rests the account
            for nm, d in st["dispatched"].items():
                if d["key"] in have and not d.get("seen"):
                    d["seen"] = True; r = getj(P + d["key"] + "/result.json", {}); s = r.get("state", "")
                    if s.startswith("DONE"): continue
                    pg = (get(P + d["key"] + "/page_full.txt") or b"").decode("utf-8", "ignore")[-3000:]
                    a = str(d["acct"])
                    if BLOCK.search(pg):
                        st["blocked"][a] = time.strftime("%F %T"); note("RULES BLOCK account", a)
                        if not DRY: S3.put_object(Bucket=B, Key=wdir(a) + "STOP_ALL", Body=b"stop")
                    elif STOPPAT.search(s) and not s.startswith("SHORT/NO ANSWER"):
                        st["rest"][a] = now + 30 * 60; note("stop page, rest 30 min, account", a, s[:60])
            dispatched_keys = {d["key"] for d in st["dispatched"].values()}
            fed = 0; ghr = gh_running()
            for a, acc in plan["acc"].items():
                if acc.get("stopped") or a in st["blocked"] or st["rest"].get(a, 0) > now: continue
                hb = live_worker(a, now)
                if hb and STOPPAT.search(hb.get("account_stop") or ""):
                    st["rest"][a] = now + 30 * 60; note("worker stop page, rest 30 min, account", a); continue
                w = st["workers"].get(a) or {}
                if hb: st["workers"][a] = {"name": hb["_name"], "started": w.get("started", now)} if w.get("name") != hb["_name"] else w
                elif "?" in ghr or any(x.startswith(f"w{a}_") for x in ghr): continue   # GitHub still runs / queues a worker of this account
                elif now - w.get("started", 0) > 6 * 60:
                    if int(a) > plan.get("github_slots", 20): continue   # GitHub runs 20 at once; the rest only on their own Kaggle worker
                    start_worker(a, acc, st); continue
                else: continue   # starting
                if hb.get("claiming") is False: continue
                lap = acc.get("laptop_inflight", []) if now - plan.get("t", 0) < 60 * 60 else []   # laptop jobs it may have collected since
                mine = [k for k in lap +[d["key"] for d in st["dispatched"].values() if str(d["acct"]) == a] if k not in have]
                room = min(acc["cap"] - len(mine), FEED_MAX)
                if room <= 0: continue
                n = 0
                for j in plan["jobs"]:
                    if n >= room: break
                    if j["n"] in st["dispatched"] or j["k"] in have or j["k"] in inbox or j["k"] in dispatched_keys: continue
                    if int(a) in j.get("avoid", []): continue
                    pr = get(N + "prompts/" + j["n"] + ".txt")
                    if pr is None: continue
                    it = {"name": j["k"], "prompt": pr.decode("utf-8"), "out": P + j["k"] + "/", "max_min": j.get("mx", 12), "stable_s": 60, "method": j.get("method", "paste")}
                    if j.get("mode"): it["mode"] = j["mode"]
                    if j.get("attach"): it["attach"] = j["attach"]
                    if not DRY:
                        S3.put_object(Bucket=B, Key=wdir(a) + "inbox/" + j["k"] + ".json", Body=json.dumps(it, ensure_ascii=False).encode("utf-8"), ContentType="application/json")
                    st["dispatched"][j["n"]] = {"key": j["k"], "acct": int(a), "at": now}; dispatched_keys.add(j["k"]); n += 1
                fed += n
            done = sum(1 for d in st["dispatched"].values() if d["key"] in have)
            print(time.strftime("%H:%M"), "fed", fed, "| night total sent", len(st["dispatched"]), "answered", done,
                  "| accounts resting", sum(1 for v in st["rest"].values() if v > now), "blocked", len(st["blocked"]), flush=True)
            if not DRY: put(N + "state.json", st)
            else: print("DRY: would send", len(st["dispatched"]), "jobs to", len({d["acct"] for d in st["dispatched"].values()}), "accounts; details:", DETAIL[:8])
            if DETAIL and not DRY:
                old = (get(N + "log.txt") or b"").decode("utf-8", "ignore")
                S3.put_object(Bucket=B, Key=N + "log.txt", Body=(old + "\n".join(DETAIL) + "\n")[-200000:].encode("utf-8")); DETAIL.clear()
            if DRY: break
            time.sleep(60)
    finally:
        if not DRY: put(N + "state.json", st)
        if get(N + "stop") or DRY: lock_release()
        elif time.time() - T0 > RUN_MAX and not DRY:
            try: gh("POST", f"/repos/{os.environ['GITHUB_REPOSITORY']}/actions/workflows/night.yml/dispatches", {"ref": "main"}, os.environ["GITHUB_TOKEN"]); print("next run requested")
            except Exception as e: print("could not request next run", type(e).__name__)
if __name__ == "__main__":
    main()
