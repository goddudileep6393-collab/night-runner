# health.py (6 Dec 2026, owner: "check every 20 minutes that all lanes are working") - runs in the PUBLIC night-runner repo
# (health.yml, cron */20, 0 private minutes). Reads R2 only (laptop heartbeat, night lock/state/plan, Meta worker heartbeats),
# starts the night manager when NOBODY is in charge, and writes the full report to the PRIVATE brain repo
# (status/LANES_STATUS.md) for the owner's phone Claude. The public log prints only one line of counts.
import os, re, sys, json, time, base64, urllib.request, boto3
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
# 6 Dec 11:00: cloud Claude sessions (phone, hourly guardian) push to THEIR OWN branch (ccr-...), not main -> read control files on every branch
def branches():
    try: return [b["name"] for b in gh("GET", f"/repos/{BRAIN}/branches?per_page=100", os.environ["BRAIN_TOKEN"])]
    except Exception: return ["main"]
if sys.argv[1:] == ["wanted"]:   # 6 Dec: phone asks "status now" by pushing control/refresh.txt -> fresh check within ~1 min (0 private minutes)
    sig = []
    for b in branches():
        try: sig.append(b + ":" + gh("GET", f"/repos/{BRAIN}/contents/control/refresh.txt?ref={b}", os.environ["BRAIN_TOKEN"])["sha"])
        except Exception: pass
    if not sig: sys.exit(1)
    sha = "|".join(sorted(sig))
    f = "/tmp/refresh_sha"; old = open(f).read() if os.path.exists(f) else None; open(f, "w").write(sha)
    sys.exit(0 if old is not None and old != sha else 1)
now = time.time(); out = []; problems = []
# phone requests (owner 6 Dec "let it control"): brain repo control/requests.json = [{"do": "restart", "lane": "app POLISH"}, {"do": "start_night"}]
REQ = f"/repos/{BRAIN}/contents/control/requests.json"; reqs, req_sha, did = [], None, []
REQ_AT = []   # (branch, sha) of every non-empty requests.json -> cleared after handling
BRS = branches() if os.environ.get("BRAIN_TOKEN") else []
for b_ in BRS:
    try:
        f = gh("GET", f"{REQ}?ref={b_}", os.environ["BRAIN_TOKEN"])
        r_ = json.loads(base64.b64decode(f["content"]).decode("utf-8") or "[]")
        if r_: reqs += r_ if isinstance(r_, list) else [r_]; REQ_AT.append((b_, f["sha"]))
    except Exception: pass
restarts = [r for r in reqs if isinstance(r, dict) and r.get("do") == "restart" and r.get("lane")]
if restarts:
    cur = getj(P + "health/requests.json") or []
    S3.put_object(Bucket=B, Key=P + "health/requests.json", Body=json.dumps(cur + restarts).encode(), ContentType="application/json")
    did += [f"restart {r['lane']} -> sent to the laptop (it acts within 5 min if the laptop is on)" for r in restarts]
want_night = any(isinstance(r, dict) and r.get("do") == "start_night" for r in reqs)
# hourly guardian / phone "note": {"do": "note", "text": "..."} -> appended (newest first) to main status/GUARDIAN.md for the owner
notes = [str(r.get("text", ""))[:3000] for r in reqs if isinstance(r, dict) and r.get("do") == "note" and r.get("text")]
if notes and os.environ.get("BRAIN_TOKEN"):
    try:
        gp = f"/repos/{BRAIN}/contents/status/GUARDIAN.md"
        try: g = gh("GET", gp, os.environ["BRAIN_TOKEN"]); old, gsha = base64.b64decode(g["content"]).decode("utf-8"), g["sha"]
        except Exception: old, gsha = "# Guardian reports (newest first)\n", None
        head_, body_ = (old.split("\n", 1) + [""])[:2]
        new = head_ + "\n\n" + "".join(f"## {ist(now)} IST\n{n.strip()}\n\n" for n in notes) + body_.strip()[:60000] + "\n"
        b = {"message": "guardian report", "content": base64.b64encode(new.encode("utf-8")).decode(), "committer": {"name": "health-bot", "email": "health-bot@users.noreply.github.com"}}
        if gsha: b["sha"] = gsha
        gh("PUT", gp, os.environ["BRAIN_TOKEN"], b); did.append(f"note -> saved to status/GUARDIAN.md ({len(notes)})")
    except Exception as e: did.append("note save failed " + type(e).__name__)
# phone "apply_code" (owner 6 Dec: phone Claude should work like the laptop one): files the phone put under brain repo
# code_updates/E/mb_builds/... -> checked -> R2 s2work/orch/code/ (the GitHub boss applies within 5 min, lane at round end)
if any(isinstance(r, dict) and r.get("do") == "apply_code" for r in reqs) and os.environ.get("BRAIN_TOKEN"):
    import io, tarfile, ast
    try:
        files = []   # (branch, path) on every branch
        for b_ in BRS:
            try: tree = gh("GET", f"/repos/{BRAIN}/git/trees/{b_}?recursive=1", os.environ["BRAIN_TOKEN"])["tree"]
            except Exception: continue
            files += [(b_, x["path"]) for x in tree if x["type"] == "blob" and x["path"].startswith("code_updates/")]
        okf, bad = [], []
        for br, pth in files[:30]:
            rel = pth[len("code_updates/"):]
            if ".." in rel or not (rel.startswith("E/mb_builds/") or rel.startswith("E/knowledge_bank/")): bad.append(rel + " (folder not allowed)"); continue
            f = gh("GET", f"/repos/{BRAIN}/contents/{pth}?ref={br}", os.environ["BRAIN_TOKEN"]); data = base64.b64decode(f["content"])
            if rel.endswith(".py"):
                try: ast.parse(data.decode("utf-8"))
                except Exception as e: bad.append(rel + f" (does not parse: {type(e).__name__})"); continue
            okf.append((rel, data, pth, f["sha"], br))
        if okf:
            v = time.strftime("%Y%m%d_%H%M%S", time.gmtime(now + 5.5 * 3600)); buf = io.BytesIO()
            with tarfile.open(fileobj=buf, mode="w:gz") as tf:
                for rel, data, *_ in okf:
                    ti = tarfile.TarInfo(rel); ti.size = len(data); ti.mtime = now; tf.addfile(ti, io.BytesIO(data))
            key = f"s2work/orch/code/{v}.tar.gz"
            S3.put_object(Bucket=B, Key=key, Body=buf.getvalue())
            S3.put_object(Bucket=B, Key="s2work/orch/code/latest.json", Body=json.dumps({"v": v, "key": key, "files": [r for r, *_ in okf], "from": "phone"}).encode())
            for rel, _, pth, sha, br in okf:   # applied -> remove from code_updates/ (on its branch) so it is never applied twice
                try: gh("DELETE", f"/repos/{BRAIN}/contents/{pth}", os.environ["BRAIN_TOKEN"], {"message": "applied " + rel, "sha": sha, "branch": br,
                        "committer": {"name": "health-bot", "email": "health-bot@users.noreply.github.com"}})
                except Exception: pass
        did.append(f"apply_code -> sent {len(okf)} file(s) to the GitHub boss (live within 5 min): {', '.join(r.split('/')[-1] for r, *_ in okf) or 'none'}"
                   + (f" | REFUSED: {'; '.join(bad)}" if bad else ""))
    except Exception as e: did.append("apply_code failed: " + type(e).__name__)

# 0. who is the orchestrator? (6 Dec: s2work/orch/primary.json = {"primary": "github"} after the switch-over; default laptop)
PRIM = (getj("s2work/orch/primary.json") or {}).get("primary", "laptop")
orch_kicked = ""
if PRIM == "github":
    gb = getj(P + "health/github.json"); olock = getj("s2work/orch/lock.json")
    oage = (now - olock.get("t", 0)) / 60 if olock else None
    orch_runs = [r for s in ("in_progress", "queued") for r in
                 gh("GET", f"/repos/{os.environ['GITHUB_REPOSITORY']}/actions/workflows/orch.yml/runs?status={s}&per_page=10", os.environ["GITHUB_TOKEN"])["workflow_runs"]
                 if "trial" not in (r.get("display_title") or "")]
    def _exists(k):
        try: S3.head_object(Bucket=B, Key=k); return True
        except Exception: return False
    # phone "restart_boss": graceful stop (run saves + exits), then restart here once it is gone
    if any(isinstance(r, dict) and r.get("do") == "restart_boss" for r in reqs):
        S3.put_object(Bucket=B, Key="s2work/orch/STOP", Body=b"phone: restart the boss")
        S3.put_object(Bucket=B, Key="s2work/orch/restart_pending", Body=b"1")
        did.append("restart_boss -> the GitHub boss is saving and stopping now; it is started fresh at the next check after it has stopped")
    stop_on = _exists("s2work/orch/STOP"); pending = _exists("s2work/orch/restart_pending")
    if pending and stop_on and olock is None and not orch_runs:   # it has stopped -> clear the stop and start fresh
        S3.delete_object(Bucket=B, Key="s2work/orch/STOP"); S3.delete_object(Bucket=B, Key="s2work/orch/restart_pending"); stop_on = False
    if stop_on:
        out.append("- GitHub boss: STOP asked (" + ("restart pending" if pending else "laptop taking over / owner stop") + ") - not restarting it")
    elif (olock is None or oage > 12) and not orch_runs:
        gh("POST", f"/repos/{os.environ['GITHUB_REPOSITORY']}/actions/workflows/orch.yml/dispatches", os.environ["GITHUB_TOKEN"], {"ref": "main", "inputs": {"dry": "0"}})
        orch_kicked = "RESTARTED the GitHub orchestrator (its lock was " + ("missing" if olock is None else f"{oage:.0f} min old") + ")"
        problems.append("GitHub orchestrator was down -> restarted")
    gage = (now - gb["t"]) / 60 if gb else None
    out.append(f"## GitHub orchestrator (the boss): {'RUNNING' if gb and gage < 15 else 'NO HEARTBEAT'}" + (f" (heartbeat {gage:.0f} min ago, run {gb.get('run')})" if gb else "")
               + (f" | {orch_kicked}" if orch_kicked else ""))
    if gb and gage < 15:
        out.append("| lane | last activity | status |"); out.append("|---|---|---|")
        for name, v in gb["lanes"].items():
            st_ = "OK" if v["ok"] else "STOPPED"
            if not v["ok"]: problems.append("GitHub " + name + " STOPPED")
            out.append(f"| {name} | {'-' if v['age_min'] is None else str(round(v['age_min'])) + ' min ago'} | {st_} |")
    elif not orch_kicked: problems.append("GitHub orchestrator: no heartbeat")
    out.append("")
# 1. laptop lanes
lap = getj(P + "health/laptop.json")
lap_age = (now - lap["t"]) / 60 if lap else None
if PRIM == "github" and (not lap or lap_age > 15):
    out.append("## Laptop: off (fine - GitHub is the boss)")
elif PRIM == "github":
    out.append(f"## Laptop: ON, follower only (heartbeat {lap_age:.0f} min ago) - its lanes are meant to be stopped")
elif not lap or lap_age > 15:
    out.append(f"## Laptop: OFF or asleep (last heartbeat {'never' if not lap else ist(lap['t']) + f' IST, {lap_age:.0f} min ago'})")
    problems.append("laptop off")
else:
    out.append(f"## Laptop: ON (heartbeat {lap_age:.0f} min ago, E: free {lap.get('e_free_gb')} GB, lane process {'alive' if lap.get('lane_pid_alive') else 'NOT RUNNING'})")
    if not lap.get("lane_pid_alive"): problems.append("lane process not running")
    if lap.get("stop_now_file"): out.append("- note: STOP_NOW file present (lane restarting)")
    out.append("| lane | last activity | status |"); out.append("|---|---|---|")
    for name, v in lap["lanes"].items():
        st = "OK" if v["ok"] else ("HUNG (window open, no activity - needs the laptop session)" if v.get("hung") else "STOPPED")
        if v.get("error_in_last_line"): st += " (error in last line)"
        if not v["ok"] or v.get("error_in_last_line"): problems.append(name + " " + st)
        out.append(f"| {name} | {'-' if v['age_min'] is None else str(round(v['age_min'])) + ' min ago'} | {st} |")
    if lap.get("actions"): out.append("\nLaptop auto-actions (latest):"); out += ["- " + x for x in lap["actions"]]

# 2. who is in charge + kick
lock = getj(N + "lock.json"); lage = (now - lock.get("t", 0)) / 60 if lock else None
alive = lock is not None and lage < 10
night_runs = [r for s in ("in_progress", "queued") for r in
              gh("GET", f"/repos/{os.environ['GITHUB_REPOSITORY']}/actions/workflows/night.yml/runs?status={s}&per_page=5", os.environ["GITHUB_TOKEN"])["workflow_runs"]]
kicked = ""
if night_runs and want_night: did.append("start_night asked - a night-runner run is already running")
if PRIM != "github" and (not alive or want_night) and not night_runs:   # GitHub primary: the orchestrator itself is restarted above, never the night manager
    gh("POST", f"/repos/{os.environ['GITHUB_REPOSITORY']}/actions/workflows/night.yml/dispatches", os.environ["GITHUB_TOKEN"], {"ref": "main"})
    kicked = "STARTED the night manager now (" + ("asked from phone" if alive else "nobody was in charge") + ")"
    if not alive: problems.append("nobody was in charge -> night manager started")
    if want_night: did.append("start_night -> night manager started" + (" (laptop is in charge, so it will hand straight back)" if alive else ""))
out.append("")
out.append(f"## In charge (night lock): {('the lane on GitHub' if PRIM == 'github' and lock and lock.get('holder') == 'laptop' else lock['holder']) if alive else 'NOBODY'}" + (f" (lock {lage:.0f} min old)" if lock else "") +
           (f" | night-runner run {night_runs[0]['status']}" if night_runs else "") + (f" | {kicked}" if kicked else ""))
st = getj(N + "state.json")
if st:
    d = st.get("dispatched", {}); seen = sum(1 for x in d.values() if x.get("seen"))
    out.append(f"- night manager: sent {len(d)}, answered {seen}, blocked {sorted(st.get('blocked', {})) or 'none'}")

# 3. Meta workers (every account in the plan)
plan = getj(N + "plan.json") or {}; accs = plan.get("acc", {})
alive_w, dead, stopped, block, detail = [], [], [], [], []
for a, acc in sorted(accs.items(), key=lambda x: int(x[0])):
    if acc.get("stopped"): stopped.append(a); continue
    best = None
    for o in S3.list_objects_v2(Bucket=B, Prefix=f"{P}workers/w{a}/hb_").get("Contents", []):
        if now - o["LastModified"].timestamp() > 600: continue
        hb = getj(o["Key"]) or {}
        if not hb.get("exited") and now - hb.get("t", 0) <= 600 and (best is None or hb["t"] > best["t"]): best = hb
    detail.append(f"| Meta {a} | " + ("BLOCKED" if best and STOPPAT.search(best.get("account_stop") or "") else "alive" if best else "no worker")
                  + (f" | {round((now - best['t']) / 60)} min ago | {best.get('minutes', 0):.0f} min | {best.get('sent', 0)} / {best.get('done', 0)} / {best.get('failed', 0)} | {best.get('open', 0)} |" if best else " | - | - | - | - |"))
    if best and STOPPAT.search(best.get("account_stop") or ""): block.append(a)
    elif best: alive_w.append(a)
    else: dead.append(a)
try: gh_busy = sum(gh("GET", f"/repos/{META_REPO}/actions/runs?status={s}&per_page=1", os.environ["META_GH_TOKEN"])["total_count"] for s in ("in_progress", "queued"))
except Exception: gh_busy = "?"
out.append("")
out.append(f"## Meta workers: {len(alive_w)}/{len(accs) - len(stopped)} alive | GitHub worker runs running/queued: {gh_busy}")
if dead: out.append(f"- no live worker (starting or down): Meta {', '.join(dead)}")
if block: out.append(f"- STOP PAGE / RULES BLOCK: Meta {', '.join(block)}"); problems.append("Meta blocked: " + ", ".join(block))
else: out.append("- blocked Meta accounts (stop page / rules): none")
if stopped: out.append(f"- stopped by the lane (blocked/rested): Meta {', '.join(stopped)}")
if len(dead) > 5: problems.append(f"{len(dead)} Meta accounts without a live worker")
out.append(""); out.append("| account | worker | last sign of life | running for | sent / answered / failed | open tabs |"); out.append("|---|---|---|---|---|---|")
out += detail

# 3b. 6 Dec 14:40 owner: "## Answers made" - exact answers COLLECTED by the lane, per account. Source: lane.py writes
# health/answers_<IST date>.json = {"Meta 7": {"13": 112, ...}, "_min": {"Meta 7": {"2026-12-06 14:02": 3}}} (IST).
# today = sum of the hour buckets of today's file; last hour = exact last 60 minutes from the minute stamps (yesterday's file too
# just after midnight). Keys starting with "_" are not accounts.
def answers_section(today, yday, now_t, accs):
    g = lambda t: time.strftime("%Y-%m-%d %H:%M", time.gmtime(t + 19800))
    lo, hi = g(now_t - 3600), g(now_t)
    names = {f"Meta {a}" for a in accs} | {k for k in today if not k.startswith("_")}
    last, tod = {}, {}
    for d in (today, yday):
        for k, v in (d.get("_min") or {}).items():
            last[k] = last.get(k, 0) + sum(n for mm, n in v.items() if lo < mm <= hi); names.add(k)
    for k, v in today.items():
        if not k.startswith("_"): tod[k] = sum(v.values())
    rows = ["## Answers made (collected by the lane; last hour = last 60 min, today = IST day)", "| account | last hour | today |", "|---|---|---|"]
    for k in sorted(names, key=lambda x: int(re.sub(r"\D", "", x) or 0)):
        rows.append(f"| {k} | {last.get(k, 0)} | {tod.get(k, 0)} |")
    rows.append(f"| **TOTAL** | **{sum(last.values())}** | **{sum(tod.values())}** |")
    return rows
try:
    _d = lambda t: time.strftime("%Y-%m-%d", time.gmtime(t + 19800))
    out.append(""); out += answers_section(getj(f"{P}health/answers_{_d(now)}.json") or {}, getj(f"{P}health/answers_{_d(now - 3600)}.json") or {} if _d(now - 3600) != _d(now) else {}, now, accs)
except Exception as e: out.append(f"## Answers made: could not read ({type(e).__name__})")

# 4. GitHub accounts (list kept privately in R2; public check of each login, no tokens needed)
ga = getj(P + "health/gh_accounts.json") or []
if ga:
    rows, bad = [], 0
    for login, role in ga:
        try: gh("GET", f"/users/{login}", os.environ["GITHUB_TOKEN"]); st_ = "working"
        except Exception as e: st_ = "SUSPENDED or gone" if "404" in str(e) else "check failed"; bad += st_ != "working"
        rows.append(f"| {login} | {role} | {st_} |")
    out.append(""); out.append(f"## GitHub accounts: {len(ga) - bad}/{len(ga)} working"); out.append("| account | job | status |"); out.append("|---|---|---|"); out += rows


if reqs:
    out.append(""); out.append("## Phone requests handled this check"); out += ["- " + x for x in did] or ["- (requests not understood: " + json.dumps(reqs)[:200] + ")"]
    for b_, sha_ in REQ_AT:   # clear on the branch it came from
        try: gh("PUT", REQ, os.environ["BRAIN_TOKEN"], {"message": "requests handled", "content": base64.b64encode(b"[]").decode(), "sha": sha_, "branch": b_,
                                                       "committer": {"name": "health-bot", "email": "health-bot@users.noreply.github.com"}})
        except Exception: pass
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
