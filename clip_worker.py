# Clip worker (built 6 Dec 2026, NOT yet run against Meta): ONE GitHub run = ONE Meta account making Meta AI video clips.
#   python clip_worker.py <account number>          (GitHub: clip_worker.yml; DRY=1 = local fake run, no Meta / R2 / GitHub)
# Reuses the proven flows:
#   - login     : meta_worker.py / meta_gh.py - Playwright Chromium with the account's saved storage state from private R2
#                 (s2work/meta_tunnel/session_<n>.json, Meta 3 = session.json) + its UA (ua_<n>.json, HeadlessChrome -> Chrome)
#   - sending   : meta_send.py / meta_gh.py "tab-closing method" - open meta.ai, (upload the reference picture via input[type=file],
#                 wait 6 + 6 s), insert the prompt, Enter, wait for the chat link, POST_WAIT 8 s (18 Nov fix), close the tab.
#                 Prompt = gen_shots.py rule: "Create a N-second video clip (duration: N seconds only)..." (N <= 10, built by clip_queue.py)
#   - collecting: meta_gh.py direct mode - reopen the chat, read the <video> link (video bytes are never loaded in the browser),
#                 download it straight from Meta's CDN (urllib, Mozilla UA; fallback: the browser's own request context) -> R2.
#   - stop words: meta_worker.py (log-in / checkpoint url, log-in button, limit words checked OUTSIDE our own prompt text).
# Jobs   : s2work/clips/jobs/<acct>/<id>.json  {id, reel, key, shot, sec, prompt, ref_image_r2_key|null}   (clip_queue.py writes them)
# Ledger : s2work/clips/sent/<acct>/<id>.json  {chat, t} written the moment a chat exists -> a job is NEVER sent twice (restart = collect only)
# Out    : s2work/clips/out/<reel>/<key>_<shot>.mp4 (passed checks) | s2work/clips/retake/<reel>/<key>_<shot>.mp4 (failed checks)
# Result : s2work/clips/results/<id>.json  state ok | retake | failed (+ reason) | sent (still rendering when the run ended)
# Account: s2work/clips/accounts/<acct>.json  heartbeat + state ok | NO_VIDEO | LOGGED_OUT (+ reason) -> clip_queue.py drops the account
# Stop   : R2 s2work/clips/STOP_ALL or s2work/clips/STOP_<acct> -> no new sends, finish collecting, exit.
# The public GitHub log prints only ids, states and counts - never prompts, chat links, video links or page text.
import json, os, re, sys, time, math, random, shutil, subprocess, urllib.request

B = "eduorbex-media"; BASE = "https://www.meta.ai"
P_JOBS, P_SENT, P_OUT, P_RETAKE = "s2work/clips/jobs/", "s2work/clips/sent/", "s2work/clips/out/", "s2work/clips/retake/"
P_RES, P_ACC, P_DBG, P_STOP = "s2work/clips/results/", "s2work/clips/accounts/", "s2work/clips/debug/", "s2work/clips/"
TEXT_HB = "s2work/ai_lane/workers/w{}/"   # lane.py text worker heartbeats (hb_<name>.json) - never log an account in twice
DRY = os.environ.get("DRY") == "1"
def env_f(k, d): return float(os.environ.get(k, d))
MAX_INFLIGHT = int(os.environ.get("MAX_INFLIGHT", "3"))     # clips sent and not yet collected (owner: 3 send tabs + 1 collector)
STAGGER_S   = env_f("STAGGER_S", 0 if DRY else 10)          # gen_shots.py: sends 10 s apart (tabs opened at the same instant abort)
FIRST_LOOK_S = env_f("FIRST_LOOK_S", 0 if DRY else 120)     # gen_shots.py: 2-min render wait before the first look
RELOOK_S    = env_f("RELOOK_S", 0 if DRY else 75)           # gen_shots.py: each chat at most every ~90 s
MAX_WAIT_MIN = env_f("MAX_WAIT_MIN", 0.05 if DRY else 25)   # no video after this -> failed "NOT READY in time" (ledger kept)
IMG_ONLY_MIN = env_f("IMG_ONLY_MIN", MAX_WAIT_MIN)         # picture but no video after this -> "image instead of video" (= at timeout: a render may show a preview picture)
NO_VIDEO_STRIKES = int(os.environ.get("NO_VIDEO_STRIKES", "2"))   # image-only answers in a row -> account cannot make video
POST_WAIT = env_f("POST_WAIT", 0 if DRY else 8)
FROZEN_DIFF = env_f("FROZEN_DIFF", 0.8)   # mean |pixel diff| (0-255, 64x114 grey) between sampled frames below this everywhere = frozen
BLACK_LUMA = env_f("BLACK_LUMA", 20)       # mean luma below this = black frame
def log(*a): print(time.strftime("%H:%M:%S"), *a, flush=True)
def session_keys(a):
    a = int(a)
    return ("s2work/meta_tunnel/session.json", "s2work/meta_tunnel/ua.json") if a == 3 else (f"s2work/meta_tunnel/session_{a}.json", f"s2work/meta_tunnel/ua_{a}.json")

# ---------------- storage: private R2, or a local folder in DRY mode ----------------
class R2Store:
    def __init__(self, client=None):
        if client is None:
            import boto3
            from botocore.config import Config
            client = boto3.client("s3", endpoint_url=os.environ["CF_R2_ENDPOINT"], aws_access_key_id=os.environ["CF_R2_ACCESS_KEY_ID"],
                                  aws_secret_access_key=os.environ["CF_R2_SECRET_ACCESS_KEY"], region_name="auto", config=Config(signature_version="s3v4"))
        self.c = client
    def get(self, k):
        try: return self.c.get_object(Bucket=B, Key=k)["Body"].read()
        except Exception: return None
    def put(self, k, body, ct="application/json"):
        self.c.put_object(Bucket=B, Key=k, Body=body if isinstance(body, bytes) else body.encode("utf-8"), ContentType=ct)
    def exists(self, k):
        try: self.c.head_object(Bucket=B, Key=k); return True
        except Exception: return False
    def list(self, prefix):   # [(key, last-modified epoch)]
        out = []
        for pg in self.c.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=prefix):
            out += [(o["Key"], o["LastModified"].timestamp()) for o in pg.get("Contents", [])]
        return out
    def delete(self, k):
        try: self.c.delete_object(Bucket=B, Key=k)
        except Exception: pass
class LocalStore:   # DRY: the "bucket" is a folder; keys are relative paths
    def __init__(self, root): self.root = os.path.abspath(root); os.makedirs(self.root, exist_ok=True)
    def _p(self, k): return os.path.join(self.root, *k.split("/"))
    def get(self, k):
        try: return open(self._p(k), "rb").read()
        except Exception: return None
    def put(self, k, body, ct=None):
        os.makedirs(os.path.dirname(self._p(k)), exist_ok=True)
        open(self._p(k), "wb").write(body if isinstance(body, bytes) else body.encode("utf-8"))
    def exists(self, k): return os.path.exists(self._p(k))
    def list(self, prefix):
        out = []
        for d, _, fs in os.walk(self.root):
            for f in fs:
                k = os.path.relpath(os.path.join(d, f), self.root).replace(os.sep, "/")
                if k.startswith(prefix): out.append((k, os.path.getmtime(os.path.join(d, f))))
        return sorted(out)
    def delete(self, k):
        try: os.remove(self._p(k))
        except Exception: pass
def make_store():
    return LocalStore(os.environ.get("DRY_ROOT", "dry_r2")) if DRY else R2Store()

# ---------------- what the chat page says (pure functions, unit-tested in DRY) ----------------
QUOTA = re.compile(r"reached (your|the) (daily |video |usage )?limit|limit (reached|for (today|videos?))|daily limit|usage limit|"
                   r"try again (tomorrow|later|in \d+ (hours?|minutes?))|come back tomorrow|too many (requests|videos|messages)|slow down|"
                   r"against the rules|temporarily (blocked|restricted)|out of (video )?(credits|generations)", re.I)
NO_VIDEO = re.compile(r"(can.?t|cannot|unable to|not able to|don.?t have the ability to) (create|make|generate|produce) (videos|video clips|animations)\b|"
                      r"video (generation|creation|feature)s? (is |are )?(not|n.?t) (available|supported|enabled)|"
                      r"(isn.?t|is not|not yet) available (in your (country|region)|for your account)|"
                      r"i can only (create|make|generate) (images|pictures|photos)", re.I)
REFUSED = re.compile(r"(can.?t|cannot|won.?t|unable to|not able to) (help with|create|make|generate) (that|this)|"
                     r"against (our|my|meta.?s) (policies|policy|guidelines)|violates?|not allowed to (create|generate)", re.I)
LOGIN = re.compile(r"login|checkpoint|two_step|recover", re.I)
def strip_prompt(page, prompt):
    """meta_worker.py 27 Nov lesson: our own prompt can contain 'limit' / 'log in' - remove it before looking for stop words."""
    p = page or ""
    for chunk in re.split(r"\n\s*\n|(?<=[.!?])\s+", prompt or ""):
        if len(chunk.strip()) > 25: p = p.replace(chunk.strip(), " ")
    return p
def classify(page, prompt):
    """-> (kind, snippet). kind: quota | no_video | refused | '' (nothing found). Looks only at the last 1500 characters
    of the page text after our prompt is removed."""
    t = strip_prompt(page, prompt)[-1500:]
    for kind, rx in (("quota", QUOTA), ("no_video", NO_VIDEO), ("refused", REFUSED)):
        m = rx.search(t)
        if m: return kind, t[max(0, m.start() - 80): m.end() + 80].replace("\n", " ").strip()
    return "", ""

# ---------------- automatic clip checks (ffprobe / ffmpeg) ----------------
def tool(name):
    e = os.environ.get(name.upper())
    if e: return e
    w = shutil.which(name)
    if w: return w
    lap = r"C:\ffmpeg-master-latest-win64-gpl-shared\bin\%s.exe" % name   # owner laptop (DRY tests)
    if os.path.exists(lap): return lap
    raise RuntimeError(name + " not found")
def check_clip(path, want_sec, n_frames=6):
    """-> (ok, reason, info). vertical (h > w), duration >= want - 0.3 s, not near-black, not frozen."""
    info = {}
    try:
        r = subprocess.run([tool("ffprobe"), "-v", "error", "-select_streams", "v:0", "-show_entries",
                            "stream=width,height,duration:stream_tags=rotate:stream_side_data=rotation:format=duration", "-of", "json", path],
                           capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL)
        j = json.loads(r.stdout or "{}"); st = (j.get("streams") or [{}])[0]
    except Exception as e: return False, "ffprobe failed " + type(e).__name__, info
    w, h = int(st.get("width") or 0), int(st.get("height") or 0)
    rot = str((st.get("tags") or {}).get("rotate") or "")
    for sd in st.get("side_data_list") or []:
        if "rotation" in sd: rot = str(sd["rotation"])
    if rot.lstrip("-") in ("90", "270"): w, h = h, w
    try: dur = float(st.get("duration") or (j.get("format") or {}).get("duration") or 0)
    except Exception: dur = 0.0
    info.update(w=w, h=h, dur=round(dur, 2), want=want_sec)
    if not w or not h: return False, "no video stream", info
    bad = []
    if h <= w: bad.append(f"not vertical ({w}x{h})")
    if dur < want_sec - 0.3: bad.append(f"too short ({dur:.1f}s < {want_sec}s)")
    try:   # n_frames evenly spread grey thumbnails, raw bytes on stdout
        fw, fh = 64, 114
        r = subprocess.run([tool("ffmpeg"), "-v", "error", "-i", path, "-vf", f"fps={n_frames}/{max(dur, 0.5):.3f},scale={fw}:{fh},format=gray",
                            "-frames:v", str(n_frames), "-f", "rawvideo", "-"], capture_output=True, timeout=120, stdin=subprocess.DEVNULL)
        raw = r.stdout; sz = fw * fh; frames = [raw[i:i + sz] for i in range(0, len(raw) - sz + 1, sz)]
    except Exception as e: frames = []; info["frames_error"] = type(e).__name__
    if len(frames) >= 2:
        lum = [sum(f) / len(f) for f in frames]
        diffs = [sum(abs(a - b) for a, b in zip(frames[i], frames[i + 1])) / sz for i in range(len(frames) - 1)]
        info.update(luma=[round(x, 1) for x in lum], diffs=[round(x, 2) for x in diffs])
        if sum(1 for x in lum if x < BLACK_LUMA) >= 0.8 * len(lum): bad.append(f"near-black (mean luma {sum(lum) / len(lum):.0f})")
        elif max(diffs) < FROZEN_DIFF: bad.append(f"frozen (max frame change {max(diffs):.2f})")
    else: bad.append("could not sample frames")
    return (not bad), "; ".join(bad), info

# ---------------- Meta in a headless browser (real mode only) ----------------
EDITOR = "[data-lexical-editor]:visible, [contenteditable='true']:visible, textarea:visible"
JS_PAGE = "()=>(document.querySelector('main')||document.body).innerText"
JS_SEND = """()=>{for (const b of document.querySelectorAll('button,[role=button]')) {
  const l=(b.getAttribute('aria-label')||'').trim(); if (/^send( message)?$/i.test(l) && !b.disabled) { b.click(); return 1; } } return 0;}"""
JS_LOGIN_BTN = "()=>[...document.querySelectorAll('a,button,[role=button]')].some(b=>/^(log in|login|sign in)$/i.test((b.innerText||'').trim()))"
JS_BUSY = """()=>[...document.querySelectorAll('button,[role=button]')].some(b=>/^(stop|stop generating|stop responding)$/i.test((b.getAttribute('aria-label')||b.innerText||'').trim()))"""
JS_MEDIA = """()=>{const v=[...document.querySelectorAll('video')].map(e=>e.currentSrc||e.src||(e.querySelector('source')||{}).src||'');
  const https=[...new Set(v.filter(x=>/^https?:/.test(x)))]; https.sort((a,b)=>(/fbcdn|scontent/.test(b)?1:0)-(/fbcdn|scontent/.test(a)?1:0));
  return {videos:https, blobs:v.filter(x=>/^blob:/.test(x)).length,
          images:[...document.querySelectorAll('main img')].filter(e=>e.naturalWidth>=400 && /fbcdn|scontent/.test(e.currentSrc||e.src||'')).length};}"""
class MetaBrowser:
    def __init__(self, state_path, ua):
        from playwright.sync_api import sync_playwright
        self.p = sync_playwright().start()
        self.br = self.p.chromium.launch(headless=True, args=["--disable-blink-features=AutomationControlled"])
        self.ctx = self.br.new_context(storage_state=state_path, viewport={"width": 1280, "height": 900}, locale="en-IN",
                                       timezone_id="Asia/Kolkata", user_agent=ua or None)
        self.ctx.route("**/*.{mp4,webm,m4s}", lambda r: r.abort())   # the browser never pulls video bytes; we read the link only (meta_gh.py)
    def _page(self):
        pg = self.ctx.new_page(); pg.set_default_timeout(90000); return pg
    def _text(self, pg):
        try: return pg.evaluate(JS_PAGE)
        except Exception: return ""
    def _shot(self, pg):
        try: return pg.screenshot(full_page=False)
        except Exception: return None
    def send(self, job, ref_path):
        """-> {ok, chat, why, text, png}. why: LOGGED_OUT | NO_PROMPT_BOX | NOT_SENT | LOAD_FAILED"""
        pg = None
        try:
            pg = self._page()
            try: pg.goto(BASE + "/", wait_until="domcontentloaded", timeout=120000)
            except Exception: return {"ok": False, "why": "LOAD_FAILED", "text": "", "png": self._shot(pg)}
            time.sleep(1.5)
            if LOGIN.search(pg.url): return {"ok": False, "why": "LOGGED_OUT", "text": self._text(pg), "png": self._shot(pg)}
            ed = pg.locator(EDITOR).first
            try: ed.wait_for(state="visible", timeout=60000)
            except Exception:
                try: pg.reload(wait_until="domcontentloaded", timeout=120000); time.sleep(6); ed.wait_for(state="visible", timeout=60000)
                except Exception: return {"ok": False, "why": "NO_PROMPT_BOX", "text": self._text(pg), "png": self._shot(pg)}
            try: li = pg.evaluate(JS_LOGIN_BTN)
            except Exception: li = False
            if li: return {"ok": False, "why": "LOGGED_OUT", "text": self._text(pg), "png": self._shot(pg)}
            time.sleep(1.5)
            if ref_path:   # meta_send.py: upload, then 6 + 6 s per picture before Enter (else Meta ignores the prompt)
                pg.locator("input[type=file]").first.set_input_files([ref_path]); time.sleep(12)
            ed = pg.locator(EDITOR).first; ed.click(); pg.keyboard.insert_text(job["prompt"]); time.sleep(1); pg.keyboard.press("Enter")
            url = ""; t0 = time.time(); nudges = 0
            while time.time() - t0 < 60:   # wait for the chat's own link; meta_worker: click Send at 12/24/36 s if Enter did nothing
                time.sleep(1)
                if pg.url.rstrip("/") != BASE: url = pg.url; break
                if time.time() - t0 > 12 * (nudges + 1) and nudges < 3:
                    nudges += 1
                    try:
                        if not pg.evaluate(JS_SEND): pg.keyboard.press("Enter")
                    except Exception: pass
            if not url: return {"ok": False, "why": "NOT_SENT", "text": self._text(pg), "png": self._shot(pg)}
            time.sleep(POST_WAIT)   # 18 Nov: a chat closed too fast after sending is lost
            return {"ok": True, "chat": url}
        except Exception as e:
            return {"ok": False, "why": "NOT_SENT " + type(e).__name__, "text": self._text(pg) if pg else "", "png": self._shot(pg) if pg else None}
        finally:
            try: pg and pg.close()
            except Exception: pass
    def look(self, chat):
        """-> {login, videos, blobs, images, busy, text, png}"""
        pg = None
        try:
            pg = self._page(); pg.goto(chat, wait_until="domcontentloaded", timeout=120000)
            if LOGIN.search(pg.url): return {"login": True, "videos": [], "text": self._text(pg), "png": self._shot(pg)}
            m = {"videos": [], "blobs": 0, "images": 0}
            for _ in range(15):   # meta_send.py link mode: up to 15 s for the <video> tag
                time.sleep(1)
                try: m = pg.evaluate(JS_MEDIA)
                except Exception: continue
                if m["videos"]: break
            try: busy = pg.evaluate(JS_BUSY)
            except Exception: busy = True
            out = {"login": False, "busy": busy, **m, "text": self._text(pg)}
            if not m["videos"]: out["png"] = self._shot(pg)
            return out
        except Exception as e:
            return {"login": False, "videos": [], "error": type(e).__name__, "busy": True, "text": ""}
        finally:
            try: pg and pg.close()
            except Exception: pass
    def download(self, url):
        try: return urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=180).read()   # meta_gh.py
        except Exception:
            r = self.ctx.request.get(url, timeout=180000)   # meta_send.py fetch mode: with the account's cookies
            if not r.ok: raise RuntimeError("download HTTP %s" % r.status)
            return r.body()
    def close(self):
        for f in (self.br.close, self.p.stop):
            try: f()
            except Exception: pass

# ---------------- DRY: fake Meta (same interface; behaviour from job["dry"]) ----------------
class FakeMeta:
    """job["dry"]: ok | landscape | short | black | frozen | refuse | quota | novideo | image | pending | notsent_limit | logged_out"""
    def __init__(self, tmp): self.tmp = tmp; self.jobs = {}
    def send(self, job, ref_path):
        mode = job.get("dry", "ok"); self.jobs[job["id"]] = job
        if mode == "notsent_limit": return {"ok": False, "why": "NOT_SENT", "text": job["prompt"] + "\n\nYou've reached your limit. Try again tomorrow.", "png": None}
        if mode == "logged_out": return {"ok": False, "why": "LOGGED_OUT", "text": "Log in", "png": None}
        return {"ok": True, "chat": "dry://chat/" + job["id"]}
    def look(self, chat):
        job = self.jobs.get(chat.rsplit("/", 1)[-1]) or {"id": chat.rsplit("/", 1)[-1], "prompt": "", "dry": "ok", "sec": 4}   # sent by an earlier run
        mode = job.get("dry", "ok"); base = {"login": False, "videos": [], "blobs": 0, "images": 0, "busy": False, "png": None, "text": job["prompt"]}
        if mode in ("ok", "landscape", "short", "black", "frozen"): base["videos"] = [f"dry-video://{mode}/{job['sec']}/{job['id']}"]
        elif mode == "refuse": base["text"] += "\n\nSorry, I can't create that. It goes against our guidelines."
        elif mode == "quota": base["text"] += "\n\nYou've reached your limit for videos today. Try again tomorrow."
        elif mode == "novideo": base["text"] += "\n\nI can't create videos yet, but here is an image instead."
        elif mode == "image": base["images"] = 1
        elif mode == "pending": base["busy"] = True
        return base
    def download(self, url):
        _, _, mode, sec, iid = url.split("/", 4); sec = float(sec)
        size, src, d = "360x640", "testsrc2", sec + 0.4
        if mode == "landscape": size = "640x360"
        if mode == "short": d = max(1.0, sec - 1.5)
        if mode == "black": src = "color=c=black:s=" + size; size = None
        if mode == "frozen": src = "smptebars"
        f = os.path.join(self.tmp, f"fake_{iid}.mp4")
        subprocess.run([tool("ffmpeg"), "-y", "-v", "error", "-f", "lavfi", "-i", (f"{src}:rate=25:duration={d}" if size is None else f"{src}=size={size}:rate=25:duration={d}"), "-c:v", "libx264",
                        "-pix_fmt", "yuv420p", f], check=True, stdin=subprocess.DEVNULL, timeout=120)
        return open(f, "rb").read()
    def close(self): pass

# ---------------- the worker ----------------
class Worker:
    def __init__(self, acct, store, meta_factory, tmp):
        self.a = str(int(acct)); self.S = store; self.meta_factory = meta_factory; self.meta = None; self.tmp = tmp
        self.run = os.environ.get("GITHUB_RUN_ID") or ("dry" if DRY else "local") + time.strftime("%d%H%M%S")
        self.T0 = time.time(); self.SOFT = 60 * env_f("MAX_MIN", 300) - 30 * 60; self.HARD = 60 * env_f("MAX_MIN", 300)
        self.IDLE = 60 * env_f("IDLE_MIN", 0.02 if DRY else 10)
        self.J = {}; self.stop = {"kind": "", "reason": ""}; self.strikes = 0; self.last_send = 0; self.last_list = 0; self.last_hb = 0; self.last_tw = time.time()
        self.cnt = {"sent": 0, "ok": 0, "retake": 0, "failed": 0}
    # --- R2 helpers
    def acc_key(self): return P_ACC + self.a + ".json"
    def stop_file(self): return self.S.exists(P_STOP + "STOP_ALL") or self.S.exists(P_STOP + "STOP_" + self.a)
    def heartbeat(self, exited=False, force=False):
        if not force and time.time() - self.last_hb < 30: return
        self.last_hb = time.time()
        hb = {"account": int(self.a), "run": self.run, "t": time.time(), "at": time.strftime("%F %T"), "minutes": round((time.time() - self.T0) / 60, 1),
              "state": {"": "ok", "quota": "NO_VIDEO", "no_video": "NO_VIDEO", "LOGGED_OUT": "LOGGED_OUT"}.get(self.stop["kind"], self.stop["kind"]),
              "reason": self.stop["reason"], "in_flight": sum(1 for x in self.J.values() if x.get("chat") and not x.get("done")),
              "queued": sum(1 for x in self.J.values() if not x.get("chat") and not x.get("done")), **self.cnt, "exited": exited}
        if not self.stop["kind"]:   # a dropped account stays dropped until the owner clears it (clip_queue.py undrop)
            old = json.loads(self.S.get(self.acc_key()) or b"{}")
            if old.get("state") in ("NO_VIDEO", "LOGGED_OUT"): hb.update(state=old["state"], reason=old.get("reason", ""), dropped_at=old.get("dropped_at"))
        elif "dropped_at" not in hb: hb["dropped_at"] = time.strftime("%F %T")
        self.S.put(self.acc_key(), json.dumps(hb))
    def account_stop(self, kind, reason, x=None, look=None):
        if self.stop["kind"]: return
        self.stop = {"kind": kind, "reason": reason[:300]}; log("ACCOUNT STOP Meta", self.a, kind)
        if x is not None and look is not None: self.evidence(x, look)
        self.heartbeat(force=True)
    def evidence(self, x, look):
        jid = x["job"]["id"]
        if look.get("png"): self.S.put(P_DBG + f"{self.a}/{jid}_fail.png", look["png"], "image/png")
        if look.get("text"): self.S.put(P_DBG + f"{self.a}/{jid}_page.txt", look["text"], "text/plain; charset=utf-8")
    def result(self, x, state, reason="", **kw):
        j = x["job"]
        r = {"id": j["id"], "reel": j["reel"], "key": j["key"], "shot": j["shot"], "sec": j["sec"], "account": int(self.a), "run": self.run,
             "state": state, "reason": reason, "ref": bool(j.get("ref_image_r2_key")), "sent_at": x.get("sent_at"), "t": time.strftime("%F %T"),
             "job": j, **kw}   # private R2 only; the job copy lets clip_queue.py retake build a new job
        if x.get("sent_t"): r["minutes_after_send"] = round((time.time() - x["sent_t"]) / 60, 1)
        self.S.put(P_RES + j["id"] + ".json", json.dumps(r, indent=1, ensure_ascii=False))
        if state != "sent":
            x["done"] = True; self.cnt[state] = self.cnt.get(state, 0) + 1
            self.S.delete(P_JOBS + f"{self.a}/{j['id']}.json")   # finished: the job leaves the queue (the sent ledger stays = never resent)
        log(j["id"], "->", state, ("(" + reason[:60] + ")") if reason and state != "sent" else "")
    def out_key(self, j, retake=False): return (P_RETAKE if retake else P_OUT) + f"{j['reel']}/{j['key']}_{j['shot']}.mp4"
    # --- queue
    def load_jobs(self):
        self.last_list = time.time()
        for k, _ in self.S.list(P_JOBS + self.a + "/"):
            if not k.endswith(".json"): continue
            jid = k.rsplit("/", 1)[-1][:-5]
            if jid in self.J: continue
            try: j = json.loads(self.S.get(k) or b"{}")
            except Exception: j = {}
            if not all(f in j for f in ("id", "reel", "key", "shot", "sec", "prompt")) or j["id"] != jid:
                log(jid, "bad job file - skipped"); self.J[jid] = {"job": {"id": jid}, "done": True}; continue
            x = {"job": j, "looks": 0, "dl_fail": 0, "send_fail": 0}
            if self.S.exists(self.out_key(j)):   # already made (earlier run) -> never again
                x["done"] = True; self.S.delete(k); log(jid, "already in out/ - job removed"); self.J[jid] = x; continue
            led = self.S.get(P_SENT + f"{self.a}/{jid}.json")
            if led:   # sent earlier: COLLECT ONLY
                try:
                    L = json.loads(led); x.update(chat=L["chat"], sent_t=L.get("t", time.time() - 300), sent_at=L.get("at"), collect_only=True)
                except Exception: pass
            self.J[jid] = x
    # --- send one
    def send(self, x):
        j = x["job"]; ref = None; self.last_send = time.time()
        if j.get("ref_image_r2_key"):
            b = self.S.get(j["ref_image_r2_key"])
            if not b: self.result(x, "failed", "reference image missing in R2"); return
            ext = os.path.splitext(j["ref_image_r2_key"])[1] or ".jpg"
            ref = os.path.join(self.tmp, "ref_" + re.sub(r"[^A-Za-z0-9_.-]", "_", j["id"]) + ext); open(ref, "wb").write(b)
        r = self.meta.send(j, ref)
        if r.get("ok"):
            x.update(chat=r["chat"], sent_t=time.time(), sent_at=time.strftime("%F %T"))
            self.S.put(P_SENT + f"{self.a}/{j['id']}.json", json.dumps({"chat": r["chat"], "t": x["sent_t"], "at": x["sent_at"], "run": self.run}))
            self.cnt["sent"] += 1; self.result(x, "sent"); return
        why = r.get("why", "NOT_SENT"); kind, snip = classify(r.get("text", ""), j["prompt"])
        log(j["id"], "NOT SENT", why.split(" ")[0], kind)
        if why in ("LOGGED_OUT", "NO_PROMPT_BOX"): self.account_stop("LOGGED_OUT", why + (": " + snip if snip else ""), x, r); return
        if kind in ("quota", "no_video"): self.account_stop(kind, kind + ": " + snip, x, r); return   # job stays queued -> clip_queue.py requeue
        x["send_fail"] += 1; self.evidence(x, r)
        if kind == "refused": self.result(x, "failed", "refused before sending: " + snip)
        elif x["send_fail"] >= 2: self.result(x, "failed", "NOT SENT twice (" + why + ")")
    # --- collect one
    def collect(self, x):
        j = x["job"]; x["last_look"] = time.time(); x["looks"] += 1
        lk = self.meta.look(x["chat"]); age_min = (time.time() - x["sent_t"]) / 60
        if lk.get("login"): self.account_stop("LOGGED_OUT", "log-in page while collecting", x, lk); return
        if lk.get("videos"):
            try: data = self.meta.download(lk["videos"][0])
            except Exception as e:
                x["dl_fail"] += 1; log(j["id"], "download retry", type(e).__name__)
                if x["dl_fail"] >= 3: self.result(x, "failed", "video found but download failed 3 times")
                return
            f = os.path.join(self.tmp, "clip_" + re.sub(r"[^A-Za-z0-9_.-]", "_", j["id"]) + ".mp4"); open(f, "wb").write(data)
            want = min(10, math.ceil(float(j["sec"])))
            ok, why, info = check_clip(f, want)
            key = self.out_key(j, retake=not ok)
            self.S.put(key, data, "video/mp4"); self.strikes = 0
            self.result(x, "ok" if ok else "retake", why, r2_key=key, bytes=len(data), checks=info)
            try: os.remove(f)
            except Exception: pass
            return
        kind, snip = classify(lk.get("text", ""), j["prompt"])
        if kind in ("quota", "no_video"):
            self.evidence(x, lk); self.result(x, "failed", kind + ": " + snip); self.account_stop(kind, kind + ": " + snip); return
        if kind == "refused" and not lk.get("busy"): self.evidence(x, lk); self.result(x, "failed", "refused: " + snip); return
        # finished answer with a picture and no video = this account makes images, not videos (skipped for reference-picture jobs:
        # the uploaded picture itself shows in the chat)
        if not lk.get("busy") and lk.get("images") and not j.get("ref_image_r2_key") and age_min >= IMG_ONLY_MIN:
            self.evidence(x, lk); self.strikes += 1; self.result(x, "failed", "image instead of video")
            if self.strikes >= NO_VIDEO_STRIKES: self.account_stop("no_video", f"{self.strikes} answers in a row were images, not videos")
            return
        if age_min >= MAX_WAIT_MIN:
            self.evidence(x, lk)
            self.result(x, "failed", "NOT READY in time" + (" (video shown only as a blob stream, no link)" if lk.get("blobs") else "") +
                        (" (" + lk["error"] + ")" if lk.get("error") else ""))
    def safe(self, fn, x):   # one bad page must not end the run; 5 errors on the same job -> failed (a sent job keeps its ledger)
        try: fn(x)
        except Exception as e:
            x["errors"] = x.get("errors", 0) + 1; x["last_look"] = time.time(); log(x["job"]["id"], "error", type(e).__name__)
            if x["errors"] >= 5: self.result(x, "failed", "worker error 5 times: " + type(e).__name__)
            elif not x.get("chat"): self.last_send = time.time()
    # --- main loop
    def text_worker_live(self):
        for k, t in self.S.list(TEXT_HB.format(self.a) + "hb_"):
            if time.time() - t > 600: continue
            try: hb = json.loads(self.S.get(k) or b"{}")
            except Exception: continue
            if not hb.get("exited") and time.time() - hb.get("t", 0) < 600: return k.rsplit("/", 1)[-1]
        return None
    def other_clip_worker(self):
        hb = json.loads(self.S.get(self.acc_key()) or b"{}")
        if hb and not hb.get("exited") and hb.get("run") != self.run and time.time() - hb.get("t", 0) < 300: return hb.get("run")
        return None
    def main(self):
        tw, cw = self.text_worker_live(), self.other_clip_worker()
        if (tw or cw) and os.environ.get("FORCE") != "1":
            log("Meta", self.a, "is already logged in elsewhere (" + ("text worker" if tw else "clip worker") + ") - exit, nothing sent"); return 3
        old = json.loads(self.S.get(self.acc_key()) or b"{}")
        if old.get("state") in ("NO_VIDEO", "LOGGED_OUT") and os.environ.get("FORCE") != "1":
            log("Meta", self.a, "is dropped from clips (" + old["state"] + ") - exit; clip_queue.py undrop to retry"); return 4
        if self.stop_file(): log("STOP file in R2 - exit, nothing sent"); return 0
        self.load_jobs()
        if not any(not x.get("done") for x in self.J.values()): log("no clip jobs for Meta", self.a); self.heartbeat(exited=True, force=True); return 0
        self.heartbeat(force=True)
        self.meta = self.meta_factory(self.a)
        log("clip worker Meta", self.a, "jobs", sum(1 for x in self.J.values() if not x.get("done")), "max in flight", MAX_INFLIGHT, "DRY" if DRY else "")
        last_act = time.time()
        try:
            while time.time() - self.T0 < self.HARD:
                if time.time() - self.last_tw > 60:   # lane.py could start a TEXT worker on this account mid-run -> stop at once (ledger keeps in-flight chats)
                    self.last_tw = time.time()
                    if os.environ.get("FORCE") != "1" and self.text_worker_live():
                        log("TEXT worker appeared on Meta", self.a, "- exit (in-flight clips are collected by the next run)"); break
                sending = not self.stop["kind"] and time.time() - self.T0 < self.SOFT and not self.stop_file()
                if sending and time.time() - self.last_list > 60: self.load_jobs()
                live = [x for x in self.J.values() if not x.get("done")]
                inflight = sorted([x for x in live if x.get("chat")], key=lambda x: x["sent_t"])
                queued = [x for x in live if not x.get("chat")]
                if self.stop["kind"] == "LOGGED_OUT": break   # cannot collect either; the ledger lets the next run collect
                if sending and queued and len(inflight) < MAX_INFLIGHT and time.time() - self.last_send >= STAGGER_S:
                    self.safe(self.send, queued[0]); last_act = time.time()
                now = time.time()
                due = [x for x in inflight if now - x["sent_t"] >= FIRST_LOOK_S and now - x.get("last_look", 0) >= RELOOK_S]
                if due: self.safe(self.collect, due[0]); last_act = time.time()   # one look per loop, so sends and looks interleave (3 send + 1 collect)
                self.heartbeat()
                live = [x for x in self.J.values() if not x.get("done")]
                if not any(x.get("chat") for x in live) and (not sending or not live):
                    if not live and sending and time.time() - last_act < self.IDLE: time.sleep(5 if not DRY else 0.2); continue
                    break
                time.sleep(random.uniform(2, 4) if not DRY else 0.05)
        finally:
            for x in self.J.values():
                if x.get("chat") and not x.get("done"): self.result(x, "sent", "still rendering at worker exit - next run collects (never resent)")
            self.heartbeat(exited=True, force=True)
            try: self.meta.close()
            except Exception: pass
        log("clip worker end Meta", self.a, self.cnt, "stop", self.stop["kind"] or "-", "minutes", round((time.time() - self.T0) / 60, 1))
        return 0

def real_meta_factory(store, tmp):
    def f(a):
        sk, uk = session_keys(a); st = store.get(sk)
        if not st: raise SystemExit("no saved session for this account in R2")
        p = os.path.join(tmp, "meta_state.json"); open(p, "wb").write(st)
        ua = (json.loads(store.get(uk) or b"{}").get("ua") or "").replace("HeadlessChrome", "Chrome")
        return MetaBrowser(p, ua)
    return f

if __name__ == "__main__":
    if len(sys.argv) < 2 or not sys.argv[1].isdigit(): raise SystemExit("usage: python clip_worker.py <account number>")
    tmp = os.environ.get("CLIP_TMP") or ("/tmp/clipw" if os.name != "nt" else os.path.join(os.environ.get("TEMP", "."), "clipw"))
    os.makedirs(tmp, exist_ok=True)
    store = make_store()
    fac = (lambda a: FakeMeta(tmp)) if DRY else real_meta_factory(store, tmp)
    sys.exit(Worker(sys.argv[1], store, fac, tmp).main())
