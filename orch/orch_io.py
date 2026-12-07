# orch_io.py (6 Dec 2026, GitHub move) - runner side of the R2 working copy. Prints COUNTS ONLY (public repo log).
#   python orch_io.py restore         -> rebuild $MB_DATA from R2: newest base + laptop delta (if newer) + runner incrementals
#   python orch_io.py sync            -> upload files changed since the last sync (+ deletions) as one incremental
#   python orch_io.py snapshot        -> full pack of $MB_DATA as a NEW base (end of run), resets the incremental chain
# R2 layout: s2work/orch/base/<stamp>/*.tar.gz + filelist.txt.gz + MANIFEST.json, base_latest.json, delta_latest.json,
#            s2work/orch/chain.json = {"base": stamp, "delta": stamp|null, "incs": [keys...]}
import os, sys, io, json, time, gzip, tarfile, boto3
from botocore.config import Config
D = os.environ["MB_DATA"].rstrip("/"); B = os.environ.get("R2_BUCKET", "eduorbex-media"); P = "s2work/orch/"
DRY = os.environ.get("ORCH_DRY") == "1"
s3 = boto3.client("s3", endpoint_url=os.environ["CF_R2_ENDPOINT"], aws_access_key_id=os.environ["CF_R2_ACCESS_KEY_ID"],
                  aws_secret_access_key=os.environ["CF_R2_SECRET_ACCESS_KEY"], region_name="auto", config=Config(signature_version="s3v4"))
SKIP_TOP = {".journal", "orchlogs"}
def getj(k, d=None):
    try: return json.loads(s3.get_object(Bucket=B, Key=k)["Body"].read())
    except Exception: return d
def putj(k, o):
    if not DRY: s3.put_object(Bucket=B, Key=k, Body=json.dumps(o).encode(), ContentType="application/json")
def extract(key):
    buf = io.BytesIO(s3.get_object(Bucket=B, Key=key)["Body"].read())
    with tarfile.open(fileobj=buf, mode="r:gz") as tf:
        ms = [m for m in tf.getmembers() if m.isfile() and not m.name.startswith("/") and ".." not in m.name.split("/")]
        tf.extractall(D, members=ms, filter="data")
    return len(ms)
def prune(listkey, roots):
    """delete local files under the packed roots that are not in the full file list (= deleted on the laptop)."""
    keep = set(gzip.decompress(s3.get_object(Bucket=B, Key=listkey)["Body"].read()).decode("utf-8").split("\n")); n = 0
    for r in roots:
        for d, _, fn in os.walk(os.path.join(D, r)):
            for f in fn:
                rel = os.path.relpath(os.path.join(d, f), D).replace(os.sep, "/")
                if rel not in keep: os.remove(os.path.join(d, f)); n += 1
    return n
def restore():
    t0 = time.time(); ch = getj(P + "chain.json") or {}
    base = ch.get("base") or (getj(P + "base_latest.json") or {}).get("stamp")
    if not base: print("no base in R2"); sys.exit(2)
    man = getj(f"{P}base/{base}/MANIFEST.json"); n = 0
    for p in man["parts"]: n += extract(p["key"])
    print("restore: base files", n)
    dl = getj(P + "delta_latest.json") or {}
    if dl.get("stamp") and dl.get("started", 0) > man["started"] and dl["stamp"] != ch.get("delta_used"):
        dm = getj(f"{P}delta/{dl['stamp']}/MANIFEST.json"); m = sum(extract(p["key"]) for p in dm["parts"])
        roots = sorted({x.split("/")[0] + "/" + "/".join(x.split("/")[1:3]) for x in ["E/mb_builds/shorts_v1", "E/mb_builds/eduorbex_reels_v2", "E/knowledge_bank/prompt_bank", "E/knowledge_bank/facts"]})
        print("restore: laptop delta files", m, "| pruned", prune(f"{P}delta/{dl['stamp']}/filelist.txt.gz", ["E/mb_builds/shorts_v1", "E/mb_builds/eduorbex_reels_v2"]))
        ch["delta_used"] = dl["stamp"]
    for k in ch.get("incs", []):
        extract(k)
        dk = k.replace(".tar.gz", ".deleted.txt")
        try:
            for rel in s3.get_object(Bucket=B, Key=dk)["Body"].read().decode("utf-8").split("\n"):
                p = os.path.join(D, rel)
                if rel and os.path.isfile(p): os.remove(p)
        except Exception: pass
    print("restore: incrementals", len(ch.get("incs", [])), "| took", round(time.time() - t0), "s")
    ch.setdefault("base", base); putj(P + "chain.json", ch)
    open(os.path.join(D, ".journal", "last_sync"), "w").write(str(time.time()))
def changed(since):
    for d, dn, fn in os.walk(D):
        rel_d = os.path.relpath(d, D)
        if rel_d.split(os.sep)[0] in SKIP_TOP: dn[:] = []; continue
        for f in fn:
            p = os.path.join(d, f)
            try:
                if os.stat(p).st_mtime > since: yield p
            except OSError: pass
def sync():
    if DRY: print("sync: DRY - nothing uploaded"); return
    lf = os.path.join(D, ".journal", "last_sync"); since = float(open(lf).read()) if os.path.exists(lf) else 0.0; t0 = time.time()
    jf = os.path.join(D, ".journal", "deleted.txt"); dele = []
    if os.path.exists(jf):
        os.replace(jf, jf + ".sending")
        dele = sorted({os.path.relpath(x.strip(), D).replace(os.sep, "/") for x in open(jf + ".sending", encoding="utf-8") if x.strip().startswith(D)})
        dele = [x for x in dele if not os.path.exists(os.path.join(D, x))]
    buf = io.BytesIO(); n = 0
    with tarfile.open(fileobj=buf, mode="w:gz", compresslevel=1) as tf:
        for p in changed(since): tf.add(p, arcname=os.path.relpath(p, D).replace(os.sep, "/")); n += 1
    if not n and not dele: open(lf, "w").write(str(t0)); print("sync: nothing changed"); return
    key = f"{P}inc/{os.environ.get('GITHUB_RUN_ID', 'local')}_{time.strftime('%d%H%M%S')}.tar.gz"
    s3.put_object(Bucket=B, Key=key, Body=buf.getvalue())
    s3.put_object(Bucket=B, Key=key.replace(".tar.gz", ".deleted.txt"), Body="\n".join(dele).encode("utf-8"))
    ch = getj(P + "chain.json") or {}; ch.setdefault("incs", []).append(key); putj(P + "chain.json", ch)
    open(lf, "w").write(str(t0))
    try: os.remove(jf + ".sending")
    except OSError: pass
    print("sync: files", n, "deleted", len(dele), "| MB", round(len(buf.getvalue()) / 1e6, 1), "| took", round(time.time() - t0), "s")
def snapshot():
    if DRY: print("snapshot: DRY - nothing uploaded"); return
    sync()   # last changes are safe first
    stamp = time.strftime("%Y%m%d_%H%M%S") + "_gh"; t0 = time.time(); parts = []; listing = []
    for top in sorted(os.listdir(D)):
        if top in SKIP_TOP: continue
        for sub in sorted(os.listdir(os.path.join(D, top))):
            buf = io.BytesIO(); n = 0
            with tarfile.open(fileobj=buf, mode="w:gz", compresslevel=1) as tf:
                for d, dn, fn in os.walk(os.path.join(D, top, sub)):
                    for f in fn:
                        p = os.path.join(d, f); rel = os.path.relpath(p, D).replace(os.sep, "/")
                        tf.add(p, arcname=rel); listing.append(rel); n += 1
            key = f"{P}base/{stamp}/{top}_{sub}.tar.gz"
            s3.put_object(Bucket=B, Key=key, Body=buf.getvalue()); parts.append({"name": f"{top}_{sub}", "key": key, "files": n})
    s3.put_object(Bucket=B, Key=f"{P}base/{stamp}/filelist.txt.gz", Body=gzip.compress("\n".join(listing).encode("utf-8")))
    man = {"kind": "base", "stamp": stamp, "started": t0, "parts": parts, "files_total": len(listing)}
    s3.put_object(Bucket=B, Key=f"{P}base/{stamp}/MANIFEST.json", Body=json.dumps(man).encode())
    old = getj(P + "chain.json") or {}
    putj(P + "chain.json", {"base": stamp, "delta_used": old.get("delta_used"), "incs": []})
    putj(P + "base_latest.json", {"stamp": stamp, "started": t0})
    print("snapshot: files", len(listing), "| took", round(time.time() - t0), "s")
def codepull():   # 6 Dec owner "change something in the middle": laptop push_code.py -> R2 s2work/orch/code/<v>.tar.gz -> applied here within 5 min
    # 6 Dec 16:45: apply EVERY update newer than the last applied one, in order (was: only latest.json -> quick pushes in a row were lost)
    vf = os.path.join(D, ".journal", "code_v"); done = open(vf).read().strip() if os.path.exists(vf) else ""
    base = (getj(P + "chain.json") or {}).get("base", "")
    if base.endswith("_gh"):   # 7 Dec owner: GitHub snapshot stamps are UTC, laptop push stamps are IST -> compare in IST (every new run re-applied ~5 h of old updates)
        try: base = time.strftime("%Y%m%d_%H%M%S", time.gmtime(time.mktime(time.strptime(base[:15], "%Y%m%d_%H%M%S")) - time.mktime(time.gmtime(0)) + 5.5 * 3600))
        except Exception: pass
    ks = []
    for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=P + "code/"):
        ks += [o["Key"] for o in pg.get("Contents", []) if o["Key"].endswith(".tar.gz")]
    for key in sorted(ks):
        v = key.rsplit("/", 1)[1][:-7]
        if v <= done or v <= base: continue   # applied already / older than the data we started from
        tf = tarfile.open(fileobj=io.BytesIO(s3.get_object(Bucket=B, Key=key)["Body"].read()), mode="r:gz"); n = 0; lane = False
        for m in tf.getmembers():
            if not m.isfile() or ".." in m.name or m.name.startswith("/"): continue
            dst = os.path.join(D, m.name); os.makedirs(os.path.dirname(dst), exist_ok=True)
            open(dst, "wb").write(tf.extractfile(m).read()); n += 1   # mtime = now, so the next sync carries it into the snapshot
            if m.name.endswith("ai_lane/lane.py"): lane = True
        os.makedirs(os.path.dirname(vf), exist_ok=True); open(vf, "w").write(v); done = v
        print("code update", v, n, "files" + (" LANE_RESTART" if lane else ""), flush=True)
if __name__ == "__main__":
    {"restore": restore, "sync": sync, "snapshot": snapshot, "codepull": codepull}[sys.argv[1]]()
