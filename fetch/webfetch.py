r"""webfetch.py (12 Dec 2026; v2 same day: no 8,000-char cut (pages kept up to 60,000 chars), official PDFs via pypdf, clean page text via trafilatura, div-built pages read; sites that refuse us are skipped) - owner: 'make it parallel, use all workers to search the web'. Runs as ONE SHARD of the webfetch.yml matrix
(each shard = its own GitHub runner = its own IP, so Wikipedia limits do not add up). No LLM here.
Input : R2 s2work/gp/queue/<batch>.json  [{reel, queries[], urls[]}]   Shard i of N takes items i, i+N, i+2N ...
Output: R2 s2work/gp/pages/<reel>.json.gz {reel, wiki:[[query,title,text]], web:[[url,site,text]], official:[[url,site,text]] (<=4 official sites cited by the Wikipedia articles; sites that refuse automated readers, e.g. PIB, skipped), t} - uploaded as soon as each reel is done;
        reels whose pages already exist are skipped (safe to re-run).  Polite: Wikipedia 1 call/query >= 1 s apart + Retry-After; coaching sites 1.5 s."""
import gzip, html, json, os, re, sys, time, urllib.parse, urllib.request, urllib.error
import boto3, subprocess
try: import pypdf  # official PDFs (gazette, ministry reports)
except ImportError: subprocess.run([sys.executable, '-m', 'pip', 'install', '-q', 'pypdf'])
try: import trafilatura  # clean main text of a web page (open source)
except ImportError: subprocess.run([sys.executable, '-m', 'pip', 'install', '-q', 'trafilatura'])
s3 = boto3.client("s3", endpoint_url=os.environ["CF_R2_ENDPOINT"], aws_access_key_id=os.environ["CF_R2_ACCESS_KEY_ID"],
                  aws_secret_access_key=os.environ["CF_R2_SECRET_ACCESS_KEY"], region_name="auto")
B = os.environ["R2_BUCKET"]; BATCH, I, N = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
UA = "EduResearchBot/1.0 (educational fact checking; python-urllib)"
def have(k):
    try: s3.head_object(Bucket=B, Key=k); return True
    except Exception: return False
items = json.loads(s3.get_object(Bucket=B, Key=f"s2work/gp/queue/{BATCH}.json")["Body"].read())[I::N]
LAST = [0.0]; OFF = []
OFFICIAL = re.compile(r"https?://([a-z0-9-]+\.)*(gov\.in|nic\.in|pib\.gov\.in|rbi\.org\.in|sebi\.gov\.in|un\.org|who\.int|worldbank\.org|imf\.org|wto\.org|unesco\.org|unep\.org|ipcc\.ch|wmo\.int|icj-cij\.org|isro\.gov\.in|sansad\.in|prsindia\.org|indiacode\.nic\.in|eci\.gov\.in|niti\.gov\.in)(/|$)")
SKIP = re.compile(r"pib\.gov\.in|web\.archive\.org", re.I)
def wiki(q):
    u = "https://en.wikipedia.org/w/api.php?" + urllib.parse.urlencode(dict(action="query", generator="search", gsrsearch=q, gsrlimit=2, prop="extracts|extlinks", explaintext=1, ellimit=200, format="json", formatversion=2, maxlag=5))
    for a in range(6):
        w = 1.0 - (time.time() - LAST[0])
        if w > 0: time.sleep(w)
        LAST[0] = time.time()
        try:
            r = json.loads(urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": UA}), timeout=40).read())
            ps = r.get("query", {}).get("pages", [])
            if ps: OFF.extend(l.get("url", "") for l in ps[0].get("extlinks", []))
            if not ps: return [q, None, ""]
            ps = sorted(ps, key=lambda p: p.get("index", 9))
            return [q, " | ".join(p["title"] for p in ps), "\n\n".join("== " + p["title"] + " ==\n" + (p.get("extract") or "")[:40000] for p in ps)]
        except urllib.error.HTTPError as e:
            if e.code == 429: time.sleep(int(e.headers.get("Retry-After") or 0) or 15 * (a + 1)); continue
            return [q, None, ""]
        except Exception: time.sleep(5)
    return [q, None, ""]
def _get(u):
    try:
        r = urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": UA}), timeout=30)
        return r.read(), (r.headers.get("Content-Type") or "")
    except Exception: return None, ""   # a site that refuses us is respected and skipped
def web(u):
    raw, ct = _get(u)
    if not raw: return [u, u.split("/")[2], ""]
    if "pdf" in ct.lower() or u.lower().split("?")[0].endswith(".pdf"):
        try:
            import io, pypdf
            body = "\n\n".join((p.extract_text() or "") for p in pypdf.PdfReader(io.BytesIO(raw)).pages[:60])
        except Exception: body = ""
        return [u, u.split("/")[2], re.sub(r"[ \t]+", " ", body)[:60000]]
    h = raw.decode("utf-8", "ignore")
    try:
        import trafilatura
        t = trafilatura.extract(h, include_tables=True, include_comments=False, favor_recall=True) or ""
        if len(t) > 1500: return [u, u.split("/")[2], t[:60000]]
    except Exception: pass
    h = re.sub(r"(?is)<(script|style|nav|header|footer|aside|form|noscript)[^>]*>.*?</\1>", " ", h)
    ps = [re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", p))).strip() for p in re.findall(r"(?is)<(?:p|li|h2|h3|td)[^>]*>(.*?)</(?:p|li|h2|h3|td)>", h)]
    body = " \n".join(p for p in ps if len(p) > 40)
    if len(body) < 1500:   # pages built from <div>s (PIB, gazette): take all visible text, line by line
        t = re.sub(r"(?i)</(div|p|li|h\d|tr|br|section)>|<br\s*/?>", "\n", h)
        t = html.unescape(re.sub(r"<[^>]+>", " ", t))
        body = "\n".join(l for l in (re.sub(r"[ \t]+", " ", x).strip() for x in t.splitlines()) if len(l) > 40)
    return [u, u.split("/")[2], body[:60000]]
done = skip = 0; t0 = time.time()
for it in items:
    k = f"s2work/gp/pages/{it['reel'].replace('/', '_')}.json.gz"
    if have(k): skip += 1; continue
    OFF.clear()
    out = {"reel": it["reel"], "wiki": [wiki(q) for q in it["queries"]], "web": [], "official": [], "t": time.strftime("%Y-%m-%d %H:%M:%S")}
    for u in it.get("urls", [])[:2]: out["web"].append(web(u)); time.sleep(1.5)
    offs = list(dict.fromkeys(u for u in OFF if OFFICIAL.match(u) and not SKIP.search(u)))[:8]
    for u in offs:
        if len(out["official"]) >= 4: break
        w = web(u); time.sleep(1.5)
        if w[2] and len(w[2]) > 300: out["official"].append(w)
    s3.put_object(Bucket=B, Key=k, Body=gzip.compress(json.dumps(out, ensure_ascii=False).encode()))
    done += 1
    if done % 10 == 0: print(f"shard {I}/{N}: {done} done, {skip} skipped, {round(time.time()-t0)} s", flush=True)
print(f"shard {I}/{N} FINISHED: {done} fetched, {skip} skipped, {len(items)} items, {round(time.time()-t0)} s")
