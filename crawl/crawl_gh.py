# GitHub-runner shard of the polite CA crawler (12 Dec 2026). One page every 3 s per runner, honest UA, robots.txt respected,
# clean article text only (trafilatura). Saves every 50 articles to R2 s2work/gp/crawl/out/<site>_<shard>_<part>.json.gz
import gzip, json, os, re, sys, time, datetime as dt, urllib.request, urllib.robotparser, urllib.parse
import boto3, trafilatura
s3 = boto3.client("s3", endpoint_url=os.environ["CF_R2_ENDPOINT"], aws_access_key_id=os.environ["CF_R2_ACCESS_KEY_ID"],
                  aws_secret_access_key=os.environ["CF_R2_SECRET_ACCESS_KEY"], region_name="auto")
B = os.environ["CF_R2_BUCKET"]; SITE, I, N = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
UA = "EduOrbexLibrary/1.0 (personal study reference)"; GAP = 3.0; T0 = time.time(); LIMIT = 5.6 * 3600
def get(u): return urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": UA}), timeout=60).read().decode("utf-8", "ignore")
URLS = None
if SITE != "drishti": URLS = json.loads(s3.get_object(Bucket=B, Key=f"s2work/gp/crawl/{SITE}_urls.json")["Body"].read())[I::N]
HOST = "www.drishtiias.com" if SITE == "drishti" else urllib.parse.urlparse(URLS[0][1]).netloc
rp = urllib.robotparser.RobotFileParser(); rp.parse(get(f"https://{HOST}/robots.txt").splitlines())
done = set()
try:
    for o in s3.list_objects_v2(Bucket=B, Prefix=f"s2work/gp/crawl/out/{SITE}_{I}_").get("Contents", []):
        done |= {a["url"] for a in json.loads(gzip.decompress(s3.get_object(Bucket=B, Key=o["Key"])["Body"].read()))}
except Exception: pass
part = len(done) // 50 + 1000; buf = []
def flush():
    global part, buf
    if buf: s3.put_object(Bucket=B, Key=f"s2work/gp/crawl/out/{SITE}_{I}_{part}.json.gz", Body=gzip.compress(json.dumps(buf, ensure_ascii=False).encode())); part += 1; buf = []
def article(u, lm):
    if u in done or not rp.can_fetch(UA, u): return
    try:
        h = get(u); t = trafilatura.extract(h, include_tables=True, favor_recall=True) or ""; m = trafilatura.extract_metadata(h)
        buf.append({"url": u, "date": ((m.date if m and m.date else lm) or "")[:10], "title": (m.title if m else "") or "", "text": t}); done.add(u)
        if len(buf) >= 50: flush()
    except Exception as e:
        print("ERR", u, str(e)[:80], flush=True)
        if "429" in str(e) or "403" in str(e): time.sleep(120)
    time.sleep(GAP)
if SITE == "drishti":   # walk date pages; shard by day index; newest first
    d = dt.date.today(); k = 0
    while d >= dt.date(2025, 1, 1) and time.time() - T0 < LIMIT:
        if k % N == I:
            for kind in ("news-analysis", "news-editorials"):
                try: h = get(f"https://www.drishtiias.com/current-affairs-news-analysis-editorials/{kind}/{d.strftime('%d-%m-%Y')}")
                except Exception as e: print("ERR date", d, e, flush=True); time.sleep(GAP); continue
                time.sleep(GAP)
                for u in dict.fromkeys(re.findall(r'https://www\.drishtiias\.com/daily-updates/[^"#?\s]+', h)): article(u, d.isoformat())
        d -= dt.timedelta(days=1); k += 1
else:
    for lm, u in URLS:
        if time.time() - T0 > LIMIT: break
        article(u, lm)
flush(); print(f"{SITE} shard {I}/{N} done, {len(done)} articles, {round((time.time()-T0)/60)} min")
