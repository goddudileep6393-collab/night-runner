r"""webfetch.py (12 Dec 2026) - owner: 'make it parallel, use all workers to search the web'. Runs as ONE SHARD of the webfetch.yml matrix
(each shard = its own GitHub runner = its own IP, so Wikipedia limits do not add up). No LLM here.
Input : R2 s2work/gp/queue/<batch>.json  [{reel, queries[], urls[]}]   Shard i of N takes items i, i+N, i+2N ...
Output: R2 s2work/gp/pages/<reel>.json.gz {reel, wiki:[[query,title,text]], web:[[url,site,text]], t} - uploaded as soon as each reel is done;
        reels whose pages already exist are skipped (safe to re-run).  Polite: Wikipedia 1 call/query >= 1 s apart + Retry-After; coaching sites 1.5 s."""
import gzip, html, json, os, re, sys, time, urllib.parse, urllib.request, urllib.error
import boto3
s3 = boto3.client("s3", endpoint_url=os.environ["CF_R2_ENDPOINT"], aws_access_key_id=os.environ["CF_R2_ACCESS_KEY_ID"],
                  aws_secret_access_key=os.environ["CF_R2_SECRET_ACCESS_KEY"], region_name="auto")
B = os.environ["R2_BUCKET"]; BATCH, I, N = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
UA = "EduResearchBot/1.0 (educational fact checking; python-urllib)"
def have(k):
    try: s3.head_object(Bucket=B, Key=k); return True
    except Exception: return False
items = json.loads(s3.get_object(Bucket=B, Key=f"s2work/gp/queue/{BATCH}.json")["Body"].read())[I::N]
LAST = [0.0]
def wiki(q):
    u = "https://en.wikipedia.org/w/api.php?" + urllib.parse.urlencode(dict(action="query", generator="search", gsrsearch=q, gsrlimit=1, prop="extracts", explaintext=1, format="json", formatversion=2, maxlag=5))
    for a in range(6):
        w = 1.0 - (time.time() - LAST[0])
        if w > 0: time.sleep(w)
        LAST[0] = time.time()
        try:
            r = json.loads(urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": UA}), timeout=40).read())
            ps = r.get("query", {}).get("pages", [])
            return [q, ps[0]["title"], (ps[0].get("extract") or "")[:8000]] if ps else [q, None, ""]
        except urllib.error.HTTPError as e:
            if e.code == 429: time.sleep(int(e.headers.get("Retry-After") or 0) or 15 * (a + 1)); continue
            return [q, None, ""]
        except Exception: time.sleep(5)
    return [q, None, ""]
def web(u):
    try: h = urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": UA}), timeout=30).read().decode("utf-8", "ignore")
    except Exception: return [u, u.split("/")[2], ""]
    h = re.sub(r"(?is)<(script|style|nav|header|footer|aside|form)[^>]*>.*?</\1>", " ", h)
    ps = [re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", p))).strip() for p in re.findall(r"(?is)<(?:p|li|h2|h3|td)[^>]*>(.*?)</(?:p|li|h2|h3|td)>", h)]
    return [u, u.split("/")[2], " \n".join(p for p in ps if len(p) > 40)[:8000]]
done = skip = 0; t0 = time.time()
for it in items:
    k = f"s2work/gp/pages/{it['reel'].replace('/', '_')}.json.gz"
    if have(k): skip += 1; continue
    out = {"reel": it["reel"], "wiki": [wiki(q) for q in it["queries"]], "web": [], "t": time.strftime("%Y-%m-%d %H:%M:%S")}
    for u in it.get("urls", [])[:2]: out["web"].append(web(u)); time.sleep(1.5)
    s3.put_object(Bucket=B, Key=k, Body=gzip.compress(json.dumps(out, ensure_ascii=False).encode()))
    done += 1
    if done % 10 == 0: print(f"shard {I}/{N}: {done} done, {skip} skipped, {round(time.time()-t0)} s", flush=True)
print(f"shard {I}/{N} FINISHED: {done} fetched, {skip} skipped, {len(items)} items, {round(time.time()-t0)} s")
