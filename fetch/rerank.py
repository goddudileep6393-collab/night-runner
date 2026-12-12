r"""rerank.py (12 Dec 2026) - one shard of rerank.yml. For each fact: pick the 3 paragraphs of its fetched pages that best match it
(BAAI/bge-reranker-v2-m3, Apache-2.0), then score "does this paragraph support the fact?" (lytang/MiniCheck-Flan-T5-Large, MIT). CPU only.
Input : R2 s2work/gp/rerank_in/<batch>.json [{id, page_key, fact, queries}]   Shard i of N takes items i, i+N, ...
Output: R2 s2work/gp/rerank_out/<batch>_<i>.json [{id, top:[{p, rr, sup}]}]"""
import gzip, json, os, re, sys, time
import boto3, torch
from transformers import AutoTokenizer, AutoModelForSequenceClassification, AutoModelForSeq2SeqLM
s3 = boto3.client("s3", endpoint_url=os.environ["CF_R2_ENDPOINT"], aws_access_key_id=os.environ["CF_R2_ACCESS_KEY_ID"],
                  aws_secret_access_key=os.environ["CF_R2_SECRET_ACCESS_KEY"], region_name="auto")
B = os.environ["R2_BUCKET"]; BATCH, I, N = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]); T0 = time.time()
torch.set_num_threads(os.cpu_count() or 4)
items = json.loads(s3.get_object(Bucket=B, Key=f"s2work/gp/rerank_in/{BATCH}.json")["Body"].read())[I::N]
STOP = set("the a an of in on at to for and or is are was were be by with from that this it its as into about which who what when how than then also only".split())
def words(t): return {w for w in re.findall(r"[a-z0-9]+", t.lower()) if w not in STOP and len(w) > 2}
def paras(key):
    try: d = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key=key)["Body"].read()))
    except Exception: return []
    out = []
    for g in ("official", "wiki", "web"):
        for x in d.get(g, []):
            for p in re.split(r"\n\s*\n|\n(?==)|\n", x[-1] or ""):
                p = re.sub(r"\s+", " ", p).strip()
                if len(p) > 60: out.append(p[:1200])
    return list(dict.fromkeys(out))
rt = AutoTokenizer.from_pretrained("BAAI/bge-reranker-v2-m3"); rm = AutoModelForSequenceClassification.from_pretrained("BAAI/bge-reranker-v2-m3").eval()
mt = AutoTokenizer.from_pretrained("lytang/MiniCheck-Flan-T5-Large"); mm = AutoModelForSeq2SeqLM.from_pretrained("lytang/MiniCheck-Flan-T5-Large").eval()
i0, i1 = mt("0").input_ids[0], mt("1").input_ids[0]
def support(pairs):
    b = mt([f"premise: {p} hypothesis: {c}" for p, c in pairs], padding=True, truncation=True, max_length=1024, return_tensors="pt")
    with torch.no_grad(): lg = mm(**b, decoder_input_ids=torch.zeros((len(pairs), 1), dtype=torch.long)).logits[:, 0, :]
    return torch.softmax(lg[:, [i0, i1]].float(), -1)[:, 1].tolist()
print("sanity", support([("The Taj Mahal is in Agra, built by Shah Jahan.", "The Taj Mahal is in Agra."), ("The Taj Mahal is in Agra, built by Shah Jahan.", "The Taj Mahal is in Delhi.")]), flush=True)
R = []
for n, it in enumerate(items):
    ps = paras(it["page_key"]); kw = words(it["fact"] + " " + " ".join(it.get("queries", [])))
    ps = sorted(ps, key=lambda p: -len(kw & words(p)))[:120]        # cheap pre-filter, then the reranker decides
    sc = []
    for j in range(0, len(ps), 16):
        b = rt([[it["fact"], p] for p in ps[j:j+16]], padding=True, truncation=True, max_length=512, return_tensors="pt")
        with torch.no_grad(): sc += rm(**b).logits[:, 0].float().tolist()
    top = sorted(range(len(sc)), key=lambda k: -sc[k])[:3]
    sup = support([(ps[k], it["fact"]) for k in top]) if top else []
    R.append({"id": it["id"], "top": [{"p": ps[k], "rr": round(sc[k], 2), "sup": round(s, 3)} for k, s in zip(top, sup)]})
    if n % 10 == 0: print(f"shard {I}/{N}: {n+1}/{len(items)} {round(time.time()-T0)} s", flush=True)
s3.put_object(Bucket=B, Key=f"s2work/gp/rerank_out/{BATCH}_{I}.json", Body=json.dumps(R, ensure_ascii=False).encode())
print(f"shard {I}/{N} FINISHED {len(R)} facts {round(time.time()-T0)} s")
