# test_shim.py - checks orch/sitecustomize.py on Linux with the path patterns the laptop code really uses. Prints PASS/FAIL only.
import os, glob, json, shutil, sys
D = os.environ["MB_DATA"]; ok = []; bad = []
def t(name, cond): (ok if cond else bad).append(name)
H = r"E:\mb_builds\eduorbex_reels_v2"; S = H + r"\scripts"
os.makedirs(os.path.join(S, "topic_a"), exist_ok=True)                      # chain/app style
open(S + "\\" + "topic_a" + r"\script.md", "w").write("hello")             # reels_review style
t("open backslash join", os.path.exists(D + "/E/mb_builds/eduorbex_reels_v2/scripts/topic_a/script.md"))
t("exists win", os.path.exists(S + r"\topic_a\script.md"))
t("exists fwd", os.path.exists("E:/mb_builds/eduorbex_reels_v2/scripts/topic_a/script.md"))
t("listdir win", os.listdir(S) == ["topic_a"])
d = os.path.join(S, "topic_a"); open(d + r"\lang4.queued", "w").write("x")
t("join+backslash", os.path.isfile(D + "/E/mb_builds/eduorbex_reels_v2/scripts/topic_a/lang4.queued"))
t("glob win pattern", len(glob.glob(S + r"\*")) == 1 and glob.glob(S + r"\*")[0].endswith("topic_a"))
t("basename win", os.path.basename(S + r"\topic_a\script.md") == "script.md")
t("dirname win", os.path.dirname(r"E:\mb_builds\x\y.md").endswith("/E/mb_builds/x"))
os.makedirs(os.path.dirname(r"E:\mb_builds\shorts_v1\ai_lane\work\s1\a.md"), exist_ok=True)
p = r"E:\mb_builds\shorts_v1\ai_lane\work\s1\a.md"; open(p + ".tmp", "w").write("1"); os.replace(p + ".tmp", p)
t("tmp+replace", open(p).read() == "1" and not os.path.exists(p + ".tmp"))
os.replace(d + r"\lang4.queued", d + r"\lang4.queued.empty"); os.remove(d + r"\lang4.queued.empty")
jr = open(D + "/.journal/deleted.txt").read()
t("journal rename+remove", "lang4.queued" in jr and "lang4.queued.empty" in jr)
t("getsize/getmtime", os.path.getsize(p) == 1 and os.path.getmtime(p) > 0)
q = {"jobs": [{"out_dir": "E:/mb_builds/eduorbex_reels_v2/scripts/topic_a", "out_file": "review1.md"}]}
j = q["jobs"][0]; fp = os.path.join(j["out_dir"], j["out_file"]); open(fp, "w").write("r")
t("queue fwd out_dir", os.path.exists(D + "/E/mb_builds/eduorbex_reels_v2/scripts/topic_a/review1.md"))
shutil.copyfile(fp, d + r"\copy.md"); t("shutil copyfile", os.path.exists(D + "/E/mb_builds/eduorbex_reels_v2/scripts/topic_a/copy.md"))
t("walk win", sum(len(f) for _, _, f in os.walk(S)) >= 3)
t("abspath file", os.path.abspath(__file__).startswith("/"))
t("relative untouched", os.path.join("a", "b") == "a/b")
print("SHIM TEST:", "PASS" if not bad else "FAIL", len(ok), "ok", ("| failed: " + ", ".join(bad)) if bad else "")
sys.exit(1 if bad else 0)
