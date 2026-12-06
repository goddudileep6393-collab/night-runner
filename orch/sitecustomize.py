# sitecustomize.py - GitHub runner ONLY (owner 6 Dec 2026: move the whole orchestrator to the public GitHub repo).
# The laptop code uses Windows paths everywhere (E:\mb_builds\..., d + r"\file.md", queue.json out_dir "E:/..."). Instead of
# rewriting ~4,100 lines, every Python process on the runner imports this file at start (PYTHONPATH) and every path that
# reaches the file system is translated:  "E:\mb_builds\x\y" / "E:/mb_builds/x/y"  ->  "$MB_DATA/E/mb_builds/x/y".
# It also journals deleted / renamed-away files ($MB_DATA/.journal/deleted.txt) so the R2 sync can carry deletions.
# Never installed on the laptop (Windows): it returns at once there.
import os, sys
if os.name != "nt" and os.environ.get("MB_DATA"):
    import builtins, io, glob, posixpath, re, shutil
    _D = os.environ["MB_DATA"].rstrip("/")
    _DRIVE = re.compile(r"^([A-Za-z]):[\\/]")
    _J = os.path.join(_D, ".journal"); os.makedirs(_J, exist_ok=True)
    def _n(p):
        if isinstance(p, os.PathLike): p = os.fspath(p)
        if not isinstance(p, str): return p
        m = _DRIVE.match(p)
        if m: return _D + "/" + m.group(1).upper() + "/" + p[3:].replace("\\", "/")
        if "\\" in p and (p.startswith(_D) or p.startswith("/")): return p.replace("\\", "/")
        return p
    # 6 Dec trial: Python's module loader looks at sys.path entries itself (not via os/open) -> 'E:\...\job' import paths
    # failed (lane: No module named gh_job). This hook maps any Windows-style sys.path entry to its $MB_DATA copy.
    import importlib.machinery as _im
    _FF = _im.FileFinder.path_hook((_im.ExtensionFileLoader, _im.EXTENSION_SUFFIXES), (_im.SourceFileLoader, _im.SOURCE_SUFFIXES),
                                   (_im.SourcelessFileLoader, _im.BYTECODE_SUFFIXES))
    def _win_hook(entry):
        if isinstance(entry, str) and (_DRIVE.match(entry) or ("\\" in entry and entry.startswith(_D))): return _FF(_n(entry))
        raise ImportError("not a Windows path")
    sys.path_hooks.insert(0, _win_hook); sys.path_importer_cache.clear()
    def _journal(p):
        try:
            with builtins._mb_open(os.path.join(_J, "deleted.txt"), "a", encoding="utf-8") as f: f.write(_n(p) + "\n")
        except Exception: pass
    builtins._mb_open = builtins.open
    def _open(file, *a, **k): return builtins._mb_open(_n(file), *a, **k)
    builtins.open = _open; io.open = _open
    def _wrap1(mod, name):
        f = getattr(mod, name, None)
        if f is None: return
        def g(p, *a, **k): return f(_n(p), *a, **k)
        g.__name__ = name; setattr(mod, name, g)
    def _wrap2(mod, name, jr=False):
        f = getattr(mod, name, None)
        if f is None: return
        def g(a1, a2, *a, **k):
            r = f(_n(a1), _n(a2), *a, **k)
            if jr: _journal(a1)
            return r
        g.__name__ = name; setattr(mod, name, g)
    for nm in ("stat", "lstat", "listdir", "scandir", "mkdir", "makedirs", "rmdir", "removedirs", "utime", "chmod", "access",
               "open", "truncate", "readlink"):
        _wrap1(os, nm)
    for nm in ("remove", "unlink"):
        f0 = getattr(os, nm)
        def g(p, *a, _f=f0, **k):
            r = _f(_n(p), *a, **k); _journal(p); return r
        setattr(os, nm, g)
    _wrap2(os, "rename", jr=True); _wrap2(os, "replace", jr=True); _wrap2(os, "link"); _wrap2(os, "symlink")
    _walk = os.walk
    def _w(top, *a, **k): return _walk(_n(top), *a, **k)
    os.walk = _w
    for nm in ("exists", "isfile", "isdir", "islink", "getsize", "getmtime", "getatime", "getctime", "realpath", "abspath",
               "dirname", "basename", "split", "splitext", "normpath", "isabs", "lexists", "expanduser"):
        _wrap1(posixpath, nm)
    _join = posixpath.join
    def _j(a, *p): return _n(_join(_n(a), *[_n(x) if isinstance(x, str) and _DRIVE.match(x) else x for x in p]))
    posixpath.join = _j
    _g, _ig = glob.glob, glob.iglob
    glob.glob = lambda pat, *a, **k: _g(_n(pat), *a, **k)
    glob.iglob = lambda pat, *a, **k: _ig(_n(pat), *a, **k)
    for nm in ("copyfile", "copy", "copy2", "move", "copytree"):
        _wrap2(shutil, nm, jr=(nm == "move"))
    _wrap1(shutil, "rmtree"); _wrap1(shutil, "disk_usage")
    # keys: gh_job reads the laptop .env when it exists; here it falls back to the environment (repo secrets)
    os.environ.setdefault("MB_ENV_FILE", "/nonexistent")
    # TRIAL (shadow) mode: ORCH_DRY=1 -> everything READS R2/GitHub as usual, but no write reaches R2 and no
    # POST/PUT/PATCH/DELETE reaches GitHub (no Meta jobs, no worker starts, no lock changes). Local files only.
    if os.environ.get("ORCH_DRY") == "1":
        _WRITE_OPS = {"PutObject", "DeleteObject", "DeleteObjects", "CopyObject", "CreateMultipartUpload", "UploadPart",
                      "CompleteMultipartUpload", "AbortMultipartUpload", "PutObjectAcl"}
        try:
            import botocore.client as _bc
            _call = _bc.BaseClient._make_api_call
            def _dry_call(self, op, params, _c=_call):
                if op in _WRITE_OPS:
                    _journal("/DRY-R2-" + op + "/" + str(params.get("Key", "")))
                    return {"ETag": '"dry"', "ResponseMetadata": {"HTTPStatusCode": 200}}
                return _c(self, op, params)
            _bc.BaseClient._make_api_call = _dry_call
        except Exception: pass
        import urllib.request as _ur
        _uo = _ur.urlopen
        def _dry_urlopen(req, *a, **k):
            m = req.get_method() if hasattr(req, "get_method") else "GET"
            url = req.full_url if hasattr(req, "full_url") else str(req)
            if m != "GET" and "api.github.com" in url:
                _journal("/DRY-GH-" + m + "/" + url.split("api.github.com", 1)[1][:80])
                class _R(io.BytesIO):
                    status = 204
                    def __enter__(self): return self
                    def __exit__(self, *e): return False
                return _R(b"")
            return _uo(req, *a, **k)
        _ur.urlopen = _dry_urlopen
