"""
optional web UI for the crawler.

every button runs the real CLI (python src/crawler/crawler.py <command> ...) as a subprocess,
so the UI can't do anything the CLI can't. the page shows the exact command and its output.

start:
    python src/crawler/crawler.py ui              # opens http://127.0.0.1:8765
    python src/crawler/crawler.py ui --port 9000 --no-browser
"""

import json
import shlex
import subprocess
import sys
import threading
import time
import uuid
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
CRAWLER = HERE / "crawler.py"
ALLOWED = {"crawl", "show", "set", "approve", "add", "remove", "commit", "discard", "runs", "export", "sample"}
JOBS = {}  # job id -> dict (in memory, gone when the server stops)
STATE = {"config": str(ROOT / "config.toml")}


# ------------------------------------------------------------------ running the CLI

def cli(args):
    return [sys.executable, "-u", str(CRAWLER), "--config", STATE["config"], *args]


def pretty(args):
    return "python src/crawler/crawler.py " + " ".join(shlex.quote(a) for a in args)


def run_json(args):
    """quick read-only commands (show/runs --json) -> parsed json"""
    r = subprocess.run(cli(args), cwd=ROOT, capture_output=True, text=True, timeout=60)
    if r.returncode != 0:
        raise RuntimeError((r.stderr or r.stdout).strip()[-600:])
    return json.loads(r.stdout)


def check(args):
    if not args or not isinstance(args, list) or args[0] not in ALLOWED or not all(isinstance(a, str) for a in args):
        raise ValueError(f"command not allowed: {args[:1] if isinstance(args, list) else args}")


def start_job(batch):
    """run one or more CLI commands one after another in the background. stops at the first failure"""
    for args in batch:
        check(args)
    job = dict(id=uuid.uuid4().hex[:8], args=batch, cmd=" && ".join(pretty(a) for a in batch), lines=[],
               status="running", exit_code=None, started=time.time(), ended=None)

    def work():
        code = 0
        for args in batch:
            if len(batch) > 1:
                job["lines"].append("$ " + pretty(args))
            proc = subprocess.Popen(cli(args), cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    text=True, bufsize=1)
            for line in proc.stdout:
                job["lines"].append(line.rstrip("\n"))
            code = proc.wait()
            if code != 0:
                break
        job["exit_code"] = code
        job["status"] = "done" if code == 0 else "failed"
        job["ended"] = time.time()

    threading.Thread(target=work, daemon=True).start()
    JOBS[job["id"]] = job
    return job


# ------------------------------------------------------------------ small helpers (not crawler commands)

def health():
    sys.path.insert(0, str(HERE))
    from crawler import list_models, llm_settings, load_config
    cfg = load_config(STATE["config"])
    out = {}
    try:
        run_json(["show", "--json"])
        out["db"] = {"ok": True, "detail": cfg["metadata"]["url"].rsplit("@", 1)[-1]}
    except Exception as e:  # noqa: BLE001
        out["db"] = {"ok": False, "detail": str(e)[-200:]}
    try:
        s = llm_settings(cfg, "schema_mapping")
    except SystemExit as e:  # e.g. provider needs an API key that isn't set
        out["llm"] = {"ok": False, "detail": str(e)}
        out["defaults"] = {k: cfg["crawler"][k] for k in ["depth", "batch_size"]} | {"model": "?"}
        return out
    try:
        models = list_models(s)
        out["llm"] = {"ok": s["model"] in models, "detail": f"{s['provider']}: {s['model']}" if s["model"] in models
                      else f"{s['provider']}: {s['model']} not available (has: {', '.join(models[:8]) or 'none'})"}
    except Exception:  # noqa: BLE001
        out["llm"] = {"ok": False, "detail": f"{s['provider']} not reachable at {s['base_url']}"}
    out["defaults"] = {k: cfg["crawler"][k] for k in ["depth", "batch_size"]} | {"model": s["model"]}
    return out


def folders():
    """folders that contain data files, to pick from in the crawl form"""
    found = []
    for base in ["synthetic_data"]:
        for d in sorted((ROOT / base).glob("*")):
            if d.is_dir() and not d.name.startswith("_") and (any(d.glob("*.jsonl")) or any(d.glob("*.csv"))):
                found.append(str(d.relative_to(ROOT)))
    return found


# ------------------------------------------------------------------ http

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def send(self, code, body, ctype="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body, default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        u = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        try:
            if u.path == "/":
                return self.send(200, (HERE / "static" / "index.html").read_bytes(), "text/html; charset=utf-8")
            if u.path == "/api/health":
                return self.send(200, health())
            if u.path == "/api/folders":
                return self.send(200, folders())
            if u.path == "/api/overview":
                return self.send(200, run_json(["show", "--json"]))
            if u.path == "/api/dataset":
                return self.send(200, run_json(["show", q["name"], "--json"] + (["--staged"] if q.get("staged") else [])))
            if u.path == "/api/sample":
                args = ["sample", q["dataset"], q["provider"], q["column"], "-n", str(int(q.get("n", 20))), "--json"]
                return self.send(200, run_json(args + (["--staged"] if q.get("staged") else [])) | {"cmd": pretty(args[:-1])})
            if u.path == "/api/runs":
                return self.send(200, run_json(["runs", "--json"] + ([q["dataset"]] if q.get("dataset") else [])))
            if u.path == "/api/jobs":
                return self.send(200, [{k: j[k] for k in ["id", "cmd", "status", "started"]}
                                       for j in sorted(JOBS.values(), key=lambda j: -j["started"])][:20])
            if u.path.startswith("/api/jobs/"):
                job = JOBS.get(u.path.rsplit("/", 1)[-1])
                if not job:
                    return self.send(404, {"error": "no such job"})
                off = int(q.get("offset", 0))
                return self.send(200, {k: job[k] for k in ["id", "cmd", "status", "exit_code"]} |
                                 {"lines": job["lines"][off:], "next": len(job["lines"])})
            self.send(404, {"error": "not found"})
        except Exception as e:  # noqa: BLE001
            self.send(500, {"error": str(e)})

    def do_POST(self):
        if urlparse(self.path).path != "/api/jobs":
            return self.send(404, {"error": "not found"})
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
            job = start_job(body["batch"] if "batch" in body else [body.get("args", [])])
            self.send(200, {"id": job["id"], "cmd": job["cmd"]})
        except Exception as e:  # noqa: BLE001
            self.send(400, {"error": str(e)})


def serve(port=8765, open_browser=True, config=None):
    if config:
        STATE["config"] = str(Path(config).resolve())
    httpd = ThreadingHTTPServer(("127.0.0.1", port), Handler)  # localhost only
    url = f"http://127.0.0.1:{port}"
    print(f"crawler UI running at {url}  (ctrl+c to stop)")
    if open_browser:
        threading.Timer(0.5, lambda: webbrowser.open(url)).start()
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nbye")


if __name__ == "__main__":
    serve()
