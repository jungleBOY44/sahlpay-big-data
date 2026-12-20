"""SahlPay - tableau de bord conformité (lecture seule de la couche Gold dans MinIO).
Lancement (depuis la racine du dépôt, conteneurs démarrés) : python tableau_de_bord/server.py  ->  http://localhost:8501
Dépendance : pip install pyarrow
"""
import ast, json, os, re, sys, threading, time, datetime as dt
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
import pyarrow.fs as fs, pyarrow.parquet as pq, pyarrow.dataset as ds

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "..", "results")
PORT = 8501
s3 = fs.S3FileSystem(access_key="minioadmin", secret_key="minioadmin123",
                     endpoint_override="http://localhost:9000", region="us-east-1", scheme="http")
cache = {}          # chemin -> liste de lignes
state = {"data": None, "err": None}
pool = ThreadPoolExecutor(16)


def iso(v):
    return v.isoformat(timespec="seconds") if isinstance(v, (dt.datetime, dt.date)) else v


def read_files(paths, cols=None):
    new = [p for p in paths if p not in cache]
    def rd(p):
        try:
            return p, pq.read_table(p, filesystem=s3, columns=cols).to_pylist()
        except Exception:
            return p, None
    for p, rows in pool.map(rd, new):
        if rows is not None:
            cache[p] = rows
    out = []
    for p in paths:
        out.extend(cache.get(p, []))
    return out


def parquet_dir(d):
    return [i.path for i in s3.get_file_info(fs.FileSelector(d, recursive=True))
            if i.path.endswith(".parquet") and "/_" not in i.path[len(d):]]


def delta_files(d):
    """Fichiers actifs d'une table Delta : dernier checkpoint + journaux JSON suivants."""
    log = d + "/_delta_log"
    names = sorted(i.base_name for i in s3.get_file_info(fs.FileSelector(log)))
    cps = [n for n in names if n.endswith(".checkpoint.parquet")]
    active, start = set(), -1
    if cps:
        cp = cps[-1]; start = int(cp.split(".")[0])
        t = pq.read_table(f"{log}/{cp}", filesystem=s3, columns=["add", "remove"]).to_pylist()
        for r in t:
            if r["add"]: active.add(r["add"]["path"])
    for n in names:
        if n.endswith(".json") and int(n.split(".")[0]) > start:
            with s3.open_input_stream(f"{log}/{n}") as f:
                for line in f.read().decode().splitlines():
                    a = json.loads(line)
                    if "add" in a: active.add(a["add"]["path"])
                    if "remove" in a: active.discard(a["remove"]["path"])
    versions = [int(n.split(".")[0]) for n in names if n.endswith(".json")]
    return [f"{d}/{p}" for p in sorted(active)], (max(versions) if versions else None)


def tail_progress():
    """Dernière ligne [progress] de chaque requête dans le log du pipeline."""
    q = {}
    try:
        with open(os.path.join(RESULTS, "demo_pipeline.log"), encoding="utf-8", errors="replace") as f:
            f.seek(0, 2); size = f.tell(); f.seek(max(0, size - 400_000))
            for line in f:
                m = re.match(r"\[progress\]\s+(\S+)\s+batch=(\d+)\s+rows=(\d+)\s+proc/s=\s*([\d.]+)\s+latence_batch_ms=(\d+)\s+watermark=(\S+)", line)
                if m:
                    q[m[1]] = dict(batch=int(m[2]), rows=int(m[3]), proc_s=float(m[4]), latency_ms=int(m[5]), watermark=m[6])
    except FileNotFoundError:
        pass
    prod = None
    try:
        with open(os.path.join(RESULTS, "demo_producer.log"), encoding="utf-8", errors="replace") as f:
            last = [l for l in f.read().splitlines() if "événements envoyés" in l][-1:]
        if last:
            m = re.match(r"\[(.*?)\]\s+(\d+) événements envoyés \| (.*)", last[0])
            prod = dict(at=m[1], sent=int(m[2]), detail=ast.literal_eval(m[3]))
    except (FileNotFoundError, IndexError, AttributeError, SyntaxError):
        pass
    return q, prod


def refresh():
    files, version = delta_files("lake/gold/kpi_city_10min")
    kpi = read_files(files)
    sliding = read_files(parquet_dir("lake/gold/reject_rate_sliding"))
    sessions = read_files(parquet_dir("lake/gold/device_sessions"),
                          ["device_id", "session_start", "duree_session_s", "nb_transactions", "nb_wallets"])
    anomalies = ds.dataset("lake/gold/graph_analysis", filesystem=s3, format="parquet", partitioning="hive").to_table().to_pylist()

    by_city = {}
    for r in kpi:
        c = by_city.setdefault(r["city"], dict(city=r["city"], events=0, completed=0, rejected=0, amount=0.0))
        c["events"] += r["nb_events"]; c["completed"] += r["nb_completed"] or 0
        c["rejected"] += r["nb_rejected"] or 0; c["amount"] += r["montant_total_mad"] or 0
    windows = {}
    for r in kpi:
        w = windows.setdefault(r["window_start"], dict(t=iso(r["window_start"]), events=0, amount=0.0, rejected=0))
        w["events"] += r["nb_events"]; w["amount"] += r["montant_total_mad"] or 0; w["rejected"] += r["nb_rejected"] or 0
    timeline = [windows[k] for k in sorted(windows)][-48:]

    last_ws = max((r["window_start"] for r in sliding), default=None)
    reject_last = sorted([dict(city=r["city"], rate=r["reject_rate"], rejected=r["nb_rejected"], total=r["nb_finalized"])
                          for r in sliding if r["window_start"] == last_ws], key=lambda x: -(x["rate"] or 0))
    top_dev = {}
    for r in sessions:
        d = top_dev.get(r["device_id"])
        if d is None or r["nb_wallets"] > d["nb_wallets"]:
            top_dev[r["device_id"]] = dict(device=r["device_id"], nb_wallets=r["nb_wallets"], nb_tx=r["nb_transactions"],
                                           duree_s=r["duree_session_s"], start=iso(r["session_start"]))
    top_dev = sorted(top_dev.values(), key=lambda x: (-x["nb_wallets"], -x["nb_tx"]))[:8]
    for a in anomalies:
        a["detected_at"] = iso(a["detected_at"]); a["related_entities"] = (a.get("related_entities") or [])[:30]
    queries, producer = tail_progress()
    state["data"] = dict(
        generated_at=dt.datetime.now().isoformat(timespec="seconds"),
        delta_version=version, kpi_rows=len(kpi), sliding_rows=len(sliding), session_rows=len(sessions),
        cities=sorted(by_city.values(), key=lambda x: -x["amount"]), timeline=timeline,
        reject_window=iso(last_ws), reject=reject_last, devices=top_dev, anomalies=anomalies,
        queries=queries, producer=producer)
    state["err"] = None


def loop():
    while True:
        t0 = time.time()
        try:
            refresh()
            print(f"[dash] rafraîchi en {time.time()-t0:.1f}s · kpi={state['data']['kpi_rows']} sessions={state['data']['session_rows']}", flush=True)
        except Exception as e:
            state["err"] = repr(e); print("[dash] erreur", e, flush=True)
        time.sleep(10)


class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        if self.path.startswith("/api/data"):
            body = json.dumps(state["data"] or {"loading": True, "err": state["err"]}, default=str).encode()
            ctype = "application/json"
        else:
            body = open(os.path.join(HERE, "dashboard.html"), "rb").read(); ctype = "text/html; charset=utf-8"
        self.send_response(200); self.send_header("Content-Type", ctype); self.send_header("Cache-Control", "no-store")
        self.end_headers(); self.wfile.write(body)


if __name__ == "__main__":
    threading.Thread(target=loop, daemon=True).start()
    print(f"[dash] http://localhost:{PORT}", flush=True)
    ThreadingHTTPServer(("127.0.0.1", PORT), H).serve_forever()
