"""
PARTE 2 — Filipe de Carvalho Godoy (Tolerância a Falhas, E7, E8 e E9)
Infraestrutura comum dos experimentos de falha:

- LocalCluster: sobe 1 controlador + N storage nodes como processos locais (uvicorn),
  cada um com 2 discos (pastas), e permite injetar falhas: crash (kill), pausa
  (SIGSTOP, simula partição/nó travado), falha de disco (pasta some), corrupção de bloco
  e queda/reinício do controlador. Também lê os logs JSON (RF12) e o SQLite de metadados
  (somente leitura) para medir com precisão quando a replicação foi restaurada.
- DFSClient: cliente in-process que segue exatamente o protocolo de client/cli.py
  (allocate -> PUT nos nós -> complete; metadata -> GET com verificação de hash,
  fallback para outra réplica e report-corruption). Evita o custo de iniciar um
  processo Python por operação, que distorceria as latências.
- Estatística: média, desvio, IC 95% (t-Student) e percentis.
"""
import hashlib
import json
import math
import os
import platform
import random
import shutil
import signal
import socket
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Optional

import httpx
import yaml

REPO = Path(__file__).resolve().parent.parent
RESULTS_ROOT = REPO / "experiments" / "part2_results" / "p2_fault_tolerance"
LIVE_STATES = ("VIVO", "SUSPEITO")


# ---------------------------------------------------------------------------
# Estatística
# ---------------------------------------------------------------------------
_T95 = {2: 12.706, 3: 4.303, 4: 3.182, 5: 2.776, 6: 2.571, 7: 2.447, 8: 2.365, 9: 2.306,
        10: 2.262, 11: 2.228, 12: 2.201, 13: 2.179, 14: 2.160, 15: 2.145, 20: 2.093, 30: 2.045}


def t95(n: int) -> float:
    if n in _T95:
        return _T95[n]
    keys = sorted(k for k in _T95 if k <= n)
    return _T95[keys[-1]] if n < 30 else 1.96


def mean_ci95(samples: Iterable[float]) -> Dict[str, float]:
    """Média, desvio padrão e meia-largura do IC 95% (t-Student, n-1 graus de liberdade)."""
    xs = [float(x) for x in samples if x is not None and not (isinstance(x, float) and math.isnan(x))]
    n = len(xs)
    if n == 0:
        return {"mean": None, "stdev": None, "ci95": None, "min": None, "max": None, "n": 0}
    avg = statistics.mean(xs)
    sd = statistics.stdev(xs) if n > 1 else 0.0
    ci = t95(n) * sd / math.sqrt(n) if n > 1 else 0.0
    return {"mean": round(avg, 4), "stdev": round(sd, 4), "ci95": round(ci, 4),
            "min": round(min(xs), 4), "max": round(max(xs), 4), "n": n}


def percentile(xs: List[float], p: float) -> Optional[float]:
    if not xs:
        return None
    s = sorted(xs)
    k = (len(s) - 1) * p / 100.0
    lo, hi = math.floor(k), math.ceil(k)
    return s[lo] if lo == hi else s[lo] + (s[hi] - s[lo]) * (k - lo)


def fmt_ci(stat: Dict[str, float], unit: str = "", digits: int = 2) -> str:
    if not stat or stat.get("mean") is None:
        return "—"
    return f"{stat['mean']:.{digits}f} ± {stat['ci95']:.{digits}f}{unit} (n={stat['n']})"


# ---------------------------------------------------------------------------
# Utilidades
# ---------------------------------------------------------------------------
def now() -> float:
    return time.time()


def iso_to_epoch(ts: str) -> float:
    return datetime.fromisoformat(ts).timestamp()


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def free_port_base(count: int) -> int:
    for base in range(23000, 33000, 20):
        socks = []
        try:
            for port in range(base, base + count):
                s = socket.socket()
                socks.append(s)
                s.bind(("127.0.0.1", port))
            return base
        except OSError:
            continue
        finally:
            for s in socks:
                s.close()
    raise RuntimeError("Sem portas livres para o cluster de teste.")


def wait_until(check, timeout: float, interval: float = 0.25, desc: str = ""):
    deadline = time.monotonic() + timeout
    last_exc = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except Exception as exc:  # noqa: BLE001 - polling tolerante
            last_exc = exc
        time.sleep(interval)
    raise TimeoutError(f"Tempo esgotado ({timeout:.0f}s): {desc} {last_exc or ''}".strip())


def git_info() -> Dict[str, str]:
    def run(*args):
        try:
            return subprocess.run(["git", *args], cwd=REPO, capture_output=True, text=True, timeout=10).stdout.strip()
        except Exception:  # noqa: BLE001
            return ""
    return {"commit": run("rev-parse", "HEAD"), "describe": run("describe", "--tags", "--always", "--dirty"),
            "branch": run("rev-parse", "--abbrev-ref", "HEAD")}


def environment_info() -> Dict:
    mem_gb = None
    try:
        import psutil  # type: ignore
        mem_gb = round(psutil.virtual_memory().total / 1e9, 2)
    except Exception:  # noqa: BLE001
        try:
            with open("/proc/meminfo") as f:
                mem_gb = round(int(f.readline().split()[1]) / 1e6, 2)
        except Exception:  # noqa: BLE001
            pass
    return {
        "date_utc": datetime.now(timezone.utc).isoformat(),
        "platform": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor(),
        "cpu_count": os.cpu_count(),
        "memory_gb": mem_gb,
        "python": sys.version.split()[0],
        "httpx": httpx.__version__,
        "git": git_info(),
        "deployment": "1 controlador + N storage nodes como processos locais na MESMA máquina física "
                      "(rede = loopback; discos = pastas no mesmo disco físico)",
    }


# ---------------------------------------------------------------------------
# Cluster local com injeção de falhas
# ---------------------------------------------------------------------------
class LocalCluster:
    def __init__(self, run_dir: Path, n_nodes: int = 5, cfg_overrides: Optional[Dict] = None,
                 disk_capacity_bytes: int = 50 * 1024 ** 3, max_nodes: Optional[int] = None):
        self.run_dir = Path(run_dir)
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self.data_dir = Path(tempfile.mkdtemp(prefix="dfs_p2_"))
        self.n_nodes = n_nodes
        self.disk_capacity = disk_capacity_bytes
        self.base = free_port_base((max_nodes or n_nodes) + 2)
        self.procs: Dict[str, subprocess.Popen] = {}
        self.paused: set = set()

        cfg = yaml.safe_load((REPO / "config.yaml").read_text(encoding="utf-8")) or {}
        for key, value in (cfg_overrides or {}).items():
            if isinstance(value, dict):
                cfg.setdefault(key, {}).update(value)
            else:
                cfg[key] = value
        self.cfg = cfg
        self.cfg_path = self.run_dir / "config.yaml"
        self.cfg_path.write_text(yaml.safe_dump(cfg, allow_unicode=True), encoding="utf-8")
        self.db_path = self.data_dir / "metadata.db"
        self.base_env = dict(os.environ, PYTHONPATH=str(REPO), DFS_CONFIG_PATH=str(self.cfg_path),
                             CONTROLLER_DB_PATH=str(self.db_path), PYTHONIOENCODING="utf-8")

    # -- endereços ---------------------------------------------------------
    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.base}"

    def node_url(self, i: int) -> str:
        return f"http://127.0.0.1:{self.base + i}"

    def disk_path(self, i: int, disk: str) -> Path:
        return self.data_dir / f"node{i}_{disk}"

    @property
    def replication_factor(self) -> int:
        return int(self.cfg.get("replication_factor", 3))

    # -- processos ---------------------------------------------------------
    def _spawn(self, name: str, module: str, port: int, extra_env: Dict[str, str]):
        log = open(self.run_dir / f"{name}.log", "a", encoding="utf-8")
        self.procs[name] = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", module, "--host", "127.0.0.1", "--port", str(port),
             "--log-level", "warning"],
            cwd=str(REPO), env=dict(self.base_env, **extra_env), stdout=log, stderr=log)

    def start_controller(self):
        self._spawn("controller", "controller.main:app", self.base, {})
        wait_until(lambda: httpx.get(f"{self.url}/cluster/status", timeout=2).status_code == 200,
                   30, desc="controlador respondendo")

    def start_node(self, i: int):
        env = {
            "NODE_ID": f"node{i}", "HOST_ID": f"machine-{i}",
            "NODE_URL": self.node_url(i), "NODE_PUBLIC_URL": self.node_url(i),
            "CONTROLLER_URL": self.url,
            "DISKS": f"disk1:{self.disk_path(i, 'disk1')},disk2:{self.disk_path(i, 'disk2')}",
            "SIMULATED_DISK_CAPACITY_BYTES": str(self.disk_capacity),
        }
        self._spawn(f"node{i}", "storage_node.main:app", self.base + i, env)

    def start(self, timeout: float = 60):
        self.start_controller()
        for i in range(1, self.n_nodes + 1):
            self.start_node(i)
        self.wait_nodes_alive(self.n_nodes, timeout)
        return self

    def wait_nodes_alive(self, count: int, timeout: float = 60):
        wait_until(lambda: self.status()["nodes_by_state"].get("VIVO", 0) >= count, timeout,
                   desc=f"{count} nós VIVO")

    def kill(self, name: str):
        """Crash abrupto (SIGKILL / TerminateProcess): sem desligamento gracioso."""
        p = self.procs.get(name)
        if p and p.poll() is None:
            if name in self.paused:
                self.resume(name)
            p.kill()
            p.wait(timeout=10)

    def kill_node(self, i: int):
        self.kill(f"node{i}")

    def pause(self, name: str) -> bool:
        if not hasattr(signal, "SIGSTOP"):
            return False
        os.kill(self.procs[name].pid, signal.SIGSTOP)
        self.paused.add(name)
        return True

    def resume(self, name: str):
        if name in self.paused:
            os.kill(self.procs[name].pid, signal.SIGCONT)
            self.paused.discard(name)

    def fail_disk(self, i: int, disk: str) -> Path:
        """Simula um disco que deixa de responder: a pasta desaparece."""
        src = self.disk_path(i, disk)
        dst = src.with_name(src.name + "_FAILED")
        for _ in range(20):
            try:
                src.rename(dst)
                return dst
            except OSError:
                time.sleep(0.1)  # Windows: arquivo aberto pelo scrubbing
        raise RuntimeError(f"Não foi possível simular falha do disco {src}")

    def chunk_files(self, i: int) -> List[Path]:
        out = []
        for d in ("disk1", "disk2"):
            p = self.disk_path(i, d)
            if p.is_dir():
                out += list(p.glob("*.chunk"))
        return out

    def shutdown(self, keep_data: bool = False):
        for name in list(self.procs):
            try:
                self.kill(name)
            except Exception:  # noqa: BLE001
                pass
        if not keep_data:
            shutil.rmtree(self.data_dir, ignore_errors=True)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.shutdown()

    # -- observação --------------------------------------------------------
    def status(self) -> Dict:
        return httpx.get(f"{self.url}/cluster/status", timeout=5).json()

    def events(self, name: Optional[str] = None, source: str = "controller") -> List[Dict]:
        path = self.run_dir / f"{source}.log"
        out = []
        if not path.exists():
            return out
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                if not line.startswith("{"):
                    continue
                try:
                    ev = json.loads(line)
                except ValueError:
                    continue
                if name and ev.get("event") != name:
                    continue
                ev["_t"] = iso_to_epoch(ev["timestamp"])
                out.append(ev)
        return out

    def first_event(self, name: str, after: float, source: str = "controller", **match) -> Optional[Dict]:
        for ev in self.events(name, source):
            if ev["_t"] >= after and all(ev.get(k) == v for k, v in match.items()):
                return ev
        return None

    def _db(self) -> sqlite3.Connection:
        conn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True, timeout=10)
        conn.row_factory = sqlite3.Row
        return conn

    def chunks_on_node(self, node_id: str) -> List[str]:
        conn = self._db()
        try:
            return [r[0] for r in conn.execute(
                "SELECT DISTINCT chunk_id FROM chunk_replicas WHERE node_id=? AND status='ACTIVE'", (node_id,))]
        finally:
            conn.close()

    def chunks_on_disk(self, node_id: str, disk_id: str) -> List[str]:
        conn = self._db()
        try:
            return [r[0] for r in conn.execute(
                "SELECT chunk_id FROM chunk_replicas WHERE node_id=? AND disk_id=? AND status='ACTIVE'",
                (node_id, disk_id))]
        finally:
            conn.close()

    def query(self, sql: str, params=()) -> List[Dict]:
        conn = self._db()
        try:
            return [dict(r) for r in conn.execute(sql, params)]
        finally:
            conn.close()

    def chunk_bytes(self, chunk_ids: List[str]) -> int:
        conn = self._db()
        try:
            return conn.execute("SELECT COALESCE(SUM(size),0) FROM chunks WHERE chunk_id IN (SELECT value FROM json_each(?))",
                                (json.dumps(chunk_ids),)).fetchone()[0]
        finally:
            conn.close()

    def live_counts(self, chunk_ids: List[str], exclude_nodes: Iterable[str] = (),
                    exclude_disks: Iterable[str] = ()) -> Dict[str, int]:
        """Réplicas ATIVAS realmente vivas por chunk (exclui nós e discos 'node/disk' sabidamente falhos)."""
        conn = self._db()
        try:
            rows = conn.execute(
                """
                SELECT j.value AS chunk_id,
                       COALESCE(SUM(CASE WHEN r.status='ACTIVE' AND n.state IN ('VIVO','SUSPEITO')
                                          AND r.node_id NOT IN (SELECT value FROM json_each(?))
                                          AND (r.node_id || '/' || r.disk_id) NOT IN (SELECT value FROM json_each(?))
                                         THEN 1 ELSE 0 END), 0) AS live
                FROM json_each(?) j
                LEFT JOIN chunk_replicas r ON r.chunk_id = j.value
                LEFT JOIN storage_nodes n ON n.node_id = r.node_id
                GROUP BY j.value
                """,
                (json.dumps(list(exclude_nodes)), json.dumps(list(exclude_disks)), json.dumps(chunk_ids)),
            ).fetchall()
            return {r["chunk_id"]: r["live"] for r in rows}
        finally:
            conn.close()

    def wait_fully_replicated(self, timeout: float = 600, interval: float = 0.5):
        """Espera todos os arquivos publicados ficarem INTEGRO com N réplicas (estado inicial dos testes)."""
        n = self.replication_factor

        def ok():
            st = self.status()
            files = {f["state"]: f["count"] for f in st["files_by_state"]}
            bad = sum(v for k, v in files.items() if k != "INTEGRO")
            rep = st.get("replicas", {})
            return bad == 0 and (rep.get("min_live_replicas") or n) >= n and st["ongoing_replications"] == 0
        return wait_until(ok, timeout, interval, desc="todos os arquivos INTEGRO")


class RecoveryMonitor(threading.Thread):
    """
    Amostra, a cada `interval`, o estado dos chunks afetados por uma falha:
    réplicas realmente vivas (excluindo o nó/disco falho) e a visão do controlador.
    Fornece a série temporal da janela de vulnerabilidade.
    """

    def __init__(self, cluster: LocalCluster, affected: List[str], failed_nodes: Iterable[str],
                 t_fail: float, interval: float = 0.25, failed_disks: Iterable[str] = ()):
        super().__init__(daemon=True)
        self.cluster, self.affected, self.failed = cluster, affected, list(failed_nodes)
        self.failed_disks = list(failed_disks)
        self.t_fail, self.interval = t_fail, interval
        self.samples: List[Dict] = []
        self.t_recovered: Optional[float] = None
        self._halt = threading.Event()

    def run(self):
        n = self.cluster.replication_factor
        while not self._halt.is_set():
            t = now()
            try:
                real = self.cluster.live_counts(self.affected, self.failed, self.failed_disks)
                view = self.cluster.live_counts(self.affected)
                st = self.cluster.status()
                vals = list(real.values()) or [n]
                sample = {
                    "t": round(t - self.t_fail, 3),
                    "min_live_real": min(vals),
                    "under_replicated_real": sum(1 for v in vals if v < n),
                    "min_live_controller_view": min(view.values()) if view else n,
                    "ongoing_replications": st["ongoing_replications"],
                    "bytes_copied_total": st["replication"]["bytes_copied"],
                    "nodes_by_state": st["nodes_by_state"],
                }
                self.samples.append(sample)
                if self.t_recovered is None and sample["under_replicated_real"] == 0:
                    self.t_recovered = t
            except Exception:  # noqa: BLE001 - controlador pode estar reiniciando
                pass
            self._halt.wait(self.interval)

    def stop(self):
        self._halt.set()
        self.join(timeout=5)

    def wait_recovered(self, timeout: float) -> Optional[float]:
        deadline = time.monotonic() + timeout
        while self.t_recovered is None and time.monotonic() < deadline:
            time.sleep(0.1)
        return self.t_recovered


# ---------------------------------------------------------------------------
# Cliente (mesmo protocolo de client/cli.py)
# ---------------------------------------------------------------------------
class DFSError(Exception):
    pass


class DFSClient:
    def __init__(self, controller_url: str, chunk_size: int, timeout: float = 30.0):
        self.url = controller_url.rstrip("/")
        self.chunk_size = chunk_size
        self.http = httpx.Client(timeout=timeout)
        self.fallbacks = 0  # leituras que precisaram de outra réplica

    def close(self):
        self.http.close()

    def put(self, path: str, data: bytes, replication: Optional[int] = None) -> Dict:
        chunks, spec = [], []
        for idx, off in enumerate(range(0, max(1, len(data)), self.chunk_size)):
            part = data[off:off + self.chunk_size]
            cid, h = str(uuid.uuid4()), sha256(part)
            chunks.append((cid, h, part))
            spec.append({"index": idx, "chunk_id": cid, "size": len(part), "hash": h})
        r = self.http.post(f"{self.url}/files/allocate", json={
            "path": path, "size": len(data), "file_hash": sha256(data), "encrypted": False,
            "replication_factor": replication, "chunks": spec})
        if r.status_code != 200:
            raise DFSError(f"allocate {r.status_code}: {r.text[:200]}")
        alloc = r.json()
        file_id, quorum = alloc["file_id"], alloc["write_quorum_w"]
        failed_targets = 0
        try:
            for cid, h, part in chunks:
                self.http.post(f"{self.url}/files/uploads/{file_id}/renew").raise_for_status()
                stored = 0
                for target in alloc["allocations"].get(cid, []):
                    try:
                        resp = self.http.put(f"{target['url']}/chunks/{cid}", content=part,
                                             headers={"X-Disk-Id": target["disk_id"], "X-Expected-Hash": h})
                        resp.raise_for_status()
                        stored += 1
                        if stored >= quorum:
                            break
                    except httpx.HTTPError:
                        failed_targets += 1
                if stored < quorum:
                    raise DFSError(f"bloco {cid}: {stored}/{quorum} confirmações")
            done = self.http.post(f"{self.url}/files/uploads/{file_id}/complete")
            done.raise_for_status()
            return {"state": done.json()["state"], "file_id": file_id, "failed_targets": failed_targets}
        except Exception as exc:
            try:
                self.http.delete(f"{self.url}/files/uploads/{file_id}")
            except httpx.HTTPError:
                pass
            raise DFSError(str(exc)) from exc

    def get(self, path: str) -> bytes:
        r = self.http.get(f"{self.url}/files/metadata", params={"path": path})
        if r.status_code != 200:
            raise DFSError(f"metadata {r.status_code}: {r.text[:200]}")
        meta = r.json()
        out = bytearray()
        for ch in sorted(meta["chunks"], key=lambda c: c["index"]):
            got = None
            for i, rep in enumerate(ch["replicas"]):
                try:
                    resp = self.http.get(f"{rep['url']}/chunks/{ch['chunk_id']}", params={"disk_id": rep["disk_id"]})
                except httpx.HTTPError:
                    continue
                if resp.status_code != 200:
                    continue
                if sha256(resp.content) != ch["hash"]:
                    try:
                        self.http.post(f"{self.url}/cluster/report-corruption", json={
                            "chunk_id": ch["chunk_id"], "node_id": rep["node_id"],
                            "disk_id": rep["disk_id"], "detected_by": "client_read"})
                    except httpx.HTTPError:
                        pass
                    continue
                if i > 0:
                    self.fallbacks += 1
                got = resp.content
                break
            if got is None:
                raise DFSError(f"nenhuma réplica íntegra para o bloco {ch['chunk_id']}")
            out.extend(got)
        data = bytes(out)
        if sha256(data) != meta["file_hash"]:
            raise DFSError("hash final do arquivo não confere")
        return data

    def metadata(self, path: str, include_writing: bool = False) -> httpx.Response:
        return self.http.get(f"{self.url}/files/metadata", params={"path": path, "include_writing": include_writing})


def populate(client: DFSClient, prefix: str, total_bytes: int, file_size: int,
             workers: int = 4, seed: Optional[int] = None) -> Dict[str, str]:
    """Grava arquivos aleatórios até `total_bytes`; devolve {caminho: sha256 de referência}."""
    count = max(1, total_bytes // file_size)
    rng = random.Random(seed)
    names = [f"{prefix}/f{i:05d}.bin" for i in range(count)]
    ref: Dict[str, str] = {}
    lock = threading.Lock()
    errors: List[str] = []

    def worker(paths):
        c = DFSClient(client.url, client.chunk_size)
        try:
            for p in paths:
                data = os.urandom(file_size)
                try:
                    c.put(p, data)
                    with lock:
                        ref[p] = sha256(data)
                except DFSError as exc:
                    errors.append(f"{p}: {exc}")
        finally:
            c.close()
    rng.shuffle(names)
    threads = [threading.Thread(target=worker, args=(names[k::workers],)) for k in range(workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if errors:
        raise DFSError(f"{len(errors)} falhas ao popular: {errors[:3]}")
    return dict(sorted(ref.items()))


def verify_all(client: DFSClient, ref: Dict[str, str]) -> Dict:
    """Baixa todos os arquivos e compara com o hash de referência (taxa de integridade)."""
    ok, bad, failed = 0, [], []
    t0 = now()
    for path, h in ref.items():
        try:
            data = client.get(path)
            if sha256(data) == h:
                ok += 1
            else:
                bad.append(path)
        except DFSError as exc:
            failed.append(f"{path}: {exc}")
    total = len(ref)
    return {"total": total, "ok": ok, "wrong_hash": len(bad), "unreadable": len(failed),
            "integrity_rate": round(ok / total, 6) if total else 1.0,
            "examples": (bad + failed)[:5], "duration_sec": round(now() - t0, 2)}


class LoadGenerator:
    """
    Carga contínua mista (leitura de arquivos conhecidos + escrita de novos arquivos)
    com K clientes em threads. Registra cada operação para as séries temporais.
    """

    def __init__(self, cluster: LocalCluster, ref: Dict[str, str], clients: int, file_size: int,
                 write_ratio: float, prefix: str, t0: float):
        self.cluster, self.ref = cluster, dict(ref)
        self.clients, self.file_size, self.write_ratio = clients, file_size, write_ratio
        self.prefix, self.t0 = prefix, t0
        self.ops: List[Dict] = []
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._threads: List[threading.Thread] = []
        self.cpu_start = self.wall_start = None

    def _worker(self, k: int):
        rng = random.Random(k * 7919 + int(self.t0))
        c = DFSClient(self.cluster.url, int(self.cluster.cfg.get("chunk_size_bytes", 4 * 1024 * 1024)))
        seq = 0
        payload = os.urandom(self.file_size)
        try:
            while not self._stop.is_set():
                is_write = rng.random() < self.write_ratio
                start = now()
                rec = {"t": round(start - self.t0, 4), "client": k, "op": "write" if is_write else "read",
                       "bytes": self.file_size, "ok": False, "hash_ok": None, "error": ""}
                try:
                    if is_write:
                        seq += 1
                        path = f"{self.prefix}/c{k}/w{seq:06d}.bin"
                        data = payload[seq % 97:] + payload[:seq % 97]  # conteúdo distinto por arquivo
                        c.put(path, data)
                        with self._lock:
                            self.ref[path] = sha256(data)
                        rec["ok"] = True
                    else:
                        with self._lock:
                            path, h = rng.choice(list(self.ref.items()))
                        data = c.get(path)
                        rec["hash_ok"] = sha256(data) == h
                        rec["ok"] = rec["hash_ok"]
                        rec["bytes"] = len(data)
                except Exception as exc:  # noqa: BLE001
                    rec["error"] = str(exc)[:160]
                rec["latency_ms"] = round((now() - start) * 1000, 3)
                with self._lock:
                    self.ops.append(rec)
        finally:
            c.close()

    def start(self):
        self.cpu_start, self.wall_start = time.process_time(), time.perf_counter()
        for k in range(self.clients):
            t = threading.Thread(target=self._worker, args=(k,), daemon=True)
            t.start()
            self._threads.append(t)
        return self

    def stop(self) -> Dict:
        self._stop.set()
        for t in self._threads:
            t.join(timeout=60)
        wall = time.perf_counter() - self.wall_start
        cpu = time.process_time() - self.cpu_start
        # CPU do processo gerador (inclui threads). > ~0.8 * núcleos indica gerador saturado.
        return {"generator_cpu_sec": round(cpu, 2), "wall_sec": round(wall, 2),
                "generator_cpu_cores_used": round(cpu / wall, 2) if wall else None,
                "cpu_count": os.cpu_count()}


def summarize_ops(ops: List[Dict], t_from: float, t_to: float) -> Dict:
    """Vazão, ops/s, latência média/p95 e disponibilidade numa janela [t_from, t_to)."""
    sel = [o for o in ops if t_from <= o["t"] < t_to]
    dur = max(1e-9, t_to - t_from)
    out = {"window_sec": round(dur, 2), "ops": len(sel)}
    for kind in ("read", "write", "all"):
        ks = sel if kind == "all" else [o for o in sel if o["op"] == kind]
        okk = [o for o in ks if o["ok"]]
        lat = [o["latency_ms"] for o in okk]
        out[kind] = {
            "ops": len(ks), "ok": len(okk),
            "availability": round(len(okk) / len(ks), 4) if ks else None,
            "throughput_MBps": round(sum(o["bytes"] for o in okk) / 1e6 / dur, 3),
            "ops_per_sec": round(len(okk) / dur, 3),
            "latency_mean_ms": round(statistics.mean(lat), 2) if lat else None,
            "latency_p95_ms": round(percentile(lat, 95), 2) if lat else None,
            "wrong_hash": sum(1 for o in ks if o.get("hash_ok") is False),
        }
    return out


def write_json(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, ensure_ascii=False), encoding="utf-8")


def write_csv(path: Path, rows: List[Dict]) -> None:
    import csv
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    keys = list(dict.fromkeys(k for r in rows for k in r))
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        for r in rows:
            w.writerow({k: (json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v)
                        for k, v in r.items()})
