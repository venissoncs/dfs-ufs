"""
PARTE 2 — Filipe de Carvalho Godoy
Testes de Tolerância a Falhas (FT01–FT11) + Experimentos E7, E8 e E9.

Uso (na raiz do repositório):
    python experiments/run_part2_fault_tolerance.py ft            # testes de tolerância a falhas
    python experiments/run_part2_fault_tolerance.py e7            # recuperação em escala
    python experiments/run_part2_fault_tolerance.py e8            # entrada de novo nó sob carga
    python experiments/run_part2_fault_tolerance.py e9            # desempenho sob falha (linha do tempo)
    python experiments/run_part2_fault_tolerance.py all
Opções úteis: --quick (validação rápida, valores reduzidos), --reps N, --fast-heartbeat,
              --skip-long (FT10 sem esperar o lease de 120 s), --only FT01,FT05
Depois: python experiments/plot_part2_fault_tolerance.py   (gera os gráficos)

Procedimento de todo teste de falha (guia do enunciado):
 (1) grava um conjunto conhecido de arquivos e guarda os SHA-256 de referência;
 (2) inicia carga contínua quando aplicável;
 (3) injeta a falha anotando a hora exata;
 (4) observa detecção (logs do controlador), re-replicação e estado final;
 (5) baixa todos os arquivos e compara os hashes.
Cada execução sobe um cluster novo (isolamento) e guarda os logs em part2_results/p2_fault_tolerance/logs/.
"""
import argparse
import json
import os
import random
import sys
import time
import traceback
from pathlib import Path
from typing import Dict, List, Optional

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from p2_cluster import (  # noqa: E402
    DFSClient, DFSError, LoadGenerator, LocalCluster, RecoveryMonitor, RESULTS_ROOT,
    environment_info, fmt_ci, mean_ci95, now, percentile, populate, sha256,
    summarize_ops, verify_all, wait_until, write_csv, write_json,
)

MB = 1024 * 1024
FAST_HB = {"heartbeat": {"interval_sec": 1, "suspect_timeout_sec": 3, "dead_timeout_sec": 5},
           "storage": {"scrubbing_interval_sec": 5, "repair_scan_interval_sec": 1}}


def ts(t: Optional[float]) -> str:
    return time.strftime("%H:%M:%S", time.localtime(t)) + f".{int((t % 1) * 1000):03d}" if t else "—"


def r2(x, d=2):
    return None if x is None else round(x, d)


class Ctx:
    def __init__(self, args):
        self.args = args
        self.out = Path(args.out) if args.out else RESULTS_ROOT
        self.out.mkdir(parents=True, exist_ok=True)
        self.overrides: Dict = {}
        if args.fast_heartbeat or args.quick:
            self.overrides = json.loads(json.dumps(FAST_HB))
        self.counter = 0

    def cluster(self, name: str, n_nodes: int = 5, extra: Optional[Dict] = None, **kw) -> LocalCluster:
        self.counter += 1
        ov = json.loads(json.dumps(self.overrides))
        for k, v in (extra or {}).items():
            if isinstance(v, dict):
                ov.setdefault(k, {}).update(v)
            else:
                ov[k] = v
        run_dir = self.out / "logs" / name
        if run_dir.exists():
            for f in run_dir.glob("*.log"):
                f.unlink()
        return LocalCluster(run_dir, n_nodes=n_nodes, cfg_overrides=ov, **kw).start()


def client_for(c: LocalCluster) -> DFSClient:
    return DFSClient(c.url, int(c.cfg.get("chunk_size_bytes", 4 * MB)))


def hb(c: LocalCluster) -> Dict:
    h = c.cfg.get("heartbeat", {})
    return {"interval": h.get("interval_sec", 3), "suspect": h.get("suspect_timeout_sec", 7),
            "dead": h.get("dead_timeout_sec", 12)}


def busiest_node(c: LocalCluster, exclude=()) -> int:
    nodes = [n for n in c.status()["nodes"] if n["state"] == "VIVO" and n["node_id"] not in exclude]
    nodes.sort(key=lambda n: (-n["active_replicas"], n["node_id"]))
    return int(nodes[0]["node_id"][4:])


def over_replicated(c: LocalCluster) -> int:
    n = c.replication_factor
    rows = c.query("""SELECT c.chunk_id, COUNT(r.node_id) AS k FROM chunks c JOIN files f ON f.file_id=c.file_id
                      JOIN chunk_replicas r ON r.chunk_id=c.chunk_id AND r.status='ACTIVE'
                      JOIN storage_nodes s ON s.node_id=r.node_id AND s.state IN ('VIVO','SUSPEITO')
                      WHERE f.state!='EM_ESCRITA' GROUP BY c.chunk_id HAVING k > ?""", (n,))
    return len(rows)


def orphan_pending(c: LocalCluster) -> int:
    return c.query("""SELECT COUNT(*) AS k FROM chunk_replicas r JOIN chunks c ON c.chunk_id=r.chunk_id
                      JOIN files f ON f.file_id=c.file_id
                      WHERE r.status='PENDING' AND f.state!='EM_ESCRITA'""")[0]["k"]


def fail_nodes_and_recover(c: LocalCluster, victims: List[int], how: str = "kill",
                           recover_timeout: float = 900) -> Dict:
    """Injeta falha em nós, mede detecção e restauração completa da replicação."""
    names = [f"node{v}" for v in victims]
    affected = sorted({ch for nm in names for ch in c.chunks_on_node(nm)})
    lost_bytes = c.chunk_bytes(affected)
    copied0 = c.status()["replication"]["bytes_copied"]
    t_fail = now()
    for v in victims:
        if how == "pause":
            c.pause(f"node{v}")
        else:
            c.kill_node(v)
    mon = RecoveryMonitor(c, affected, names, t_fail)
    mon.start()
    det = {}
    h = hb(c)
    for nm in names:
        ev = wait_until(lambda: c.first_event("NODE_DECLARED_DEAD", t_fail, target_id=nm),
                        h["dead"] + 60, 0.1, desc=f"detecção de {nm}")
        det[nm] = ev["_t"]
    t_det = max(det.values())
    t_rec = mon.wait_recovered(recover_timeout)
    time.sleep(0.5)
    mon.stop()
    copied = c.status()["replication"]["bytes_copied"] - copied0
    real = [s["min_live_real"] for s in mon.samples]
    res = {
        "victims": names, "how": how, "affected_chunks": len(affected),
        "lost_volume_MB": round(lost_bytes / 1e6, 2),
        "t_fail": t_fail, "t_detect": det, "t_recovered": t_rec,
        "detection_sec": {k: round(v - t_fail, 3) for k, v in det.items()},
        "detection_max_sec": round(t_det - t_fail, 3),
        "recovery_total_sec": r2(t_rec - t_fail, 3) if t_rec else None,
        "repair_sec": r2(max(0.0, t_rec - t_det), 3) if t_rec else None,
        "bytes_copied": copied,
        "rereplication_MBps": r2(copied / 1e6 / max(1e-3, t_rec - t_det), 2) if t_rec else None,
        "min_live_replicas_reached": min(real) if real else None,
        "vulnerability_window_sec": r2(t_rec - t_fail, 3) if t_rec else None,
        "window_seen_by_controller_sec": r2(t_rec - t_det, 3) if t_rec else None,
        "samples": mon.samples,
    }
    return res


# ===========================================================================
# Testes de tolerância a falhas
# ===========================================================================
class FTSuite:
    def __init__(self, ctx: Ctx):
        self.ctx = ctx
        self.q = ctx.args.quick
        self.table: List[Dict] = []
        self.raw: Dict[str, Dict] = {}
        self.file_mb = 1 if self.q else 2
        self.n_files = 12 if self.q else 30

    def record(self, tid, rf, obj, steps, expected, obtained, status, evidence, raw=None):
        row = {"id": tid, "requisito": rf, "objetivo": obj, "passos": steps, "esperado": expected,
               "obtido": obtained, "status": status, "evidencia": evidence,
               "log": f"logs/{tid}/controller.log"}
        self.table.append(row)
        if raw is not None:
            self.raw[tid] = raw
        print(f"[{status.upper()}] {tid}: {obtained}", flush=True)

    def base_cluster(self, tid, n_nodes=5, extra=None, files=None, file_mb=None, **kw):
        c = self.ctx.cluster(tid, n_nodes, extra, **kw)
        cl = client_for(c)
        ref = populate(cl, f"/ft/{tid}", (files or self.n_files) * (file_mb or self.file_mb) * MB,
                       (file_mb or self.file_mb) * MB)
        c.wait_fully_replicated()
        return c, cl, ref

    # ---------------------------------------------------------------------
    def ft01(self):
        tid = "FT01"
        c, cl, ref = self.base_cluster(tid)
        try:
            t0 = now()
            load = LoadGenerator(c, ref, clients=2, file_size=self.file_mb * MB, write_ratio=0.0,
                                 prefix=f"/ft/{tid}/load", t0=t0).start()
            time.sleep(3)
            victim = busiest_node(c)
            res = fail_nodes_and_recover(c, [victim])
            time.sleep(2)
            gen = load.stop()
            win = summarize_ops(load.ops, res["t_fail"] - t0, (res["t_recovered"] or now()) - t0)
            ver = verify_all(cl, ref)
            ok = ver["integrity_rate"] == 1.0 and res["t_recovered"] is not None
            avail = win["read"]["availability"]
            status = "Passou" if ok and avail == 1.0 else ("Parcial" if ok else "Falhou")
            self.record(
                tid, "RF5 / NF Tolerância", "Crash de 1 nó de armazenamento com leituras contínuas",
                f"Grava {len(ref)} arquivos ({self.file_mb} MB) com N={c.replication_factor}; 2 leitores contínuos; "
                f"SIGKILL no nó com mais réplicas ({res['victims'][0]}); aguarda detecção e re-replicação; baixa tudo.",
                "Nó declarado MORTO após o timeout; N réplicas restauradas sem repetir máquina; 100% dos hashes "
                "corretos; leituras continuam atendidas durante a falha.",
                f"detecção={res['detection_max_sec']}s, recuperação total={res['recovery_total_sec']}s "
                f"(reparo {res['repair_sec']}s, {res['lost_volume_MB']} MB perdidos, {r2(res['bytes_copied']/1e6)} MB "
                f"copiados), mín. réplicas={res['min_live_replicas_reached']}, disponibilidade de leitura na janela="
                f"{avail}, integridade={ver['ok']}/{ver['total']}",
                status,
                f"falha {ts(res['t_fail'])} → NODE_DECLARED_DEAD {ts(res['t_detect'][res['victims'][0]])} → "
                f"replicação restaurada {ts(res['t_recovered'])}; leituras na janela: {win['read']['ok']}/"
                f"{win['read']['ops']}, p95={win['read']['latency_p95_ms']} ms",
                {**res, "load_window": win, "verify": ver, "generator": gen})
        finally:
            cl.close(); c.shutdown()

    def ft02(self):
        tid = "FT02"
        c, cl, ref = self.base_cluster(tid)
        try:
            n = c.replication_factor
            v1 = busiest_node(c)
            v2 = busiest_node(c, exclude=(f"node{v1}",))
            res = fail_nodes_and_recover(c, [v1, v2][: n - 1])
            ver = verify_all(cl, ref)
            hosts_ok = not c.query("""SELECT r.chunk_id FROM chunk_replicas r JOIN storage_nodes s ON s.node_id=r.node_id
                                      WHERE r.status='ACTIVE' AND s.state='VIVO' GROUP BY r.chunk_id
                                      HAVING COUNT(DISTINCT s.host_id) < COUNT(*)""")
            ok = ver["integrity_rate"] == 1.0 and res["t_recovered"] and hosts_ok
            self.record(
                tid, "RF3 / RF5 / NF Tolerância", f"Falha simultânea de N−1 = {n-1} nós",
                f"Grava {len(ref)} arquivos; SIGKILL simultâneo em {', '.join(res['victims'])}; aguarda recuperação "
                f"(restam {c.n_nodes - n + 1} máquinas = N); baixa tudo.",
                "Zero perda de dados; replicação restaurada nas máquinas restantes sem repetir máquina.",
                f"mín. réplicas={res['min_live_replicas_reached']}, recuperação total={res['recovery_total_sec']}s, "
                f"integridade={ver['ok']}/{ver['total']}, sem máquina repetida={hosts_ok}",
                "Passou" if ok else "Falhou",
                f"detecção {res['detection_sec']}; {res['affected_chunks']} chunks afetados; "
                f"{r2(res['bytes_copied']/1e6)} MB copiados a {res['rereplication_MBps']} MB/s",
                {**res, "verify": ver})
        finally:
            cl.close(); c.shutdown()

    def ft03(self):
        tid = "FT03"
        c, cl, ref = self.base_cluster(tid)
        try:
            n = c.replication_factor
            # Derruba exatamente as N máquinas que guardam um bloco escolhido, para garantir que
            # o cenário de perda (todas as réplicas de um bloco fora do ar) seja de fato exercitado.
            target = sorted(ref)[0]
            chunk0 = cl.metadata(target).json()["chunks"][0]
            victims = sorted(int(r["node_id"][4:]) for r in chunk0["replicas"])[:n]
            t_fail = now()
            for v in victims:
                c.kill_node(v)
            h = hb(c)
            for v in victims:
                wait_until(lambda: c.first_event("NODE_DECLARED_DEAD", t_fail, target_id=f"node{v}"),
                           h["dead"] + 60, desc="detecção")
            time.sleep(h["interval"] * 2 + 3)
            st = c.status()
            lost = st["replication"]["lost_chunks"]
            during = verify_all(cl, ref)
            for v in victims:
                c.start_node(v)
            c.wait_nodes_alive(c.n_nodes)
            c.wait_fully_replicated()
            after = verify_all(cl, ref)
            ok = during["wrong_hash"] == 0 and after["integrity_rate"] == 1.0
            self.record(
                tid, "RF4 / RF6 / NF Tolerância", f"Falha de N = {n} nós (além do limite) e retorno dos nós",
                f"SIGKILL nos {n} nós que guardam as réplicas de um mesmo bloco de {target} "
                f"({', '.join('node%d' % v for v in victims)}); tenta baixar tudo; "
                "religa os nós e baixa tudo novamente.",
                "Com N falhas pode haver indisponibilidade, mas o sistema nunca entrega dado corrompido e "
                "sinaliza os blocos perdidos (CHUNK_LOST); quando os nós voltam, os blocos são reaproveitados "
                "(reconciliação) e 100% dos arquivos voltam a ser lidos corretamente.",
                f"durante a falha: {during['ok']}/{during['total']} legíveis, {during['unreadable']} indisponíveis, "
                f"{during['wrong_hash']} com hash errado; chunks perdidos sinalizados={len(lost)}; "
                f"após retorno: integridade={after['ok']}/{after['total']}",
                "Passou" if ok else "Falhou",
                f"{len(c.events('CHUNK_LOST'))} eventos CHUNK_LOST; {len(c.events('NODE_RECONCILED'))} NODE_RECONCILED",
                {"victims": victims, "lost_chunks": lost, "verify_during": during, "verify_after": after})
        finally:
            cl.close(); c.shutdown()

    def ft04(self):
        tid = "FT04"
        c, cl, ref = self.base_cluster(tid)
        try:
            vi = busiest_node(c)
            node = f"node{vi}"
            disk = max(("disk1", "disk2"), key=lambda d: len(c.chunks_on_disk(node, d)))
            affected = c.chunks_on_disk(node, disk)
            t_fail = now()
            c.fail_disk(vi, disk)
            mon = RecoveryMonitor(c, affected, [], t_fail, failed_disks=[f"{node}/{disk}"])
            mon.start()
            ev = wait_until(lambda: c.first_event("DISK_FAILED", t_fail, target_id=f"{node}/{disk}"),
                            hb(c)["interval"] * 3 + 30, 0.1, desc="DISK_FAILED")
            t_rec = mon.wait_recovered(600)
            mon.stop()
            ver = verify_all(cl, ref)
            node_state = next(n["state"] for n in c.status()["nodes"] if n["node_id"] == node)
            ok = ver["integrity_rate"] == 1.0 and t_rec and node_state == "VIVO"
            self.record(
                tid, "RF5 / RF7", "Falha de um disco isolado (o nó continua vivo)",
                f"Remove a pasta {disk} de {node} ({len(affected)} réplicas); o nó deixa de reportá-la no heartbeat.",
                "Controlador detecta o disco ausente (DISK_FAILED), remove suas réplicas e re-replica; o nó "
                "continua VIVO com o disco restante; 100% dos hashes corretos.",
                f"detecção do disco={r2(ev['_t'] - t_fail, 3)}s, recuperação total={r2(t_rec - t_fail, 3) if t_rec else None}s, "
                f"nó={node_state}, integridade={ver['ok']}/{ver['total']}",
                "Passou" if ok else "Falhou",
                f"DISK_FAILED {ts(ev['_t'])} affected_replicas={ev.get('affected_replicas')}",
                {"node": node, "disk": disk, "affected": len(affected), "t_fail": t_fail,
                 "detection_sec": ev["_t"] - t_fail, "t_recovered": t_rec, "samples": mon.samples, "verify": ver})
        finally:
            cl.close(); c.shutdown()

    def _corrupt(self, c: LocalCluster, node_id: str, disk: str, chunk_id: str) -> Path:
        p = c.disk_path(int(node_id[4:]), disk) / f"{chunk_id}.chunk"
        data = bytearray(p.read_bytes())
        for k in range(0, len(data), max(1, len(data) // 16)):
            data[k] ^= 0xFF  # bit rot silencioso: mesmo tamanho, conteúdo diferente
        p.write_bytes(bytes(data))
        return p

    def _wait_chunk_fixed(self, c, chunk_id, after, timeout):
        n = c.replication_factor

        def check():
            ev = c.first_event("REPLICATION_COMPLETED", after, target_id=chunk_id)
            return ev if ev and c.live_counts([chunk_id])[chunk_id] >= n else None
        return wait_until(check, timeout, 0.2, desc="réplica corrompida substituída")

    def ft05(self):
        tid = "FT05"
        c, cl, ref = self.base_cluster(tid)
        try:
            path = sorted(ref)[0]
            meta = cl.metadata(path).json()
            ch = meta["chunks"][0]
            rep = ch["replicas"][-1]
            t_c = now()
            p = self._corrupt(c, rep["node_id"], rep["disk_id"], ch["chunk_id"])
            scrub = int(c.cfg.get("storage", {}).get("scrubbing_interval_sec", 30))
            det = wait_until(lambda: c.first_event("SCRUBBING_CORRUPTION_DETECTED", t_c, source=rep["node_id"],
                                                   target_id=ch["chunk_id"]), scrub * 2 + 30, 0.2,
                             desc="scrubbing detectar")
            fixed = self._wait_chunk_fixed(c, ch["chunk_id"], t_c, 120)
            ver = verify_all(cl, ref)
            bad_left = p.exists() and sha256(p.read_bytes()) != ch["hash"]
            ok = ver["integrity_rate"] == 1.0 and not bad_left
            self.record(
                tid, "RF4(c)", "Corrupção silenciosa detectada pelo scrubbing periódico",
                f"Inverte bytes do bloco {ch['chunk_id'][:8]} em {rep['node_id']}/{rep['disk_id']} (mesmo tamanho) "
                f"sem passar pelo sistema; aguarda o scrubbing (intervalo {scrub}s).",
                "Scrubbing detecta, descarta a réplica e avisa o controlador; uma cópia íntegra é recriada; "
                "nenhuma leitura entrega o dado corrompido.",
                f"detecção={r2(det['_t'] - t_c, 2)}s (limite teórico ≤ {scrub}s + varredura), correção após detecção="
                f"{r2(fixed['_t'] - det['_t'], 2)}s, réplica corrompida removida={not bad_left}, "
                f"integridade={ver['ok']}/{ver['total']}",
                "Passou" if ok else "Falhou",
                f"corrupção {ts(t_c)} → SCRUBBING_CORRUPTION_DETECTED {ts(det['_t'])} → REPLICATION_COMPLETED "
                f"{ts(fixed['_t'])} (origem {fixed.get('source_node')} → {fixed.get('target_node')})",
                {"chunk": ch["chunk_id"], "detect_sec": det["_t"] - t_c, "fix_sec": fixed["_t"] - det["_t"],
                 "verify": ver})
        finally:
            cl.close(); c.shutdown()

    def ft06(self):
        tid = "FT06"
        c, cl, ref = self.base_cluster(tid)
        try:
            path = sorted(ref)[0]
            meta = cl.metadata(path).json()
            ch = meta["chunks"][0]
            rep = ch["replicas"][0]  # primeira réplica que o cliente tenta
            self._corrupt(c, rep["node_id"], rep["disk_id"], ch["chunk_id"])
            t_r = now()
            fb0 = cl.fallbacks
            try:
                data = cl.get(path)
                read_ok = sha256(data) == ref[path]
            except DFSError:
                read_ok = False
            lat = (now() - t_r) * 1000
            fixed = self._wait_chunk_fixed(c, ch["chunk_id"], t_r, 120)
            rep_ev = c.first_event("CORRUPTION_REPORTED", t_r, target_id=ch["chunk_id"])
            ver = verify_all(cl, ref)
            ok = read_ok and ver["integrity_rate"] == 1.0 and rep_ev
            self.record(
                tid, "RF4(b)", "Corrupção detectada durante a leitura, com fallback para outra réplica",
                f"Corrompe a 1ª réplica (a que o cliente tenta primeiro) de {path}; executa get.",
                "A leitura retorna o arquivo correto usando outra réplica; a corrupção é reportada e a réplica "
                "é substituída automaticamente.",
                f"get correto={read_ok} em {lat:.1f} ms, fallback usado={cl.fallbacks > fb0}, detectado por="
                f"{rep_ev.get('detected_by') if rep_ev else None}, substituída em {r2(fixed['_t'] - t_r, 2)}s, "
                f"integridade={ver['ok']}/{ver['total']}",
                "Passou" if ok else "Falhou",
                f"CORRUPTION_REPORTED {ts(rep_ev['_t']) if rep_ev else '—'} → REPLICATION_COMPLETED {ts(fixed['_t'])}",
                {"read_ok": read_ok, "latency_ms": lat, "fix_sec": fixed["_t"] - t_r, "verify": ver})
        finally:
            cl.close(); c.shutdown()

    def ft07(self):
        tid = "FT07"
        c, cl, ref = self.base_cluster(tid)
        try:
            vi = busiest_node(c)
            res = fail_nodes_and_recover(c, [vi])
            files_before = len(c.chunk_files(vi))
            t_back = now()
            c.start_node(vi)
            reg = wait_until(lambda: c.first_event("NODE_RECONCILED", t_back, target_id=f"node{vi}"),
                             60, 0.2, desc="reconciliação")
            time.sleep(hb(c)["interval"] * 2 + 1)
            known = set(c.chunks_on_node(f"node{vi}"))
            leftover = [f for f in c.chunk_files(vi) if f.stem not in known]
            over = over_replicated(c)
            ver = verify_all(cl, ref)
            ok = not leftover and over == 0 and ver["integrity_rate"] == 1.0
            self.record(
                tid, "RF6", "Nó retorna após falha e tem seus blocos reconciliados",
                f"SIGKILL em node{vi}, espera a re-replicação completar, religa o nó com os blocos antigos no disco.",
                "Nó é reconhecido sem reconfiguração; blocos que já foram recriados em outros nós são marcados "
                "obsoletos e apagados; nenhum bloco fica com mais de N réplicas.",
                f"blocos no disco antes={files_before}, reaproveitados={reg.get('reused_chunks')}, obsoletos="
                f"{reg.get('obsolete_chunks')}, sobras no disco={len(leftover)}, chunks com >N réplicas={over}, "
                f"integridade={ver['ok']}/{ver['total']}",
                "Passou" if ok else "Falhou",
                f"NODE_RECONCILED {ts(reg['_t'])} ({r2(reg['_t'] - t_back, 2)}s após religar)",
                {"recovery": {k: v for k, v in res.items() if k != "samples"}, "reconciled": reg,
                 "leftover": len(leftover), "verify": ver})
        finally:
            cl.close(); c.shutdown()

    def ft08(self):
        tid = "FT08"
        if not hasattr(__import__("signal"), "SIGSTOP"):
            self.record(tid, "RF5 / RF6", "Nó travado / partição de rede (SIGSTOP)", "—", "—",
                        "Não executado: SIGSTOP não existe no Windows (rode em Linux/WSL/Docker).",
                        "Não executado", "—")
            return
        c, cl, ref = self.base_cluster(tid)
        try:
            vi = busiest_node(c)
            t0 = now()
            load = LoadGenerator(c, ref, clients=2, file_size=self.file_mb * MB, write_ratio=0.0,
                                 prefix=f"/ft/{tid}/load", t0=t0).start()
            time.sleep(2)
            res = fail_nodes_and_recover(c, [vi], how="pause")
            t_resume = now()
            c.resume(f"node{vi}")
            reg = wait_until(lambda: c.first_event("NODE_REGISTERED", t_resume, target_id=f"node{vi}"),
                             60, 0.2, desc="re-registro após partição")
            time.sleep(hb(c)["interval"] * 2 + 1)
            gen = load.stop()
            win = summarize_ops(load.ops, res["t_fail"] - t0, res["t_detect"][f"node{vi}"] - t0)
            known = set(c.chunks_on_node(f"node{vi}"))
            leftover = [f for f in c.chunk_files(vi) if f.stem not in known]
            state = next(n["state"] for n in c.status()["nodes"] if n["node_id"] == f"node{vi}")
            ver = verify_all(cl, ref)
            ok = ver["integrity_rate"] == 1.0 and state == "VIVO" and not leftover and over_replicated(c) == 0
            self.record(
                tid, "RF5 / RF6 / NF nós lentos", "Nó travado (partição) que volta sem reiniciar",
                f"SIGSTOP em node{vi} (processo congelado: aceita conexão TCP mas não responde); leitores contínuos; "
                "após a recuperação, SIGCONT.",
                "Nó é declarado MORTO por timeout e re-replicado; ao voltar, o heartbeat é recusado (404), o nó "
                "se registra de novo e é reconciliado; nada inconsistente.",
                f"detecção={res['detection_max_sec']}s, recuperação={res['recovery_total_sec']}s, estado final={state}, "
                f"sobras={len(leftover)}, leituras antes da detecção: p95={win['read']['latency_p95_ms']} ms, "
                f"disponibilidade={win['read']['availability']}, integridade={ver['ok']}/{ver['total']}",
                "Passou" if ok else "Falhou",
                f"NODE_REGISTERED {ts(reg['_t'])} ({r2(reg['_t'] - t_resume, 2)}s após SIGCONT)",
                {**res, "load_until_detection": win, "verify": ver, "generator": gen})
        finally:
            cl.close(); c.shutdown()

    def ft09(self):
        tid = "FT09"
        files = 20 if self.q else 40
        c, cl, ref = self.base_cluster(tid, extra={"storage": {"max_concurrent_replications": 1}},
                                       files=files, file_mb=4)
        try:
            vi = busiest_node(c)
            node = f"node{vi}"
            affected = c.chunks_on_node(node)
            t_fail = now()
            c.kill_node(vi)
            ev = wait_until(lambda: c.first_event("REPLICATION_STARTED", t_fail), hb(c)["dead"] + 60, 0.02,
                            desc="início da re-replicação")
            ongoing = c.status()["ongoing_replications"]
            t_ctl = now()
            c.kill("controller")
            time.sleep(1)
            c.start_controller()
            t_up = now()
            mon = RecoveryMonitor(c, affected, [node], t_fail)
            mon.start()
            t_rec = mon.wait_recovered(600)
            mon.stop()
            time.sleep(hb(c)["interval"] * 2)
            orphans = orphan_pending(c)
            ver = verify_all(cl, ref)
            ok = t_rec and ver["integrity_rate"] == 1.0
            self.record(
                tid, "RF10 / NF Tolerância", "Queda do controlador no meio da re-replicação",
                f"SIGKILL em {node}; assim que a re-replicação começa (limite de 1 cópia por vez), SIGKILL no "
                "controlador; religa o controlador.",
                "Controlador reconstrói o estado do SQLite e retoma a re-replicação sozinho; replicação completa; "
                "100% dos hashes; nenhum metadado órfão.",
                f"cópias em andamento na queda={ongoing}, controlador de volta em {r2(t_up - t_ctl, 2)}s, recuperação "
                f"total={r2(t_rec - t_fail, 2) if t_rec else None}s, réplicas PENDING órfãs={orphans}, "
                f"integridade={ver['ok']}/{ver['total']}",
                ("Passou" if orphans == 0 else "Parcial") if ok else "Falhou",
                f"REPLICATION_STARTED {ts(ev['_t'])} → controlador derrubado {ts(t_ctl)} → de volta {ts(t_up)} → "
                f"replicação restaurada {ts(t_rec)}",
                {"ongoing_at_crash": ongoing, "orphan_pending": orphans, "t_recovered": t_rec, "verify": ver,
                 "samples": mon.samples})
        finally:
            cl.close(); c.shutdown()

    def ft10(self):
        tid = "FT10"
        c = self.ctx.cluster(tid)
        cl = client_for(c)
        try:
            path = f"/ft/{tid}/parcial.bin"
            cs = int(c.cfg.get("chunk_size_bytes", 4 * MB))
            data = os.urandom(cs * 3)
            parts = [data[i:i + cs] for i in range(0, len(data), cs)]
            spec = [{"index": i, "chunk_id": f"ft10-{i}-{os.urandom(4).hex()}", "size": len(p), "hash": sha256(p)}
                    for i, p in enumerate(parts)]
            alloc = cl.http.post(f"{c.url}/files/allocate", json={
                "path": path, "size": len(data), "file_hash": sha256(data), "encrypted": False,
                "replication_factor": None, "chunks": spec}).json()
            first = spec[0]
            written = []
            for tgt in alloc["allocations"][first["chunk_id"]][:alloc["write_quorum_w"]]:
                cl.http.put(f"{tgt['url']}/chunks/{first['chunk_id']}", content=parts[0],
                            headers={"X-Disk-Id": tgt["disk_id"], "X-Expected-Hash": first["hash"]}).raise_for_status()
                written.append(tgt)
            t_crash = now()  # cliente "morre" aqui: sem complete, sem cancel
            read_code = cl.metadata(path).status_code
            listed = any(f["name"] == "parcial.bin" for f in cl.http.get(f"{c.url}/dirs", params={"path": f"/ft/{tid}"}).json().get("files", []))
            second = cl.http.post(f"{c.url}/files/allocate", json={
                "path": path, "size": 1, "file_hash": sha256(b"x"), "encrypted": False,
                "replication_factor": None, "chunks": [{"index": 0, "chunk_id": "ft10-x", "size": 1, "hash": sha256(b"x")}]})
            obtained = (f"leitura durante a escrita=HTTP {read_code} (sem dado parcial), aparece no ls={listed}, "
                        f"nova escrita concorrente=HTTP {second.status_code} (lease)")
            status = "Passou" if read_code in (404, 409) and not listed else "Falhou"
            evidence = f"cliente interrompido {ts(t_crash)} após gravar 1/3 blocos"
            extra = {}
            if not self.ctx.args.skip_long:
                ab = wait_until(lambda: c.first_event("FILE_WRITE_ABORTED", t_crash, target_id=path), 240, 1,
                                desc="expiração do lease")
                time.sleep(12)  # coletor de lixo roda a cada 5 s
                left = [t for t in written
                        if (c.disk_path(int(t["node_id"][4:]), t["disk_id"]) / f"{first['chunk_id']}.chunk").exists()]
                retry = DFSClient(c.url, cs).put(path, data)
                ok2 = cl.get(path) == data
                obtained += (f"; desfeita após {r2(ab['_t'] - t_crash, 1)}s (lease), blocos órfãos restantes="
                             f"{len(left)}, nova gravação do mesmo caminho={retry['state']} e leitura correta={ok2}")
                evidence += f" → FILE_WRITE_ABORTED {ts(ab['_t'])}"
                if status == "Passou" and (left or not ok2):
                    status = "Parcial"
                extra = {"abort_after_sec": ab["_t"] - t_crash, "orphan_blocks": len(left)}
            else:
                obtained += "; expiração do lease não verificada (--skip-long)"
                status = "Parcial" if status == "Passou" else status
            self.record(
                tid, "RF8 / NF gravação incompleta", "Cliente cai no meio de uma gravação",
                "Aloca arquivo de 3 blocos, grava só o 1º bloco e abandona a sessão (sem complete/cancel).",
                "Leitores nunca veem o arquivo parcial; a gravação é desfeita quando o lease expira e os blocos "
                "órfãos são apagados dos nós.",
                obtained, status, evidence, extra)
        finally:
            cl.close(); c.shutdown()

    def ft11(self):
        tid = "FT11"
        c, cl, ref = self.base_cluster(tid)
        try:
            vi = busiest_node(c)
            t_fail = now()
            c.kill_node(vi)
            new, failed_targets, errors = {}, 0, []
            k = 0
            h = hb(c)
            while not c.first_event("NODE_DECLARED_DEAD", t_fail, target_id=f"node{vi}") and now() - t_fail < h["dead"] + 30:
                k += 1
                data = os.urandom(self.file_mb * MB)
                p = f"/ft/{tid}/durante/{k:03d}.bin"
                try:
                    r = cl.put(p, data)
                    failed_targets += r["failed_targets"]
                    new[p] = sha256(data)
                except DFSError as exc:
                    errors.append(str(exc)[:120])
            c.wait_fully_replicated()
            allref = {**ref, **new}
            ver = verify_all(cl, allref)
            ok = not errors and ver["integrity_rate"] == 1.0
            self.record(
                tid, "RF3 / NF Tolerância", "Escritas durante uma falha ainda não detectada",
                f"SIGKILL em node{vi} e, até o controlador declará-lo MORTO, grava arquivos sem parar "
                "(o controlador ainda pode alocar réplicas no nó morto).",
                f"Escritas confirmadas com quórum W={c.cfg.get('write_quorum')} usando os outros destinos; depois da "
                "detecção, os arquivos novos são completados até N; 100% dos hashes.",
                f"escritas na janela={k}, sucesso={len(new)}, falhas={len(errors)}, destinos que falharam e foram "
                f"pulados={failed_targets}, integridade={ver['ok']}/{ver['total']}",
                "Passou" if ok else ("Parcial" if ver["integrity_rate"] == 1.0 else "Falhou"),
                f"falha {ts(t_fail)}; erros: {errors[:2]}",
                {"writes": k, "ok": len(new), "errors": errors, "failed_targets": failed_targets, "verify": ver})
        finally:
            cl.close(); c.shutdown()

    def run(self):
        tests = [self.ft01, self.ft02, self.ft03, self.ft04, self.ft05, self.ft06, self.ft07, self.ft08,
                 self.ft09, self.ft10, self.ft11]
        only = {x.strip().upper() for x in (self.ctx.args.only or "").split(",") if x.strip()}
        for fn in tests:
            tid = fn.__name__.upper()
            if only and tid not in only:
                continue
            print(f"\n=== {tid} ===", flush=True)
            try:
                fn()
            except Exception as exc:  # noqa: BLE001
                traceback.print_exc()
                self.record(tid, "—", fn.__doc__ or tid, "—", "—", f"erro na execução: {exc}", "Falhou", "ver log",
                            {"error": traceback.format_exc()})
        out = self.ctx.out
        prev = {}
        if only and (out / "ft_results.json").exists():
            prev = {r["id"]: r for r in json.loads((out / "ft_results.json").read_text(encoding="utf-8"))["table"]}
        merged = {**prev, **{r["id"]: r for r in self.table}}
        table = [merged[k] for k in sorted(merged)]
        write_json(out / "ft_results.json", {"environment": environment_info(), "config_overrides": self.ctx.overrides,
                                             "table": table})
        raw_prev = json.loads((out / "ft_raw.json").read_text(encoding="utf-8")) if only and (out / "ft_raw.json").exists() else {}
        write_json(out / "ft_raw.json", {**raw_prev, **self.raw})
        lines = ["# Testes de tolerância a falhas (FT01–FT11)", "",
                 "| ID | Requisito | Objetivo | Esperado | Obtido | Status | Evidência |", "|---|---|---|---|---|---|---|"]
        for r in table:
            lines.append("| " + " | ".join(str(r[k]).replace("|", "/") for k in
                                            ("id", "requisito", "objetivo", "esperado", "obtido", "status", "evidencia")) + " |")
        lines += ["", "Passos de cada teste: ver `ft_results.json` (campo `passos`). Logs: `logs/FTxx/`."]
        (out / "ft_table.md").write_text("\n".join(lines), encoding="utf-8")
        print(f"\nResumo FT: " + ", ".join(f"{r['id']}={r['status']}" for r in table))


# ===========================================================================
# E7 — Recuperação em escala
# ===========================================================================
def e7_once(ctx: Ctx, volume_mb: int, limit: int, nodes: int, file_mb: int, rep: int, verify: bool) -> Dict:
    name = f"E7/v{volume_mb}_l{limit}_n{nodes}_r{rep}"
    c = ctx.cluster(name, nodes, extra={"storage": {"max_concurrent_replications": limit}})
    cl = client_for(c)
    try:
        t_pop = now()
        ref = populate(cl, "/e7", volume_mb * MB, file_mb * MB, workers=4)
        pop_sec = now() - t_pop
        c.wait_fully_replicated()
        t0 = now()
        readers = LoadGenerator(c, ref, clients=2, file_size=file_mb * MB, write_ratio=0.0,
                                prefix="/e7/load", t0=t0).start()
        time.sleep(5)
        victim = busiest_node(c)
        res = fail_nodes_and_recover(c, [victim])
        time.sleep(1)
        gen = readers.stop()
        base = summarize_ops(readers.ops, 0, res["t_fail"] - t0)
        t_det = res["t_detect"][f"node{victim}"]
        during = summarize_ops(readers.ops, t_det - t0, (res["t_recovered"] or now()) - t0)
        ver = verify_all(cl, ref) if verify else None
        b, d = base["read"]["latency_mean_ms"], during["read"]["latency_mean_ms"]
        out = {
            "volume_MB": volume_mb, "limit": limit, "nodes": nodes, "rep": rep,
            "populate_sec": round(pop_sec, 2),
            **{k: res[k] for k in ("lost_volume_MB", "affected_chunks", "detection_max_sec", "recovery_total_sec",
                                   "repair_sec", "bytes_copied", "rereplication_MBps", "min_live_replicas_reached")},
            "client_read_latency_baseline_ms": b, "client_read_latency_during_repair_ms": d,
            "client_read_p95_baseline_ms": base["read"]["latency_p95_ms"],
            "client_read_p95_during_repair_ms": during["read"]["latency_p95_ms"],
            "client_latency_increase_pct": round((d - b) / b * 100, 1) if b and d else None,
            "client_read_MBps_baseline": base["read"]["throughput_MBps"],
            "client_read_MBps_during_repair": during["read"]["throughput_MBps"],
            "client_reads_during_repair": during["read"]["ops"],
            "integrity_rate": ver["integrity_rate"] if ver else None,
            "generator": gen,
        }
        write_csv(ctx.out / "logs" / name / "recovery_series.csv", res["samples"])
        print(f"  {name}: perdido {out['lost_volume_MB']} MB, detecção {out['detection_max_sec']}s, reparo "
              f"{out['repair_sec']}s, {out['rereplication_MBps']} MB/s, lat. cliente +{out['client_latency_increase_pct']}%",
              flush=True)
        return out
    finally:
        cl.close(); c.shutdown()


def run_e7(ctx: Ctx):
    a = ctx.args
    vols = [int(x) for x in a.volumes_mb.split(",")]
    limits = [int(x) for x in a.limits.split(",")]
    nodes = [int(x) for x in a.nodes.split(",")]
    mid_v, base_l, base_n = vols[len(vols) // 2], 3 if 3 in limits else limits[0], nodes[0]
    configs = []
    for v in vols:
        configs.append((v, base_l, base_n))
    for lim in limits:
        configs.append((mid_v, lim, base_n))
    for n in nodes:
        configs.append((mid_v, base_l, n))
    configs = list(dict.fromkeys(configs))
    runs = []
    for cfg in configs:
        for r in range(1, a.reps + 1 + (1 if a.discard_first else 0)):
            o = e7_once(ctx, *cfg, a.file_mb, r, verify=not a.no_verify)
            o["discarded"] = a.discard_first and r == 1
            runs.append(o)
            write_csv(ctx.out / "e7_runs.csv", runs)
    metrics = ["detection_max_sec", "repair_sec", "recovery_total_sec", "rereplication_MBps", "lost_volume_MB",
               "client_latency_increase_pct", "client_read_latency_during_repair_ms", "client_read_latency_baseline_ms"]
    summary = []
    for cfg in configs:
        rs = [r for r in runs if (r["volume_MB"], r["limit"], r["nodes"]) == cfg and not r["discarded"]]
        row = {"volume_MB": cfg[0], "limit": cfg[1], "nodes": cfg[2], "series": []}
        if cfg[1] == base_l and cfg[2] == base_n:
            row["series"].append("volume")
        if cfg[0] == mid_v and cfg[2] == base_n:
            row["series"].append("limit")
        if cfg[0] == mid_v and cfg[1] == base_l:
            row["series"].append("nodes")
        for m in metrics:
            row[m] = mean_ci95([r[m] for r in rs])
        row["integrity"] = min((r["integrity_rate"] for r in rs if r["integrity_rate"] is not None), default=None)
        summary.append(row)
    write_json(ctx.out / "e7_results.json", {"environment": environment_info(), "config_overrides": ctx.overrides,
                                             "params": vars(a), "summary": summary, "runs": runs})
    lines = ["# E7 — Recuperação em escala", "", f"Média ± IC 95% ({a.reps} repetições por configuração). "
             "Uma variável por vez: volume (limite e nós fixos), limite de cópias simultâneas (volume e nós fixos), "
             "número de nós (volume e limite fixos).", "",
             "| Série | Volume (MB) | Limite | Nós | Perdido no nó (MB) | Detecção (s) | Reparo (s) | Recuperação total (s) | "
             "Vazão re-replicação (MB/s) | Latência leitura cliente (+%) | Integridade |",
             "|---|---|---|---|---|---|---|---|---|---|---|"]
    for s in summary:
        lines.append(f"| {', '.join(s['series'])} | {s['volume_MB']} | {s['limit']} | {s['nodes']} | "
                     f"{fmt_ci(s['lost_volume_MB'], digits=1)} | {fmt_ci(s['detection_max_sec'])} | {fmt_ci(s['repair_sec'])} | "
                     f"{fmt_ci(s['recovery_total_sec'])} | {fmt_ci(s['rereplication_MBps'], digits=1)} | "
                     f"{fmt_ci(s['client_latency_increase_pct'], digits=1)} | {s['integrity']} |")
    (ctx.out / "e7_summary.md").write_text("\n".join(lines), encoding="utf-8")
    print("\n".join(lines))


# ===========================================================================
# E8 — Entrada de novos nós sob carga
# ===========================================================================
def e8_once(ctx: Ctx, rep: int) -> Dict:
    a = ctx.args
    name = f"E8/r{rep}"
    base_nodes = 5
    c = ctx.cluster(name, base_nodes, max_nodes=base_nodes + 1)
    cl = client_for(c)
    try:
        ref = populate(cl, "/e8/base", 20 * a.op_mb * MB, a.op_mb * MB)
        c.wait_fully_replicated()
        t0 = now()
        load = LoadGenerator(c, ref, clients=a.clients, file_size=a.op_mb * MB, write_ratio=a.write_ratio,
                             prefix="/e8/load", t0=t0).start()
        time.sleep(a.warm)
        new = base_nodes + 1
        t_spawn = now()
        c.start_node(new)
        reg = wait_until(lambda: c.first_event("NODE_REGISTERED", t_spawn, target_id=f"node{new}"), 60, 0.05,
                         desc="registro do nó novo")

        def first_data():
            st = c.status()
            n6 = next((n for n in st["nodes"] if n["node_id"] == f"node{new}"), None)
            return now() if n6 and n6["active_replicas"] > 0 else None
        t_data = wait_until(first_data, 120, 0.1, desc="primeiro bloco no nó novo")
        time.sleep(a.post)
        gen = load.stop()
        iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(t_data))
        share = c.query("""SELECT SUM(CASE WHEN r.node_id=? THEN 1 ELSE 0 END) AS mine, COUNT(*) AS total
                           FROM chunk_replicas r JOIN chunks ch ON ch.chunk_id=r.chunk_id
                           JOIN files f ON f.file_id=ch.file_id
                           WHERE r.status='ACTIVE' AND f.created_at >= ?""", (f"node{new}", iso))[0]
        st = c.status()
        before = summarize_ops(load.ops, max(0.0, t_spawn - t0 - a.warm + 3), t_spawn - t0)
        after = summarize_ops(load.ops, t_data - t0, t_data - t0 + a.post)
        join_win = summarize_ops(load.ops, t_spawn - t0, t_data - t0)
        out = {
            "rep": rep, "clients": a.clients,
            "discovery_sec": round(reg["_t"] - t_spawn, 3),
            "first_data_sec": round(t_data - t_spawn, 3),
            "new_node_replica_share_after_join": round(share["mine"] / share["total"], 4) if share["total"] else None,
            "fair_share": round(1 / (base_nodes + 1), 4),
            "new_node_replicas_end": next(n["active_replicas"] for n in st["nodes"] if n["node_id"] == f"node{new}"),
            "before": before, "during_join": join_win, "after": after,
            "lat_before_ms": before["all"]["latency_mean_ms"], "lat_after_ms": after["all"]["latency_mean_ms"],
            "p95_before_ms": before["all"]["latency_p95_ms"], "p95_after_ms": after["all"]["latency_p95_ms"],
            "MBps_before": before["all"]["throughput_MBps"], "MBps_after": after["all"]["throughput_MBps"],
            "errors": sum(1 for o in load.ops if not o["ok"]), "generator": gen,
            "t_spawn_rel": round(t_spawn - t0, 3), "t_register_rel": round(reg["_t"] - t0, 3),
            "t_first_data_rel": round(t_data - t0, 3),
        }
        write_csv(ctx.out / "logs" / name / "ops.csv", load.ops)
        print(f"  {name}: descoberto em {out['discovery_sec']}s, 1º dado em {out['first_data_sec']}s, "
              f"lat {out['lat_before_ms']}→{out['lat_after_ms']} ms, fatia do nó novo={out['new_node_replica_share_after_join']}",
              flush=True)
        return out
    finally:
        cl.close(); c.shutdown()


def run_e8(ctx: Ctx):
    a = ctx.args
    runs = [e8_once(ctx, r) for r in range(1, a.reps + 1)]
    keys = ["discovery_sec", "first_data_sec", "new_node_replica_share_after_join",
            "lat_before_ms", "lat_after_ms", "p95_before_ms", "p95_after_ms", "MBps_before", "MBps_after"]
    summary = {k: mean_ci95([r[k] for r in runs]) for k in keys}
    write_json(ctx.out / "e8_results.json", {"environment": environment_info(), "config_overrides": ctx.overrides,
                                             "params": vars(a), "summary": summary, "runs": runs})
    lines = ["# E8 — Entrada de novo nó sob carga", "",
             f"{a.clients} clientes, {int(a.write_ratio*100)}% escrita, operações de {a.op_mb} MB; média ± IC 95% "
             f"({a.reps} repetições).", "", "| Métrica | Valor |", "|---|---|"]
    labels = {"discovery_sec": "Tempo até ser descoberto (s, inclui iniciar o processo)",
              "first_data_sec": "Tempo até receber o 1º bloco (s)",
              "new_node_replica_share_after_join": "Fração das réplicas novas no nó novo",
              "lat_before_ms": "Latência média antes (ms)", "lat_after_ms": "Latência média depois (ms)",
              "p95_before_ms": "Latência p95 antes (ms)", "p95_after_ms": "Latência p95 depois (ms)",
              "MBps_before": "Vazão agregada antes (MB/s)", "MBps_after": "Vazão agregada depois (MB/s)"}
    for k in keys:
        lines.append(f"| {labels[k]} | {fmt_ci(summary[k], digits=3 if 'share' in k else 2)} |")
    lines += ["", f"Fatia justa esperada por nó com 6 nós: {runs[0]['fair_share']:.3f}. O sistema não faz rebalanceamento "
              "de dados antigos: o nó novo só recebe blocos novos (ver análise)."]
    (ctx.out / "e8_summary.md").write_text("\n".join(lines), encoding="utf-8")
    print("\n".join(lines))


# ===========================================================================
# E9 — Desempenho sob falha (linha do tempo)
# ===========================================================================
def buckets(ops: List[Dict], t_end: float, width: float = 1.0) -> List[Dict]:
    out = []
    t = 0.0
    while t + width <= t_end:  # descarta o último intervalo incompleto
        sel = [o for o in ops if t <= o["t"] < t + width]
        ok = [o for o in sel if o["ok"]]
        lat = [o["latency_ms"] for o in ok]
        out.append({"t": round(t, 2), "ops": len(sel), "ok": len(ok), "errors": len(sel) - len(ok),
                    "MBps": round(sum(o["bytes"] for o in ok) / 1e6 / width, 3),
                    "read_MBps": round(sum(o["bytes"] for o in ok if o["op"] == "read") / 1e6 / width, 3),
                    "write_MBps": round(sum(o["bytes"] for o in ok if o["op"] == "write") / 1e6 / width, 3),
                    "lat_mean_ms": round(sum(lat) / len(lat), 2) if lat else None,
                    "lat_p95_ms": round(percentile(lat, 95), 2) if lat else None})
        t += width
    return out


def e9_once(ctx: Ctx, rep: int) -> Dict:
    a = ctx.args
    name = f"E9/r{rep}"
    c = ctx.cluster(name, 5)
    cl = client_for(c)
    try:
        ref = populate(cl, "/e9/base", a.prefill_mb * MB, 4 * MB)
        c.wait_fully_replicated()
        t0 = now()
        load = LoadGenerator(c, ref, clients=a.clients, file_size=a.op_mb * MB, write_ratio=a.write_ratio,
                             prefix="/e9/load", t0=t0).start()
        time.sleep(a.pre)
        victim = busiest_node(c)
        res = fail_nodes_and_recover(c, [victim])
        t_rec = res["t_recovered"] or now()
        time.sleep(a.post)
        gen = load.stop()
        t_end = now() - t0
        tf, td, tr = res["t_fail"] - t0, res["t_detect"][f"node{victim}"] - t0, t_rec - t0
        phases = {"normal": summarize_ops(load.ops, 0, tf),
                  "falha_nao_detectada": summarize_ops(load.ops, tf, td),
                  "re_replicacao": summarize_ops(load.ops, td, max(tr, td + 1e-3)),
                  "pos_recuperacao": summarize_ops(load.ops, tr, t_end)}
        series = buckets(load.ops, t_end)
        status_series = [{**s, "t": round(s["t"] + tf, 3)} for s in res["samples"]]
        d = ctx.out / "logs" / name
        write_csv(d / "ops.csv", load.ops)
        write_csv(d / "timeline_1s.csv", series)
        write_csv(d / "replicas_timeline.csv", status_series)
        wrong = sum(1 for o in load.ops if o.get("hash_ok") is False)
        out = {"rep": rep, "victim": f"node{victim}", "t_fail": round(tf, 3), "t_detect": round(td, 3),
               "t_recovered": round(tr, 3), "t_end": round(t_end, 3),
               "detection_sec": round(td - tf, 3), "recovery_total_sec": round(tr - tf, 3),
               "lost_volume_MB": res["lost_volume_MB"], "wrong_hash_reads": wrong,
               "availability_fault_window": summarize_ops(load.ops, tf, tr)["all"]["availability"],
               "phases": phases, "generator": gen, "timeline": series, "replicas": status_series}
        print(f"  {name}: falha t={tf:.1f}s detecção t={td:.1f}s recuperado t={tr:.1f}s; vazão normal "
              f"{phases['normal']['all']['throughput_MBps']} MB/s, durante reparo "
              f"{phases['re_replicacao']['all']['throughput_MBps']} MB/s; hashes errados={wrong}", flush=True)
        return out
    finally:
        cl.close(); c.shutdown()


def run_e9(ctx: Ctx):
    a = ctx.args
    runs = [e9_once(ctx, r) for r in range(1, a.reps + 1)]
    phase_names = ["normal", "falha_nao_detectada", "re_replicacao", "pos_recuperacao"]
    summary = {}
    for ph in phase_names:
        summary[ph] = {
            m: mean_ci95([r["phases"][ph]["all"][m] for r in runs])
            for m in ("throughput_MBps", "ops_per_sec", "latency_mean_ms", "latency_p95_ms", "availability")}
        for kind in ("read", "write"):
            summary[ph][f"{kind}_latency_mean_ms"] = mean_ci95([r["phases"][ph][kind]["latency_mean_ms"] for r in runs])
            summary[ph][f"{kind}_availability"] = mean_ci95([r["phases"][ph][kind]["availability"] for r in runs])
    summary["detection_sec"] = mean_ci95([r["detection_sec"] for r in runs])
    summary["recovery_total_sec"] = mean_ci95([r["recovery_total_sec"] for r in runs])
    summary["availability_fault_window"] = mean_ci95([r["availability_fault_window"] for r in runs])
    summary["wrong_hash_reads_total"] = sum(r["wrong_hash_reads"] for r in runs)
    write_json(ctx.out / "e9_results.json", {"environment": environment_info(), "config_overrides": ctx.overrides,
                                             "params": vars(a), "summary": summary, "runs": runs})
    label = {"normal": "Operação normal", "falha_nao_detectada": "Nó fora do ar (não detectado)",
             "re_replicacao": "Durante a re-replicação", "pos_recuperacao": "Após a recuperação"}
    lines = ["# E9 — Desempenho sob falha", "",
             f"{a.clients} clientes, {int(a.write_ratio*100)}% escrita, operações de {a.op_mb} MB, {a.prefill_mb} MB "
             f"pré-carregados; média ± IC 95% ({a.reps} repetições).", "",
             "| Fase | Vazão (MB/s) | Ops/s | Latência média (ms) | Latência p95 (ms) | Disponibilidade |",
             "|---|---|---|---|---|---|"]
    for ph in phase_names:
        s = summary[ph]
        lines.append(f"| {label[ph]} | {fmt_ci(s['throughput_MBps'])} | {fmt_ci(s['ops_per_sec'])} | "
                     f"{fmt_ci(s['latency_mean_ms'], digits=1)} | {fmt_ci(s['latency_p95_ms'], digits=1)} | "
                     f"{fmt_ci(s['availability'], digits=4)} |")
    lines += ["", f"Detecção: {fmt_ci(summary['detection_sec'])} s · Recuperação total: "
              f"{fmt_ci(summary['recovery_total_sec'])} s · Disponibilidade na janela de falha: "
              f"{fmt_ci(summary['availability_fault_window'], digits=4)} · Leituras com hash errado: "
              f"{summary['wrong_hash_reads_total']}"]
    (ctx.out / "e9_summary.md").write_text("\n".join(lines), encoding="utf-8")
    print("\n".join(lines))


# ===========================================================================
def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("what", choices=["ft", "e7", "e8", "e9", "all"])
    p.add_argument("--quick", action="store_true", help="validação rápida (dados menores, heartbeat rápido, 2 reps)")
    p.add_argument("--fast-heartbeat", action="store_true", help="heartbeat 1s / suspeito 3s / morto 5s")
    p.add_argument("--reps", type=int, default=None)
    p.add_argument("--out", default=None)
    p.add_argument("--only", default="", help="FT: lista de testes, ex. FT01,FT05")
    p.add_argument("--skip-long", action="store_true", help="FT10 sem esperar o lease de 120 s")
    p.add_argument("--volumes-mb", default=None)
    p.add_argument("--limits", default="1,3,6")
    p.add_argument("--nodes", default="5,8")
    p.add_argument("--file-mb", type=int, default=8)
    p.add_argument("--discard-first", action="store_true")
    p.add_argument("--no-verify", action="store_true")
    p.add_argument("--clients", type=int, default=4)
    p.add_argument("--op-mb", type=int, default=1)
    p.add_argument("--write-ratio", type=float, default=0.3)
    p.add_argument("--warm", type=float, default=None)
    p.add_argument("--post", type=float, default=None)
    p.add_argument("--pre", type=float, default=None)
    p.add_argument("--prefill-mb", type=int, default=None)
    a = p.parse_args()
    q = a.quick
    a.reps = a.reps or (2 if q else 3)
    a.volumes_mb = a.volumes_mb or ("40,80" if q else "250,500,1000")
    if q:
        a.limits = "1,3" if a.limits == "1,3,6" else a.limits
        a.nodes = "5,6" if a.nodes == "5,8" else a.nodes
        a.file_mb = 4 if a.file_mb == 8 else a.file_mb
        a.skip_long = True
    a.warm = a.warm if a.warm is not None else (6 if q else 20)
    a.post = a.post if a.post is not None else (6 if q else 20)
    a.pre = a.pre if a.pre is not None else (6 if q else 20)
    a.prefill_mb = a.prefill_mb if a.prefill_mb is not None else (60 if q else 400)
    ctx = Ctx(a)
    print(f"Resultados em {ctx.out}", flush=True)
    if a.what in ("ft", "all"):
        FTSuite(ctx).run()
    if a.what in ("e7", "all"):
        run_e7(ctx)
    if a.what in ("e8", "all"):
        run_e8(ctx)
    if a.what in ("e9", "all"):
        run_e9(ctx)


if __name__ == "__main__":
    main()
