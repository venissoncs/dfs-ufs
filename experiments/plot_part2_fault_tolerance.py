"""
PARTE 2 — Filipe de Carvalho Godoy
Gera os gráficos dos testes de falha e dos experimentos E7, E8 e E9 a partir dos JSON/CSV
produzidos por run_part2_fault_tolerance.py. Barras mostram média com IC 95% (t-Student).

Uso: python experiments/plot_part2_fault_tolerance.py [--dir experiments/part2_results/p2_fault_tolerance]
Requer matplotlib (pip install matplotlib).
"""
import argparse
import csv
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
EVENT = "#444444"

plt.rcParams.update({
    "font.size": 10, "axes.edgecolor": "#bbbbbb", "axes.labelcolor": INK2, "xtick.color": INK2,
    "ytick.color": INK2, "axes.titlesize": 11, "axes.titleweight": "bold", "axes.titlecolor": INK,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "axes.spines.top": False, "axes.spines.right": False, "legend.frameon": False, "figure.dpi": 130,
})


def load(path: Path):
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def read_csv(path: Path):
    if not path.exists():
        return []
    with open(path, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def fnum(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def events(ax, marks, top=True):
    """Linhas verticais rotuladas: identidade pelo rótulo, não pela cor."""
    for x, label in marks:
        if x is None:
            continue
        ax.axvline(x, color=EVENT, linestyle="--", linewidth=1)
        if top:
            ax.annotate(label, (x, 1.0), xycoords=("data", "axes fraction"), xytext=(3, -2),
                        textcoords="offset points", va="top", fontsize=8.5, color=INK)


def bars_ci(ax, labels, stats, color=BLUE, unit="", digits=1):
    xs = range(len(labels))
    means = [s["mean"] if s and s.get("mean") is not None else 0 for s in stats]
    cis = [s["ci95"] if s and s.get("ci95") is not None else 0 for s in stats]
    ax.bar(xs, means, width=0.55, color=color, edgecolor="white", linewidth=2, zorder=2)
    ax.errorbar(xs, means, yerr=cis, fmt="none", ecolor=INK, elinewidth=1.2, capsize=4, zorder=3)
    for x, m, c in zip(xs, means, cis):
        ax.annotate(f"{m:.{digits}f}{unit}", (x, m + c), xytext=(0, 3), textcoords="offset points",
                    ha="center", va="bottom", fontsize=8.5, color=INK)
    ax.set_xticks(list(xs))
    ax.set_xticklabels(labels)
    ax.grid(axis="x", visible=False)
    ax.margins(y=0.18)
    ax.set_ylim(bottom=0)


def plot_e9(d: Path, out: Path):
    data = load(d / "e9_results.json")
    if not data:
        return []
    files = []
    for run in data["runs"]:
        rep = run["rep"]
        tl = run["timeline"]
        reps = run["replicas"]
        t = [b["t"] for b in tl]
        fig, axes = plt.subplots(3, 1, figsize=(10, 8), sharex=True,
                                 gridspec_kw={"height_ratios": [3, 3, 1.6]})
        marks = [(run["t_fail"], "falha"), (run["t_detect"], "detecção"), (run["t_recovered"], "recuperado")]
        ax = axes[0]
        ax.plot(t, [b["read_MBps"] for b in tl], color=BLUE, linewidth=2, label="leitura")
        ax.plot(t, [b["write_MBps"] for b in tl], color=ORANGE, linewidth=2, label="escrita")
        ax.set_ylabel("Vazão (MB/s)")
        ax.set_title(f"E9 — Desempenho sob falha de {run['victim']} (repetição {rep})", loc="left")
        ax.legend(loc="lower right", bbox_to_anchor=(1, 1.0), ncols=2)
        events(ax, marks)
        ax = axes[1]
        ax.plot(t, [b["lat_mean_ms"] for b in tl], color=BLUE, linewidth=2, label="média")
        ax.plot(t, [b["lat_p95_ms"] for b in tl], color=ORANGE, linewidth=2, label="p95")
        ax.set_ylabel("Latência (ms)")
        ax.legend(loc="upper left", ncols=2)
        events(ax, marks, top=False)
        ax = axes[2]
        n_rep = max([r["min_live_real"] for r in reps] or [3])
        xs = [0.0, run["t_fail"]] + [r["t"] for r in reps]
        ys = [n_rep, n_rep] + [r["min_live_real"] for r in reps]
        ax.step(xs, ys, where="post", color=BLUE, linewidth=2)
        ax.set_ylabel("Mín. réplicas\nvivas")
        ax.set_xlabel("Tempo desde o início da carga (s)")
        ax.set_yticks([0, 1, 2, 3])
        ax.set_ylim(-0.2, 3.4)
        events(ax, marks, top=False)
        ax.set_xlim(0, run["t_end"])
        fig.tight_layout()
        f = out / f"e9_timeline_rep{rep}.png"
        fig.savefig(f)
        plt.close(fig)
        files.append(f)

    s = data["summary"]
    phases = ["normal", "falha_nao_detectada", "re_replicacao", "pos_recuperacao"]
    labels = ["normal", "nó fora\n(não detectado)", "re-replicação", "após\nrecuperação"]
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8))
    bars_ci(axes[0], labels, [s[p]["throughput_MBps"] for p in phases], BLUE)
    axes[0].set_title("Vazão agregada por fase (MB/s)", loc="left")
    bars_ci(axes[1], labels, [s[p]["latency_p95_ms"] for p in phases], BLUE, digits=0)
    axes[1].set_title("Latência p95 por fase (ms)", loc="left")
    fig.text(0.01, 0.01, f"Média ± IC 95%, n={s['normal']['throughput_MBps']['n']} repetições", fontsize=8, color=INK2)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    f = out / "e9_phases.png"
    fig.savefig(f)
    plt.close(fig)
    return files + [f]


def plot_e7(d: Path, out: Path):
    data = load(d / "e7_results.json")
    if not data:
        return []
    summ = data["summary"]
    fig, axes = plt.subplots(1, 3, figsize=(12, 3.8))
    ser = sorted([s for s in summ if "volume" in s["series"]], key=lambda s: s["volume_MB"])
    bars_ci(axes[0], [f"{s['volume_MB']} MB" for s in ser], [s["repair_sec"] for s in ser])
    axes[0].set_title("Tempo de reparo × volume total", loc="left")
    axes[0].set_ylabel("Reparo após detecção (s)")
    ser = sorted([s for s in summ if "limit" in s["series"]], key=lambda s: s["limit"])
    bars_ci(axes[1], [f"limite {s['limit']}" for s in ser], [s["rereplication_MBps"] for s in ser])
    axes[1].set_title("Vazão de re-replicação × limite", loc="left")
    axes[1].set_ylabel("MB/s")
    ser = sorted([s for s in summ if "nodes" in s["series"]], key=lambda s: s["nodes"])
    bars_ci(axes[2], [f"{s['nodes']} nós" for s in ser], [s["repair_sec"] for s in ser])
    axes[2].set_title("Tempo de reparo × nº de nós", loc="left")
    axes[2].set_ylabel("Reparo após detecção (s)")
    n = summ[0]["repair_sec"]["n"]
    fig.text(0.01, 0.01, f"Média ± IC 95%, n={n} repetições. Detecção (constante, ~timeout) não incluída.",
             fontsize=8, color=INK2)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    f1 = out / "e7_recovery.png"
    fig.savefig(f1)
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(6.5, 3.8))
    ser = sorted([s for s in summ if "volume" in s["series"]], key=lambda s: s["volume_MB"])
    bars_ci(ax, [f"{s['volume_MB']} MB" for s in ser], [s["client_latency_increase_pct"] for s in ser], BLUE, "%")
    ax.set_title("Impacto no cliente: aumento da latência de leitura\ndurante o reparo", loc="left")
    ax.set_ylabel("Aumento vs. antes da falha (%)")
    fig.tight_layout()
    f2 = out / "e7_client_impact.png"
    fig.savefig(f2)
    plt.close(fig)
    return [f1, f2]


def plot_e8(d: Path, out: Path):
    data = load(d / "e8_results.json")
    if not data:
        return []
    run = data["runs"][0]
    ops = read_csv(d / "logs" / "E8" / f"r{run['rep']}" / "ops.csv")
    files = []
    if ops:
        width = 1.0
        end = max(fnum(o["t"]) for o in ops)
        t, mean, p95 = [], [], []
        k = 0.0
        while k < end:
            lat = sorted(fnum(o["latency_ms"]) for o in ops if k <= fnum(o["t"]) < k + width and o["ok"] == "True")
            if lat:
                t.append(k)
                mean.append(sum(lat) / len(lat))
                p95.append(lat[int(0.95 * (len(lat) - 1))])
            k += width
        fig, ax = plt.subplots(figsize=(10, 3.8))
        ax.plot(t, mean, color=BLUE, linewidth=2, label="média")
        ax.plot(t, p95, color=ORANGE, linewidth=2, label="p95")
        events(ax, [(run["t_spawn_rel"], "nó iniciado"), (run["t_first_data_rel"], "1º bloco")])
        ax.set_title("E8 — Latência das operações com a entrada de node6 (repetição 1)", loc="left", pad=14)
        ax.set_xlabel("Tempo desde o início da carga (s)")
        ax.set_ylabel("Latência (ms)")
        ax.legend(loc="lower right", bbox_to_anchor=(1, 1.0), ncols=2)
        fig.tight_layout()
        f = out / "e8_timeline.png"
        fig.savefig(f)
        plt.close(fig)
        files.append(f)
    s = data["summary"]
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8))
    bars_ci(axes[0], ["antes", "depois"], [s["lat_before_ms"], s["lat_after_ms"]], BLUE, digits=0)
    axes[0].set_title("Latência média (ms)", loc="left")
    bars_ci(axes[1], ["antes", "depois"], [s["MBps_before"], s["MBps_after"]], BLUE)
    axes[1].set_title("Vazão agregada (MB/s)", loc="left")
    fig.text(0.01, 0.01, f"Média ± IC 95%, n={s['lat_before_ms']['n']} repetições", fontsize=8, color=INK2)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    f = out / "e8_before_after.png"
    fig.savefig(f)
    plt.close(fig)
    return files + [f]


def plot_ft(d: Path, out: Path):
    raw = load(d / "ft_raw.json")
    if not raw or "FT01" not in raw or not raw["FT01"].get("samples"):
        return []
    r = raw["FT01"]
    s = r["samples"]
    t_det = r["t_detect"][r["victims"][0]] - r["t_fail"]
    fig, ax = plt.subplots(figsize=(9, 3.4))
    ax.step([x["t"] for x in s], [x["min_live_real"] for x in s], where="post", color=BLUE, linewidth=2,
            label="réplicas realmente vivas")
    ax.step([x["t"] for x in s], [x["min_live_controller_view"] for x in s], where="post", color=ORANGE,
            linewidth=2, linestyle=(0, (4, 2)), label="visão do controlador")
    events(ax, [(0, "falha"), (t_det, "detecção"), (r["recovery_total_sec"], "recuperado")])
    ax.set_yticks([0, 1, 2, 3])
    ax.set_ylim(-0.2, 3.5)
    ax.set_xlabel("Tempo desde a falha (s)")
    ax.set_ylabel("Mín. réplicas por bloco")
    ax.set_title("FT01 — Janela de vulnerabilidade após o crash de um nó", loc="left", pad=14)
    ax.legend(loc="lower right")
    fig.tight_layout()
    f = out / "ft01_vulnerability_window.png"
    fig.savefig(f)
    plt.close(fig)
    return [f]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--dir", default=str(Path(__file__).resolve().parent / "part2_results" / "p2_fault_tolerance"))
    a = p.parse_args()
    d = Path(a.dir)
    out = d / "charts"
    out.mkdir(parents=True, exist_ok=True)
    made = plot_ft(d, out) + plot_e7(d, out) + plot_e8(d, out) + plot_e9(d, out)
    for f in made:
        print(f"gerado: {f}")


if __name__ == "__main__":
    main()
