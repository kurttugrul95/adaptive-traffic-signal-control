"""Kosu ciktilarindan metrikleri cikarir, sabit ve adaptif modu karsilastirir.

Ornek: python analyze.py                 (tekrar 1,2,3 -> results/)
Metrikler: tripinfo (bitmemis yolculuklar dahil), olcum mesajlari (kuyruk) ve SUMO istatistikleri.
"""
import argparse
import csv
import json
import statistics
import xml.etree.ElementTree as ET
from pathlib import Path

from sumo_env import BASE_DIR, load_config

# anahtar, baslik, dusuk deger iyi mi
METRICS = [
    ("waiting_time_s", "Bekleme suresi (sn/arac)", True),
    ("queue_length", "Kuyruk (arac, 3 kavsak toplami)", True),
    ("travel_time_s", "Seyahat suresi (sn/arac)", True),
    ("time_loss_s", "Zaman kaybi (sn/arac)", True),
    ("stops", "Durus sayisi (arac basina)", True),
    ("mean_speed_mps", "Ortalama hiz (m/s)", False),
    ("throughput", "Tamamlanan yolculuk", False),
    ("not_inserted", "Aga giremeyen arac", True),
    ("teleports", "Isinlanma", True),
]


def run_metrics(run_dir):
    trips = ET.parse(run_dir / "tripinfo.xml").getroot().findall("tripinfo")
    value = lambda name: [float(t.get(name)) for t in trips]
    stats = ET.parse(run_dir / "statistics.xml").getroot()
    queues = {}
    with open(run_dir / "measurements.jsonl", encoding="utf-8") as handle:
        for line in handle:
            row = json.loads(line)
            queues[row["sim_time_s"]] = queues.get(row["sim_time_s"], 0) + row["queue_length"]
    return {
        "waiting_time_s": statistics.fmean(value("waitingTime")),
        "queue_length": statistics.fmean(queues.values()),
        "travel_time_s": statistics.fmean(value("duration")),
        "time_loss_s": statistics.fmean(value("timeLoss")),
        "stops": statistics.fmean(value("waitingCount")),
        "mean_speed_mps": sum(value("routeLength")) / sum(value("duration")),
        "throughput": sum(1 for t in trips if float(t.get("arrival")) >= 0),
        "not_inserted": int(stats.find("vehicles").get("waiting")),
        "teleports": int(stats.find("teleports").get("total")),
    }


def change_percent(fixed, adaptive):
    return (adaptive - fixed) / fixed * 100 if fixed else None


def collect(scenarios, repeats, root):
    rows = []
    for scenario in scenarios:
        for mode in ("fixed", "adaptive"):
            for repeat in repeats:
                run_id = f"{scenario}_{mode}_r{repeat}"
                rows.append({"run_id": run_id, "scenario": scenario, "control_mode": mode, "repeat": repeat,
                             **run_metrics(root / run_id)})
    return rows


def summarize(rows, scenarios):
    summary = []
    for scenario in scenarios:
        for key, label, lower_better in METRICS:
            values = {mode: [r[key] for r in rows if r["scenario"] == scenario and r["control_mode"] == mode]
                      for mode in ("fixed", "adaptive")}
            fixed, adaptive = (statistics.fmean(values[m]) for m in ("fixed", "adaptive"))
            change = change_percent(fixed, adaptive)
            summary.append({
                "scenario": scenario, "metric": key, "label": label, "lower_better": lower_better,
                "fixed_mean": round(fixed, 2), "fixed_std": round(statistics.pstdev(values["fixed"]), 2),
                "adaptive_mean": round(adaptive, 2), "adaptive_std": round(statistics.pstdev(values["adaptive"]), 2),
                "change_percent": None if change is None else round(change, 1),
            })
    return summary


def write_csv(path, rows):
    with open(path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def write_markdown(path, summary, scenarios, repeats):
    lines = ["# Sabit ve adaptif kontrol karsilastirmasi", "",
             f"Her deger {len(repeats)} tekrarin (SUMO tohumu {', '.join(map(str, repeats))}) ortalamasi "
             "± standart sapmadir. Degisim: (adaptif - sabit) / sabit.", ""]
    for scenario in scenarios:
        lines += [f"## {scenario}", "", "| Metrik | Sabit | Adaptif | Degisim | Yorum |", "|---|---|---|---|---|"]
        for row in (r for r in summary if r["scenario"] == scenario):
            change = row["change_percent"]
            if change is None:
                change_text, verdict = "-", "-"
            elif abs(change) < 1:  # %1'in altindaki farklar anlamli sayilmaz
                change_text, verdict = f"{change:+.1f}%", "degisim yok"
            else:
                change_text = f"{change:+.1f}%"
                verdict = "iyilesme" if (change < 0) == row["lower_better"] else "kotulesme"
            lines.append(f"| {row['label']} | {row['fixed_mean']} ± {row['fixed_std']} | "
                         f"{row['adaptive_mean']} ± {row['adaptive_std']} | {change_text} | {verdict} |")
        lines.append("")
    path.write_text("\n".join(lines), encoding="utf-8", newline="\n")


def write_chart(path, summary, scenarios):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    keys = ["waiting_time_s", "queue_length", "travel_time_s", "throughput"]
    titles = dict((k, label) for k, label, _ in METRICS)
    figure, axes = plt.subplots(2, 2, figsize=(11, 8))
    for axis, key in zip(axes.flat, keys):
        rows = [next(r for r in summary if r["scenario"] == s and r["metric"] == key) for s in scenarios]
        for offset, mode, name, color in ((-0.2, "fixed", "sabit", "#7f7f7f"), (0.2, "adaptive", "adaptif", "#1f77b4")):
            axis.bar([i + offset for i in range(len(scenarios))], [r[f"{mode}_mean"] for r in rows], 0.4,
                     yerr=[r[f"{mode}_std"] for r in rows], label=name, color=color, capsize=3)
        axis.set_xticks(range(len(scenarios)), scenarios)
        axis.set_title(titles[key])
    axes[0, 0].legend()
    figure.tight_layout()
    figure.savefig(path, dpi=110)


def main():
    config = load_config()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repeats", type=int, nargs="+", default=[1, 2, 3])
    parser.add_argument("--scenarios", nargs="+", default=list(config["scenarios"]))
    parser.add_argument("--out", default=str(BASE_DIR / "results"), help="sonuc klasoru")
    parser.add_argument("--root", default=str(BASE_DIR / "output"), help="kosu ciktilarinin klasoru")
    parser.add_argument("--no-chart", action="store_true")
    args = parser.parse_args()

    rows = collect(args.scenarios, args.repeats, Path(args.root))
    summary = summarize(rows, args.scenarios)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    write_csv(out / "runs.csv", [{k: round(v, 3) if isinstance(v, float) else v for k, v in r.items()} for r in rows])
    write_csv(out / "summary.csv", summary)
    write_markdown(out / "summary.md", summary, args.scenarios, args.repeats)
    if not args.no_chart:
        write_chart(out / "comparison.png", summary, args.scenarios)
    for row in summary:
        print(f"{row['scenario']:8s} {row['metric']:16s} sabit {row['fixed_mean']:9.2f}  adaptif "
              f"{row['adaptive_mean']:9.2f}  {row['change_percent']}%")


if __name__ == "__main__":
    main()
