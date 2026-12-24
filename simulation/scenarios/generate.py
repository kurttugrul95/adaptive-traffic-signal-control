"""Senaryolarin rota dosyalarini uretir: python scenarios/generate.py [senaryo ...]

Uretilen <senaryo>.rou.xml dosyalari Git'te durur; sabit ve adaptif kosular ayni dosyayi kullanir.
"""
import re
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from sumo_env import BASE_DIR, load_config, sumo_binary, sumo_home  # noqa: E402

OUT_DIR = BASE_DIR / "scenarios"


def run(command):
    result = subprocess.run(command, capture_output=True, text=True, errors="replace")
    if result.returncode:
        raise SystemExit(f"Komut basarisiz: {command[:2]}\n{result.stderr[-2000:]}")


def write_without_comments(source, target):
    """SUMO araclari basliga yerel dosya yollari yazar; Git'e girmemesi icin yorumlari atar."""
    text = re.sub(r"<!--.*?-->\s*", "", source.read_text(encoding="utf-8"), flags=re.S)
    target.write_text(text, encoding="utf-8", newline="\n")
    return text


def make_plan(config, scenario, key, program):
    """Bir senaryonun talebinden sabit sureli (Webster) isik planini hesaplar."""
    network = str(BASE_DIR / config["simulation"]["network"])
    with tempfile.TemporaryDirectory() as tmp:
        plan = Path(tmp) / "plan.add.xml"
        run([sys.executable, str(sumo_home() / "tools" / "tlsCycleAdaptation.py"),
             "-n", network, "-r", str(OUT_DIR / f"{scenario}.rou.xml"), "-o", str(plan), "-p", program])
        text = write_without_comments(plan, BASE_DIR / config["simulation"][key])
    print(f"plan {program}: {text.count('<tlLogic ')} kavsak -> {config['simulation'][key]}")


def generate(name, config):
    demand = config["demand"]
    scenario = config["scenarios"][name]
    network = str(BASE_DIR / config["simulation"]["network"])
    duration = config["simulation"]["duration_s"]
    target = OUT_DIR / f"{name}.rou.xml"

    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        base = tmp / "base.rou.xml"
        run([sys.executable, str(sumo_home() / "tools" / "randomTrips.py"),
             "-n", network, "-o", str(tmp / "trips.xml"), "-r", str(base),
             "-e", str(duration), "-p", str(scenario["period_s"]),
             "--seed", str(demand["seed"]), "--fringe-factor", str(demand["fringe_factor"]),
             "--min-distance", str(demand["min_distance_m"]),
             "--prefix", "bg", "--validate"])
        inputs = [base]
        if "surge" in scenario:
            flows = tmp / "surge.flows.xml"
            lines = ["<routes>"]
            for index, flow in enumerate(scenario["surge"]):
                lines.append(
                    f'<flow id="surge{index}" from="{flow["from"]}" to="{flow["to"]}" '
                    f'begin="{scenario["surge_begin_s"]}" end="{scenario["surge_end_s"]}" '
                    f'vehsPerHour="{flow["vehs_per_hour"]}"/>')
            lines.append("</routes>")
            flows.write_text("\n".join(lines), encoding="utf-8")
            inputs.append(flows)
        merged = tmp / "merged.rou.xml"
        run([sumo_binary("duarouter"), "-n", network,
             "-r", ",".join(str(p) for p in inputs), "-o", str(merged),
             "--alternatives-output", str(tmp / "alt.xml"), "--seed", str(demand["seed"])])
        text = write_without_comments(merged, target)
    return name, text.count("<vehicle ")


def main():
    config = load_config()
    names = sys.argv[1:] or list(config["scenarios"])
    with ThreadPoolExecutor() as pool:
        for name, vehicles in pool.map(lambda n: generate(n, config), names):
            print(f"{name}: {vehicles} arac -> scenarios/{name}.rou.xml")
    if "normal" in names:
        make_plan(config, "normal", "fixed_plan", "fixed")
    if "yogun_1" in names:
        make_plan(config, "yogun_1", "high_plan", "high")


if __name__ == "__main__":
    main()
