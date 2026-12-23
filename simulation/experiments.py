"""Butun senaryolari sabit ve adaptif modda, tekrarlarla kosturur.

Ornek: python experiments.py --sink file            (3 senaryo x 2 mod x 3 tekrar = 18 kosu)
Kafka ile calisirken --jobs 1 kullanin; paralel kosular gecikme olcumunu bozar.
"""
import argparse
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from sumo_env import BASE_DIR, load_config


def main():
    config = load_config()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sink", default="kafka", choices=["kafka", "file"])
    parser.add_argument("--repeats", type=int, nargs="+", default=[1, 2, 3], help="tekrar numaralari (SUMO tohumlari)")
    parser.add_argument("--scenarios", nargs="+", default=list(config["scenarios"]))
    parser.add_argument("--modes", nargs="+", default=["fixed", "adaptive"])
    parser.add_argument("--jobs", type=int, default=None)
    parser.add_argument("--out-root", default=str(BASE_DIR / "output"), help="kosu ciktilarinin klasoru")
    args = parser.parse_args()
    jobs = args.jobs or (1 if args.sink == "kafka" else 4)

    runs = [(s, m, r) for s in args.scenarios for m in args.modes for r in args.repeats]

    def run(job):
        scenario, mode, repeat = job
        result = subprocess.run(
            [sys.executable, str(BASE_DIR / "run_sim.py"), "--scenario", scenario, "--mode", mode,
             "--repeat", str(repeat), "--sink", args.sink,
             "--out", str(Path(args.out_root) / f"{scenario}_{mode}_r{repeat}")],
            capture_output=True, text=True, errors="replace")
        lines = result.stdout.strip().splitlines()
        if result.returncode:
            return job, False, result.stderr[-800:]
        return job, True, lines[-1] if lines else ""

    failed = 0
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        for job, ok, text in pool.map(run, runs):
            failed += not ok
            print(("TAMAM " if ok else "HATA  ") + text if ok else f"HATA {job}: {text}")
    if failed:
        raise SystemExit(f"{failed} kosu basarisiz")


if __name__ == "__main__":
    main()
