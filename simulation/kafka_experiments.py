"""Deneyleri gercek veri platformu (Kafka + Spark + ClickHouse) uzerinden, siralı kosturur.

Neden her kosudan once sifirlama: Spark isi tek bir kuresel watermark kullanir. Bir kosu simulasyon saatini
1800'e tasiyinca, sonraki kosunun (saat yeniden 0'dan baslar) butun olcumleri "gec veri" sayilip atilir ve
gosterge uretilmez. Bu yuzden her kosudan once topic'ler silinip yeniden olusturulur ve Spark kapsayicisi
yeniden olusturulur (data-platform/spark/indicators_job.py degistirilmeden).
ClickHouse verisi korunur; sifirlama yalnizca Kafka ve Spark durumunu temizler.

Ornek (depo kokunden, platform ayaktayken):
  python simulation/kafka_experiments.py --compose-dir data-platform
"""
import argparse
import subprocess
import sys
import time
from pathlib import Path

from sumo_env import BASE_DIR, load_config


def compose(compose_dir, *args, check=True):
    command = ["docker", "compose", "--env-file", ".env", "--env-file", "config/platform.env", *args]
    return subprocess.run(command, cwd=compose_dir, capture_output=True, text=True, errors="replace", check=check)


def read_env(compose_dir):
    values = {}
    for name in ("config/platform.env", ".env"):
        for line in (Path(compose_dir) / name).read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                key, _, value = line.partition("=")
                values[key.strip()] = value.strip()
    return values


def purge_run(compose_dir, run_id, tables=("measurements", "indicators", "decisions")):
    """Bir kosunun ClickHouse satirlarini siler; yarim kalan kosu yeniden yapilinca kayit yinelenmesin."""
    env = read_env(compose_dir)
    for table in tables:
        subprocess.run(["docker", "exec", env.get("CLICKHOUSE_SERVICE", "clickhouse"), "clickhouse-client",
                        "--user", env["CLICKHOUSE_USER"], "--password", env["CLICKHOUSE_PASSWORD"],
                        "--database", env["CLICKHOUSE_DB"], "-q",
                        f"ALTER TABLE {table} DELETE WHERE run_id = '{run_id}' SETTINGS mutations_sync = 2"],
                       capture_output=True, check=True)


def wait_drained(compose_dir, run_id, quiet_s=30, limit_s=300):
    """ClickHouse'taki olcum+gosterge sayisi quiet_s boyunca degismeyene dek bekler (Spark yetissin)."""
    env = read_env(compose_dir)
    query = (f"SELECT (SELECT count() FROM measurements WHERE run_id='{run_id}') + "
             f"(SELECT count() FROM indicators WHERE run_id='{run_id}') * 1000 FORMAT TSV")
    last, since, started = None, time.time(), time.time()
    # Spark once olcumleri, gostergeleri daha gec yazar: gostergeler gorunene kadar "sabit" sayma
    while time.time() - started < limit_s:
        out = subprocess.run(["docker", "exec", "clickhouse", "clickhouse-client", "--user", env["CLICKHOUSE_USER"],
                              "--password", env["CLICKHOUSE_PASSWORD"], "--database", env["CLICKHOUSE_DB"], "-q", query],
                             capture_output=True, text=True).stdout.strip()
        if out != last:
            last, since = out, time.time()
        elif time.time() - since >= quiet_s and out and int(out) >= 17280 + 1000 * 170:
            return
        time.sleep(5)


def is_done(out_dir, mode):
    needed = ["statistics.xml", "measurements.jsonl"] + (["latency.csv", "decisions.jsonl"] if mode == "adaptive" else [])
    return all((out_dir / name).exists() and (out_dir / name).stat().st_size > 0 for name in needed) \
        and (out_dir / "done").exists()


def kafka_topics(*args):
    return subprocess.run(["docker", "exec", "kafka", "/opt/kafka/bin/kafka-topics.sh",
                           "--bootstrap-server", "localhost:9092", *args],
                          capture_output=True, text=True, errors="replace")


def reset_platform(compose_dir, topics):
    compose(compose_dir, "rm", "-sf", "spark")
    for topic in topics:
        kafka_topics("--delete", "--topic", topic)
    for _ in range(30):
        if not any(t in kafka_topics("--list").stdout for t in topics):
            break
        time.sleep(2)
    compose(compose_dir, "up", "-d", "spark")  # kafka-init topic'leri yeniden olusturur
    # Spark uc akisi da baslatinca bu uyariyi uc kez yazar
    for _ in range(90):
        logs = subprocess.run(["docker", "logs", "spark"], capture_output=True, text=True, errors="replace")
        if (logs.stdout + logs.stderr).count("spark.sql.adaptive.enabled is not supported") >= 3:
            time.sleep(5)
            return
        time.sleep(2)
    raise SystemExit("Spark akislari baslamadi (3 dakika)")


def main():
    config = load_config()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--compose-dir", required=True, help="data-platform klasoru (.env burada olmali)")
    parser.add_argument("--repeats", type=int, nargs="+", default=[1, 2, 3])
    parser.add_argument("--scenarios", nargs="+", default=list(config["scenarios"]))
    parser.add_argument("--modes", nargs="+", default=["fixed", "adaptive"])
    parser.add_argument("--duration", type=int, help="deneme icin kisaltilmis sure (sn)")
    parser.add_argument("--out-root", default=str(BASE_DIR / "output" / "kafka"))
    args = parser.parse_args()
    topics = [config["kafka"][k] for k in ("topic_measurements", "topic_indicators", "topic_decisions")]

    runs = [(s, m, r) for s in args.scenarios for m in args.modes for r in args.repeats]
    for index, (scenario, mode, repeat) in enumerate(runs, 1):
        started = time.time()
        run_id = f"{scenario}_{mode}_r{repeat}"
        out_dir = Path(args.out_root) / run_id
        if not args.duration and is_done(out_dir, mode):
            print(f"[{index}/{len(runs)}] ATLANDI {run_id} (zaten tamam)", flush=True)
            continue
        reset_platform(args.compose_dir, topics)
        purge_run(args.compose_dir, run_id)
        command = [sys.executable, str(BASE_DIR / "run_sim.py"), "--scenario", scenario, "--mode", mode,
                   "--repeat", str(repeat), "--sink", "kafka", "--out", str(out_dir)]
        if args.duration:
            command += ["--duration", str(args.duration)]
        result = subprocess.run(command, capture_output=True, text=True, errors="replace")
        last = result.stdout.strip().splitlines()[-1:] or [""]
        status = "TAMAM" if result.returncode == 0 else "HATA"
        print(f"[{index}/{len(runs)}] {status} {last[0].split(', ciktilar')[0]} ({time.time() - started:.0f} sn)", flush=True)
        if result.returncode:
            print(result.stderr[-800:])
            raise SystemExit(1)
        wait_drained(args.compose_dir, run_id)  # sifirlamadan once Spark butun pencereleri yazsin
        (out_dir / "done").write_text("tamam\n", encoding="utf-8")


if __name__ == "__main__":
    main()
