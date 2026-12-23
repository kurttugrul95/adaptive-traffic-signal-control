"""Uctan uca gecikme ve islenen kayit/saniye: Developer B'nin ClickHouse tablolarindan okunur.

Ornek (data-platform calisirken):
  CLICKHOUSE_PASSWORD=... python pipeline_metrics.py --out results_kafka

Tanimlar (contracts/messages.md bolum 7):
  uctan uca gecikme = applied_ts_ms - source_max_event_ts_ms   (yalniz `switch` kararlari uygulanir)
  Spark isleme suresi = produced_ts_ms - max_event_ts_ms       (her gosterge)
  kayit/saniye = olcum sayisi / (son gosterge uretimi - ilk olcum zamani)
"""
import argparse
import csv
import json
import os
import urllib.parse
import urllib.request
from pathlib import Path

from sumo_env import BASE_DIR, load_config


def query(args, sql):
    url = f"{args.url}/?database={args.database}&default_format=JSON&query={urllib.parse.quote(sql)}"
    request = urllib.request.Request(url, headers={"X-ClickHouse-User": args.user,
                                                   "X-ClickHouse-Key": os.environ["CLICKHOUSE_PASSWORD"]})
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.load(response)["data"]


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default="http://localhost:8123")
    parser.add_argument("--database", default="traffic")
    parser.add_argument("--user", default="traffic_user")
    parser.add_argument("--out", default=str(BASE_DIR / "results_kafka"))
    parser.add_argument("--run-prefix", default="", help="yalniz bu onekle baslayan run_id'ler")
    args = parser.parse_args()
    where = f"WHERE run_id LIKE '{args.run_prefix}%'"

    spark = {r["run_id"]: r for r in query(args, f"""
        SELECT run_id, count() AS indicators, round(avg(spark_latency_ms)) AS spark_avg_ms,
               round(quantile(0.95)(spark_latency_ms)) AS spark_p95_ms, max(spark_latency_ms) AS spark_max_ms,
               max(produced_ts_ms) AS last_produced_ms
        FROM indicators {where} GROUP BY run_id""")}
    records = {r["run_id"]: r for r in query(args, f"""
        SELECT run_id, count() AS records, min(event_ts_ms) AS first_event_ms
        FROM measurements {where} GROUP BY run_id""")}
    decisions = {r["run_id"]: r for r in query(args, f"""
        SELECT run_id, count() AS decisions, countIf(decision = 'switch') AS switches,
               round(avg(end_to_end_latency_ms)) AS e2e_avg_ms,
               round(quantile(0.95)(end_to_end_latency_ms)) AS e2e_p95_ms,
               max(end_to_end_latency_ms) AS e2e_max_ms
        FROM decisions {where} GROUP BY run_id""")}

    rows = []
    for run_id in sorted(records):
        rec, sp, dec = records[run_id], spark.get(run_id, {}), decisions.get(run_id, {})
        seconds = (int(sp["last_produced_ms"]) - int(rec["first_event_ms"])) / 1000 if sp else None
        rows.append({
            "run_id": run_id, "records": int(rec["records"]), "indicators": sp.get("indicators"),
            "spark_avg_ms": sp.get("spark_avg_ms"), "spark_p95_ms": sp.get("spark_p95_ms"),
            "spark_max_ms": sp.get("spark_max_ms"),
            "decisions": dec.get("decisions"), "switches": dec.get("switches"),
            "e2e_avg_ms": dec.get("e2e_avg_ms"), "e2e_p95_ms": dec.get("e2e_p95_ms"),
            "e2e_max_ms": dec.get("e2e_max_ms"),
            "records_per_s": round(int(rec["records"]) / seconds, 1) if seconds else None,
        })
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    with open(out / "pipeline.csv", "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    for row in rows:
        print(row)


if __name__ == "__main__":
    main()
