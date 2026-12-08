"""
Prati propusnost Flink job-a preko REST API-ja (http://localhost:8081) i upisuje u CSV:
broj obradjenih slogova u sekundi na izvoru (numRecordsOutPerSecond) i na prozorima.
  python p2/flink_metrics.py --rest http://jobmanager:8081 --label rate5000
"""
import argparse
import csv
import json
import os
import time
import urllib.request


def get(url):
    return json.load(urllib.request.urlopen(url, timeout=10))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rest", default="http://jobmanager:8081")
    p.add_argument("--out", default="results/p2_flink_metrics.csv")
    p.add_argument("--period", type=int, default=5)
    p.add_argument("--label", default="flink")
    a = p.parse_args()
    jobs = [j for j in get(f"{a.rest}/jobs")["jobs"] if j["status"] == "RUNNING"]
    if not jobs:
        raise SystemExit("Nema pokrenutog Flink job-a")
    jid = jobs[0]["id"]
    verts = get(f"{a.rest}/jobs/{jid}")["vertices"]
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    new = not os.path.exists(a.out)
    with open(a.out, "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["label", "ts", "vertex", "records_in_per_sec", "records_out_per_sec", "busy_ms_per_sec"])
        print(f"Pratim job {jid}: {[v['name'][:40] for v in verts]}")
        while True:
            for v in verts:
                q = "numRecordsInPerSecond,numRecordsOutPerSecond,busyTimeMsPerSecond"
                try:
                    ms = get(f"{a.rest}/jobs/{jid}/vertices/{v['id']}/subtasks/metrics?get={q}&agg=sum,max")
                except Exception as e:  # noqa: BLE001
                    print("greska:", e)
                    continue
                d = {m["id"]: m for m in ms}
                w.writerow([a.label, int(time.time()), v["name"][:60],
                            round(d.get("numRecordsInPerSecond", {}).get("sum", 0), 1),
                            round(d.get("numRecordsOutPerSecond", {}).get("sum", 0), 1),
                            round(d.get("busyTimeMsPerSecond", {}).get("max", 0), 1)])
            f.flush()
            time.sleep(a.period)


if __name__ == "__main__":
    main()
