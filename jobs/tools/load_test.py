"""Load test: drive the feed in rate steps and measure what the running job does with each.

Runs on the host, from the repository folder, with the streaming job already running,
because the generator stands in for the storefront and writes where the storefront would.
For each step it runs event_generator.py, samples the containers' CPU and memory, waits
until every landed file is loaded, then reads per-file landed-to-queryable times from
ingested_files. It stops after the first step where a file takes longer than 30 seconds.

    python3 jobs/tools/load_test.py --landing ~/kloudkart-5b/landing \
        --steps normal flash 80 160 320 640 1280 2560 5120 --minutes 3 \
        --out evidence/load_test.csv

A step is "normal" (the generator's own pacing), "flash" (its --flash-sale pacing) or a
number of events per second passed to --rate.
"""

import argparse
import csv
import re
import statistics
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

FRESHNESS_TARGET_SECONDS = 30
COHORT = "cohort_1"
STATS_SAMPLE_SECONDS = 2
DRAIN_POLL_SECONDS = 5
GENERATOR_SUMMARY = re.compile(r"(\d+) file\(s\), (\d+) row\(s\) written")
# psql reads the credentials from the db container's own environment, so none pass here
PSQL = ["docker", "compose", "exec", "-T", "db", "sh", "-c",
        'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -F "|" -v ON_ERROR_STOP=1']

STEP_SQL = """
SELECT count(*), coalesce(sum(rows_read), 0),
       percentile_disc(0.5) WITHIN GROUP (ORDER BY seconds),
       percentile_disc(0.95) WITHIN GROUP (ORDER BY seconds),
       max(seconds), count(*) FILTER (WHERE seconds > {target})
FROM (SELECT rows_read, extract(epoch FROM loaded_at - file_landed_at)::numeric(9,1) AS seconds
      FROM ingested_files
      WHERE file_landed_at >= '{start}' AND file_landed_at < '{end}') AS step_files;
SELECT count(*), coalesce(percentile_disc(0.5) WITHIN GROUP (ORDER BY duration_ms), 0),
       coalesce(max(duration_ms), 0), coalesce(max(input_rows), 0)
FROM stream_progress
WHERE query_name = 'events' AND input_rows > 0
  AND batch_started_at >= '{start}' AND batch_started_at < '{drained}';
"""

COLUMNS = ["step", "asked_rate", "minutes", "started_utc", "files", "rows_generated",
           "rows_loaded", "achieved_rate", "latency_median_s", "latency_p95_s",
           "latency_max_s", "files_over_30s", "drain_s", "batches", "batch_median_s",
           "batch_max_s", "batch_max_rows", "spark_cpu_avg_pct", "spark_cpu_peak_pct",
           "spark_mem_peak_mib", "db_cpu_avg_pct", "db_cpu_peak_pct"]


def run_sql(sql):
    result = subprocess.run(PSQL, input=sql, capture_output=True, text=True, check=True)
    return [line.split("|") for line in result.stdout.splitlines() if line]


def landed_files(landing):
    # hidden .events_*.csv.partial files are still being written; they are not landed yet
    return sum(1 for _ in landing.glob("events_*.csv"))


def loaded_files():
    return int(run_sql("SELECT count(*) FROM ingested_files;")[0][0])


def wait_until_drained(landing, timeout_seconds):
    """Seconds until every landed file is loaded, or None if the job never caught up."""
    started = time.monotonic()
    while time.monotonic() - started < timeout_seconds:
        if loaded_files() >= landed_files(landing):
            return time.monotonic() - started
        time.sleep(DRAIN_POLL_SECONDS)
    return None


def container_id(service):
    result = subprocess.run(["docker", "compose", "ps", "-q", service],
                            capture_output=True, text=True, check=True)
    return result.stdout.strip()


def mebibytes(text):
    """docker stats memory such as '2.007GiB' or '512MiB', in MiB."""
    number, unit = re.fullmatch(r"([\d.]+)\s*([KMG]i?B|B)", text.strip()).groups()
    scale = {"B": 1 / 2**20, "KiB": 1 / 1024, "KB": 1 / 1024, "MiB": 1, "MB": 1,
             "GiB": 1024, "GB": 1024}
    return float(number) * scale[unit]


class ResourceSampler(threading.Thread):
    """Samples docker stats for the spark and db containers until stopped."""

    def __init__(self):
        super().__init__(daemon=True)
        self.ids = {"spark": container_id("spark"), "db": container_id("db")}
        self.cpu = {"spark": [], "db": []}
        self.spark_mem = []
        self.stopping = threading.Event()

    def run(self):
        command = ["docker", "stats", "--no-stream", "--format",
                   "{{.ID}}|{{.CPUPerc}}|{{.MemUsage}}", *self.ids.values()]
        while not self.stopping.is_set():
            output = subprocess.run(command, capture_output=True, text=True).stdout
            for line in output.splitlines():
                short_id, cpu, memory = line.split("|")
                for service, full_id in self.ids.items():
                    if full_id.startswith(short_id):
                        self.cpu[service].append(float(cpu.rstrip("%")))
                        if service == "spark":
                            self.spark_mem.append(mebibytes(memory.split("/")[0]))
            self.stopping.wait(STATS_SAMPLE_SECONDS)

    def summary(self):
        def average(values):
            return round(statistics.fmean(values), 1) if values else 0.0
        return {"spark_cpu_avg_pct": average(self.cpu["spark"]),
                "spark_cpu_peak_pct": max(self.cpu["spark"], default=0.0),
                "spark_mem_peak_mib": round(max(self.spark_mem, default=0.0)),
                "db_cpu_avg_pct": average(self.cpu["db"]),
                "db_cpu_peak_pct": max(self.cpu["db"], default=0.0)}


def generator_command(step, landing, minutes):
    command = [sys.executable, "event_generator.py", "--cohort", COHORT,
               "--out", str(landing), "--minutes", str(minutes)]
    if step == "flash":
        command.append("--flash-sale")
    elif step != "normal":
        command += ["--rate", step]
    return command


def run_step(step, landing, minutes, drain_timeout):
    sampler = ResourceSampler()
    sampler.start()
    started = datetime.now(timezone.utc)
    clock = time.monotonic()
    generator = subprocess.run(generator_command(step, landing, minutes),
                               capture_output=True, text=True, check=True)
    generated_seconds = time.monotonic() - clock
    ended = datetime.now(timezone.utc)
    drain_seconds = wait_until_drained(landing, drain_timeout)
    sampler.stopping.set()
    sampler.join()

    files_written, rows_written = map(int, GENERATOR_SUMMARY.search(generator.stdout).groups())
    drained = datetime.now(timezone.utc)
    # a file renamed in the generator's last instant can carry an mtime just after `ended`
    window_end = ended + timedelta(seconds=1)
    file_stats, batch_stats = run_sql(STEP_SQL.format(
        target=FRESHNESS_TARGET_SECONDS, start=started.isoformat(),
        end=window_end.isoformat(), drained=drained.isoformat()))
    files, rows_loaded, median, p95, worst, over = file_stats
    batches, batch_median_ms, batch_max_ms, batch_max_rows = batch_stats
    return {"step": step, "asked_rate": step if step.isdigit() else "",
            "minutes": minutes, "started_utc": f"{started:%Y-%m-%d %H:%M:%S}",
            "files": int(files), "rows_generated": rows_written,
            "rows_loaded": int(rows_loaded),
            "achieved_rate": round(rows_written / generated_seconds, 1),
            "latency_median_s": median, "latency_p95_s": p95, "latency_max_s": worst,
            "files_over_30s": int(over),
            "drain_s": "not drained" if drain_seconds is None else round(drain_seconds),
            "batches": int(batches), "batch_median_s": round(int(batch_median_ms) / 1000, 1),
            "batch_max_s": round(int(batch_max_ms) / 1000, 1),
            "batch_max_rows": int(batch_max_rows), **sampler.summary(),
            "generator_files": files_written}


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--landing", type=Path, required=True,
                        help="the landing folder, as LANDING_DIR in .env")
    parser.add_argument("--steps", nargs="+", required=True,
                        help="normal, flash, or events per second for --rate")
    parser.add_argument("--minutes", type=float, default=3, help="length of each step")
    parser.add_argument("--drain-timeout", type=float, default=600,
                        help="seconds to wait for the job to catch up after a step")
    parser.add_argument("--out", type=Path, required=True, help="CSV file for the results")
    args = parser.parse_args()
    for step in args.steps:
        if step not in ("normal", "flash") and not (step.isdigit() and int(step) > 0):
            parser.error(f"step {step!r} is not normal, flash or a positive whole number")
    if not args.landing.is_dir():
        parser.error(f"{args.landing} is not a folder")

    if wait_until_drained(args.landing, args.drain_timeout) is None:
        sys.exit("The job has not loaded every landed file; is it running?")
    with args.out.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for step in args.steps:
            result = run_step(step, args.landing, args.minutes, args.drain_timeout)
            writer.writerow(result)
            handle.flush()
            print(", ".join(f"{key} {value}" for key, value in result.items()), flush=True)
            if result["rows_loaded"] != result["rows_generated"]:
                print(f"  note: {result['generator_files']} files written, "
                      f"{result['files']} loaded in the window", flush=True)
            if result["files_over_30s"] or result["drain_s"] == "not drained":
                print(f"Freshness broke at step {step}; stopping.", flush=True)
                break


if __name__ == "__main__":
    main()
