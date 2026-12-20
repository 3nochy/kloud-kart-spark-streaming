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

In the CSV an empty cell means "no value": asked_rate is empty for normal and flash, which
have no fixed rate, and drain_s is empty when the job did not catch up within the timeout.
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
STATS_SAMPLE_SECONDS = 2
DRAIN_POLL_SECONDS = 5
GENERATOR_SUMMARY = re.compile(r"(\d+) file\(s\), (\d+) row\(s\) written")
# Paths come from this file's place in the repository, so the tool runs from any folder.
REPOSITORY = Path(__file__).resolve().parents[2]
GENERATOR = REPOSITORY / "event_generator.py"
# Service names as in docker-compose.yml; --project-directory finds that file from anywhere.
COMPOSE = ["docker", "compose", "--project-directory", str(REPOSITORY)]
SPARK_SERVICE = "spark"
DB_SERVICE = "db"
JOB_PROCESS = "shopper_stream.py"
# psql reads the credentials from the db container's own environment, so none pass here.
# Values reach the SQL as psql variables (:'start'), which psql quotes, never by formatting.
PSQL_COMMAND = ('psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -F "|" '
                '-v ON_ERROR_STOP=1 "$@"')

STEP_SQL = """
SELECT count(*), coalesce(sum(rows_read), 0),
       percentile_disc(0.5) WITHIN GROUP (ORDER BY seconds),
       percentile_disc(0.95) WITHIN GROUP (ORDER BY seconds),
       max(seconds), count(*) FILTER (WHERE seconds > :target)
FROM (SELECT rows_read, extract(epoch FROM loaded_at - file_landed_at)::numeric(9,1) AS seconds
      FROM ingested_files
      WHERE file_landed_at >= :'start' AND file_landed_at < :'files_end') AS step_files;
SELECT count(*), coalesce(percentile_disc(0.5) WITHIN GROUP (ORDER BY duration_ms), 0),
       coalesce(max(duration_ms), 0), coalesce(max(input_rows), 0)
FROM stream_progress
WHERE query_name = 'events' AND input_rows > 0
  AND batch_started_at >= :'start' AND batch_started_at < :'batches_end';
"""

COLUMNS = ["step", "asked_rate", "minutes", "started_utc", "files", "rows_generated",
           "rows_loaded", "achieved_rate", "latency_median_s", "latency_p95_s",
           "latency_max_s", "files_over_30s", "drain_s", "batches", "batch_median_s",
           "batch_max_s", "batch_max_rows", "spark_cpu_avg_pct", "spark_cpu_peak_pct",
           "spark_mem_peak_mib", "db_cpu_avg_pct", "db_cpu_peak_pct"]


class StepFailed(Exception):
    """A step could not be run or measured; the test stops with this message."""


def run_sql(sql, **variables):
    settings = [f"--set={name}={value}" for name, value in variables.items()]
    command = [*COMPOSE, "exec", "-T", DB_SERVICE, "sh", "-c", PSQL_COMMAND, "psql", *settings]
    result = subprocess.run(command, input=sql, capture_output=True, text=True, check=True)
    return [line.split("|") for line in result.stdout.splitlines() if line]


def unloaded_files(landing):
    """Names of landed files with no row in ingested_files."""
    # hidden .events_*.csv.partial files are still being written; they are not landed yet
    landed = {path.name for path in landing.glob("events_*.csv")}
    loaded = {row[0] for row in run_sql("SELECT source_file FROM ingested_files;")}
    return landed - loaded


def wait_until_drained(landing, timeout_seconds):
    """Seconds until every landed file is loaded, or None if the job never caught up."""
    started = time.monotonic()
    while time.monotonic() - started < timeout_seconds:
        if not unloaded_files(landing):
            return time.monotonic() - started
        time.sleep(DRAIN_POLL_SECONDS)
    return None


def job_is_running():
    result = subprocess.run([*COMPOSE, "exec", "-T", SPARK_SERVICE, "pgrep", "-f", JOB_PROCESS],
                            capture_output=True, text=True)
    return result.returncode == 0


def container_id(service):
    result = subprocess.run([*COMPOSE, "ps", "-q", service],
                            capture_output=True, text=True, check=True)
    return result.stdout.strip()


def mebibytes(text):
    """docker stats memory such as '2.007GiB' or '512MiB', in MiB."""
    # docker stats gives memory in binary units only (KiB, MiB, GiB), so only those are read
    match = re.fullmatch(r"([\d.]+)\s*(B|KiB|MiB|GiB)", text.strip())
    if match is None:
        raise ValueError(f"unexpected docker stats memory value {text!r}")
    scale = {"B": 1 / 2**20, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024}
    return float(match.group(1)) * scale[match.group(2)]


class ResourceSampler(threading.Thread):
    """Samples docker stats for the spark and db containers until stopped."""

    def __init__(self):
        super().__init__(daemon=True)
        self.ids = {"spark": container_id("spark"), "db": container_id("db")}
        self.cpu = {"spark": [], "db": []}
        self.spark_mem = []
        self.failed_samples = 0
        self.stopping = threading.Event()

    def run(self):
        command = ["docker", "stats", "--no-stream", "--format",
                   "{{.ID}}|{{.CPUPerc}}|{{.MemUsage}}", *self.ids.values()]
        while not self.stopping.is_set():
            result = subprocess.run(command, capture_output=True, text=True)
            if result.returncode != 0:
                # a missed sample leaves a gap; it must not read as an idle container
                self.failed_samples += 1
                print(f"  docker stats failed: {result.stderr.strip()}", file=sys.stderr)
            for line in result.stdout.splitlines():
                short_id, cpu, memory = line.split("|")
                for service, full_id in self.ids.items():
                    if full_id.startswith(short_id):
                        self.cpu[service].append(float(cpu.rstrip("%")))
                        if service == "spark":
                            self.spark_mem.append(mebibytes(memory.split("/")[0]))
            self.stopping.wait(STATS_SAMPLE_SECONDS)

    def summary(self):
        """Averages and peaks; an empty cell where no sample was taken, never a false 0."""
        def average(values):
            return round(statistics.fmean(values), 1) if values else ""

        def peak(values):
            return max(values) if values else ""

        return {"spark_cpu_avg_pct": average(self.cpu["spark"]),
                "spark_cpu_peak_pct": peak(self.cpu["spark"]),
                "spark_mem_peak_mib": round(max(self.spark_mem)) if self.spark_mem else "",
                "db_cpu_avg_pct": average(self.cpu["db"]),
                "db_cpu_peak_pct": peak(self.cpu["db"])}


def generator_command(step, landing, minutes, cohort):
    command = [sys.executable, str(GENERATOR), "--cohort", cohort,
               "--out", str(landing), "--minutes", str(minutes)]
    if step == "flash":
        command.append("--flash-sale")
    elif step != "normal":
        command += ["--rate", step]
    return command


def run_generator(step, landing, minutes, cohort):
    """Files and rows the generator wrote, and how long it ran."""
    clock = time.monotonic()
    generator = subprocess.run(generator_command(step, landing, minutes, cohort),
                               capture_output=True, text=True)
    generated_seconds = time.monotonic() - clock
    if generator.returncode != 0:
        raise StepFailed(f"the generator exited with {generator.returncode}: "
                         f"{generator.stderr.strip()[-500:]}")
    summary = GENERATOR_SUMMARY.search(generator.stdout)
    if summary is None:
        raise StepFailed("the generator's output has no 'N file(s), N row(s) written' line, "
                         "so the rows it wrote are unknown")
    files_written, rows_written = map(int, summary.groups())
    return files_written, rows_written, generated_seconds


def run_step(step, landing, minutes, drain_timeout, cohort):
    sampler = ResourceSampler()
    sampler.start()
    started = datetime.now(timezone.utc)
    try:
        files_written, rows_written, generated_seconds = run_generator(
            step, landing, minutes, cohort)
        ended = datetime.now(timezone.utc)
        drain_seconds = wait_until_drained(landing, drain_timeout)
    finally:
        sampler.stopping.set()
        sampler.join()

    drained = datetime.now(timezone.utc)
    # Two windows on purpose: files are those that landed while the generator ran, and
    # batches are every one that ran until those files were loaded, which ends later.
    # A file renamed in the generator's last instant can carry an mtime just after `ended`.
    files_end = ended + timedelta(seconds=1)
    file_stats, batch_stats = run_sql(
        STEP_SQL, target=FRESHNESS_TARGET_SECONDS, start=started.isoformat(),
        files_end=files_end.isoformat(), batches_end=drained.isoformat())
    files, rows_loaded, median, p95, worst, over = file_stats
    if int(files) == 0:
        raise StepFailed(f"no loaded file landed between {started:%H:%M:%S} and "
                         f"{files_end:%H:%M:%S} UTC, so there is nothing to measure")
    batches, batch_median_ms, batch_max_ms, batch_max_rows = batch_stats
    return {"step": step, "asked_rate": step if step.isdigit() else "",
            "minutes": minutes, "started_utc": f"{started:%Y-%m-%d %H:%M:%S}",
            "files": int(files), "rows_generated": rows_written,
            "rows_loaded": int(rows_loaded),
            "achieved_rate": round(rows_written / generated_seconds, 1),
            "latency_median_s": median, "latency_p95_s": p95, "latency_max_s": worst,
            "files_over_30s": int(over),
            "drain_s": "" if drain_seconds is None else round(drain_seconds),
            "drained": drain_seconds is not None,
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
    parser.add_argument("--cohort", default="cohort_1", help="the generator's --cohort")
    args = parser.parse_args()
    for step in args.steps:
        if step not in ("normal", "flash") and not (step.isdigit() and int(step) > 0):
            parser.error(f"step {step!r} is not normal, flash or a positive whole number")
    if not args.landing.is_dir():
        parser.error(f"{args.landing} is not a folder")

    if not job_is_running():
        sys.exit(f"The streaming job is not running in the {SPARK_SERVICE} container; "
                 "start it as in runbook.md, Start the job.")
    if wait_until_drained(args.landing, args.drain_timeout) is None:
        waiting = len(unloaded_files(args.landing))
        sys.exit(f"The job is running but {waiting} landed files are still not loaded after "
                 f"{args.drain_timeout:.0f} s; see runbook.md, Running but slow.")
    with args.out.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for step in args.steps:
            try:
                result = run_step(step, args.landing, args.minutes, args.drain_timeout,
                                  args.cohort)
            except StepFailed as failure:
                print(f"Step {step} failed: {failure}; stopping.", flush=True)
                break
            writer.writerow(result)
            handle.flush()
            print(", ".join(f"{key} {value}" for key, value in result.items()), flush=True)
            if result["rows_loaded"] != result["rows_generated"]:
                print(f"  note: {result['generator_files']} files written, "
                      f"{result['files']} loaded in the window", flush=True)
            if result["files_over_30s"] or not result["drained"]:
                print(f"Freshness broke at step {step}; stopping.", flush=True)
                break


if __name__ == "__main__":
    main()
