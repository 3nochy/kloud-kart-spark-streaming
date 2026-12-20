"""Email the on-call person when shopper events stop being fresh, and again when they recover.

Runs in its own container (the freshness-alert service in docker-compose.yml,
profile "alerts"), so it keeps watching when the streaming job dies. Every
CHECK_INTERVAL_SECONDS it measures the lag, the larger of:

  - the age of the oldest file in the landing folder that is not yet queryable,
    which grows while the job is down or stuck; and
  - the slowest landed-to-queryable time of the files loaded since the last
    check, which catches a job that is running but too slow.

When the lag passes the 30-second target it sends one FIRING email. While the
lag stays above it, it sends one reminder every REMINDER_MINUTES, not one per
check, so a long flash-sale slowdown is one alert, not a flood. It sends one
RESOLVED email once HEALTHY_CHECKS_TO_RESOLVE checks in a row are under target.
Incidents are kept in freshness_alerts, so a restart of this service carries on
where it left off.

The checks need the database. If it stays unreachable for longer than the target,
one DATABASE UNREACHABLE email goes out, and one more when it is reachable again;
the usual FIRING and RESOLVED emails then follow from the delay it caused.
"""

import logging
import os
import smtplib
import time
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from pathlib import Path

import psycopg

LOG = logging.getLogger("kloudkart.freshness_alert")

FRESHNESS_TARGET_SECONDS = 30
# Checks every 10 s, so a breach is noticed at most 10 s after it starts; one
# folder listing and two small queries each time cost nothing measurable.
CHECK_INTERVAL_SECONDS = 10
# A backlog clears in waves after a restart; waiting for three healthy checks
# (30 s) stops one incident turning into several FIRING and RESOLVED pairs.
HEALTHY_CHECKS_TO_RESOLVE = 3
REMINDER_MINUTES = 30
# While fresh, one log line every 10 minutes shows the watcher is alive without
# writing 8,640 lines a day; every check is logged while an incident is open.
HEARTBEAT_CHECKS = 60
# Files older than this are not checked again: anything that old and still
# waiting has already fired an alert, and listing them every 10 s would grow
# without limit.
LOOKBACK = timedelta(hours=24)
FEED_FILE_GLOB = "events_*.csv"
# Rewritten at every check; the container's health check fails once it is a minute
# old, which shows a hung watcher in "docker compose ps" (docker-compose.yml).
ALIVE_FILE = Path("/tmp/freshness_alert.alive")
# A mail server that does not answer must not hold up the next check for long.
SMTP_TIMEOUT_SECONDS = 10
SENDER = "freshness-alert@kloudkart.example"
FIRST_STEPS = """What to do first (runbook.md, "The freshness alert fired"):
  1. Is the job running?   docker compose exec spark pgrep -af shopper_stream.py
  2. If not, start it as in runbook.md, "Start the job". Its checkpoints make a
     restart safe: nothing is lost or counted twice.
  3. If it is running, read the last lines of its log for an error or a batch
     that has not finished, and follow runbook.md, "Running but slow"."""


def waiting_files(landing, loaded, now):
    """(name, age in seconds) of every recent feed file that is not yet queryable."""
    cutoff = (now - LOOKBACK).timestamp()
    waiting = []
    for path in landing.glob(FEED_FILE_GLOB):
        try:
            landed = path.stat().st_mtime
        except FileNotFoundError:
            continue
        if landed >= cutoff and path.name not in loaded:
            waiting.append((path.name, now.timestamp() - landed))
    return waiting


def measure_lag(connection, landing, since):
    """The current lag in seconds, with a line describing where it comes from."""
    now = datetime.now(timezone.utc)
    loaded = {row[0] for row in connection.execute(
        "SELECT source_file FROM ingested_files WHERE file_landed_at >= %s", (now - LOOKBACK,))}
    slowest_loaded = connection.execute(
        "SELECT max(extract(epoch FROM loaded_at - file_landed_at))::float8 "
        "FROM ingested_files WHERE loaded_at > %s", (since,)).fetchone()[0] or 0.0
    waiting = waiting_files(landing, loaded, now)
    if waiting:
        oldest_name, oldest_age = max(waiting, key=lambda item: item[1])
        if oldest_age >= slowest_loaded:
            return oldest_age, (f"{len(waiting)} file(s) not yet queryable; the oldest, "
                                f"{oldest_name}, landed {oldest_age:.0f} s ago")
    return slowest_loaded, f"slowest file loaded since the last check took {slowest_loaded:.1f} s"


def last_load_line(connection):
    row = connection.execute(
        "SELECT source_file, loaded_at FROM ingested_files ORDER BY loaded_at DESC LIMIT 1"
    ).fetchone()
    return f"Last file loaded: {row[0]} at {row[1]:%Y-%m-%d %H:%M:%S} UTC" if row else \
        "No file has been loaded yet."


def send_email(subject, body):
    message = EmailMessage()
    message["From"] = SENDER
    message["To"] = os.environ["ALERT_EMAIL_TO"]
    message["Subject"] = subject
    message.set_content(body)
    with smtplib.SMTP(os.environ["SMTP_HOST"], int(os.environ["SMTP_PORT"]),
                      timeout=SMTP_TIMEOUT_SECONDS) as smtp:
        smtp.send_message(message)
    LOG.info("sent: %s", subject)


def next_action(stale, incident, now, healthy_streak):
    """What one check must do, and the new count of healthy checks in a row.

    fire     stale, no open incident: send FIRING and open one
    remind   stale, last email REMINDER_MINUTES ago or more: send STILL FIRING
    hold     stale, emailed recently: record the worst lag, send nothing
    wait     fresh, incident open, too few healthy checks yet to resolve
    resolve  fresh for HEALTHY_CHECKS_TO_RESOLVE checks: send RESOLVED
    none     fresh, nothing open
    """
    if stale:
        if incident is None:
            return "fire", 0
        last_notified = incident[3]
        if now - last_notified >= timedelta(minutes=REMINDER_MINUTES):
            return "remind", 0
        return "hold", 0
    if incident is None:
        return "none", 0
    if healthy_streak + 1 < HEALTHY_CHECKS_TO_RESOLVE:
        return "wait", healthy_streak + 1
    return "resolve", 0


def database_outage_due(failing_since, now):
    """True once the database has been unreachable for longer than the freshness target."""
    return now - failing_since > timedelta(seconds=FRESHNESS_TARGET_SECONDS)


def check_once(connection, landing, since, healthy_streak, heartbeat):
    """One check: update the open incident and send what is due. Returns the new streak."""
    lag, detail = measure_lag(connection, landing, since)
    now = datetime.now(timezone.utc)
    incident = connection.execute(
        "SELECT alert_id, fired_at, worst_lag_seconds, last_notified_at "
        "FROM freshness_alerts WHERE resolved_at IS NULL").fetchone()
    stale = lag > FRESHNESS_TARGET_SECONDS
    if stale or incident or heartbeat:
        LOG.info("lag %.1f s (%s)%s", lag, detail, " STALE" if stale else "")

    action, streak = next_action(stale, incident, now, healthy_streak)
    if action == "fire":
        # Email first: if it cannot be sent, no incident is recorded and the
        # next check tries again instead of believing someone was told.
        send_email(f"[FIRING] Kloud Kart shopper data is {lag:.0f} s old (target 30 s)",
                   f"{detail}.\n{last_load_line(connection)}\n\n{FIRST_STEPS}\n")
        connection.execute(
            "INSERT INTO freshness_alerts (fired_at, worst_lag_seconds, last_notified_at) "
            "VALUES (%s, %s, %s)", (now, round(lag, 1), now))
    elif action in ("remind", "hold"):
        alert_id, fired_at, worst, notified = incident
        if action == "remind":
            send_email(f"[STILL FIRING] Kloud Kart shopper data stale for "
                       f"{(now - fired_at).total_seconds() / 60:.0f} min, now {lag:.0f} s old",
                       f"{detail}.\n{last_load_line(connection)}\n\n{FIRST_STEPS}\n")
            notified = now
        connection.execute(
            "UPDATE freshness_alerts SET worst_lag_seconds = %s, last_notified_at = %s "
            "WHERE alert_id = %s", (round(max(float(worst), lag), 1), notified, alert_id))
    elif action == "resolve":
        alert_id, fired_at, worst, _ = incident
        send_email("[RESOLVED] Kloud Kart shopper data is fresh again",
                   f"Fresh again at {now:%Y-%m-%d %H:%M:%S} UTC: {detail}.\n"
                   f"Stale from {fired_at:%H:%M:%S} UTC for "
                   f"{(now - fired_at).total_seconds():.0f} s; worst lag {float(worst):.0f} s.\n"
                   f"{last_load_line(connection)}\n")
        connection.execute("UPDATE freshness_alerts SET resolved_at = %s WHERE alert_id = %s",
                           (now, alert_id))
    return streak


def notify_outage(failing_since, now):
    """Send DATABASE UNREACHABLE; True if it went out, so it is sent once per outage."""
    try:
        send_email("[DATABASE UNREACHABLE] Kloud Kart cannot check shopper data freshness",
                   f"The analytics database has not answered since "
                   f"{failing_since:%H:%M:%S} UTC ({(now - failing_since).total_seconds():.0f}"
                   f" s). The job retries its writes for at least 2 minutes, then stops.\n"
                   f"Check it: docker compose ps db; docker compose logs --tail 50 db\n\n"
                   f"{FIRST_STEPS}\n")
        return True
    except OSError:
        LOG.exception("could not send the database-unreachable email")
        return False


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    landing = Path(os.environ["LANDING_DIR"])
    LOG.info("watching %s every %d s; target %d s; emails to %s via %s",
             landing, CHECK_INTERVAL_SECONDS, FRESHNESS_TARGET_SECONDS,
             os.environ["ALERT_EMAIL_TO"], os.environ["SMTP_HOST"])
    since, healthy_streak, checks = datetime.now(timezone.utc), 0, 0
    failing_since, outage_notified = None, False
    while True:
        started = datetime.now(timezone.utc)
        ALIVE_FILE.touch()
        try:
            with psycopg.connect(autocommit=True) as connection:
                healthy_streak = check_once(connection, landing, since, healthy_streak,
                                            heartbeat=checks % HEARTBEAT_CHECKS == 0)
            since = started
            if outage_notified:
                send_email("[RESOLVED] Kloud Kart analytics database reachable again",
                           f"Reachable again at {started:%Y-%m-%d %H:%M:%S} UTC after "
                           f"{(started - failing_since).total_seconds():.0f} s.\n")
            failing_since, outage_notified = None, False
        except psycopg.OperationalError:
            # The database is down or unreachable, so freshness cannot be measured.
            # The same window is checked again next time, so nothing is skipped.
            LOG.exception("cannot reach the database; retrying in %d s", CHECK_INTERVAL_SECONDS)
            failing_since = failing_since or started
            if not outage_notified and database_outage_due(failing_since, started):
                outage_notified = notify_outage(failing_since, started)
        except (psycopg.Error, OSError):
            # A query or mail failure must not stop the watcher either.
            LOG.exception("check failed; retrying in %d s", CHECK_INTERVAL_SECONDS)
        checks += 1
        time.sleep(CHECK_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
