#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Sample server process resources and Postgres connection counts while a benchmark runs.

Runs until SIGINT/SIGTERM and prints one JSON summary with peak RSS, peak open
file descriptors, and peak/active Postgres connections. Only the Python standard
library and the platform `ps`, `lsof`, and `psql` commands are used.
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import threading
import time

DB_QUERY = (
    "SELECT count(*), count(*) FILTER (WHERE state = 'active') "
    "FROM pg_stat_activity "
    "WHERE datname = current_database() AND pid <> pg_backend_pid()"
)


class Sampler:
    def __init__(self, pid, database_url, interval):
        self.pid = pid
        self.database_url = database_url
        self.interval = interval
        self.peak_rss_kb = None
        self.peak_fds = None
        self.peak_db_connections = None
        self.peak_db_active = None
        self.samples = 0
        self.started = time.monotonic()
        self.errors = 0
        self.error_samples = []
        self._stop = threading.Event()

    def _record_error(self, source, error):
        self.errors += 1
        if len(self.error_samples) < 3:
            stderr = getattr(error, "stderr", None)
            if stderr:
                text = stderr.decode(errors="replace") if isinstance(stderr, bytes) else str(stderr)
                detail = text.strip()[:240]
            else:
                detail = str(error)[:240]
            self.error_samples.append(f"{source}: {type(error).__name__}: {detail}")

    def _sample_process(self):
        if not self.pid:
            return
        try:
            output = subprocess.check_output(
                ["ps", "-o", "rss=", "-p", str(self.pid)],
                text=True,
                stderr=subprocess.DEVNULL,
                timeout=5,
            ).strip()
            if output:
                rss = int(output.split()[0])
                self.peak_rss_kb = max(self.peak_rss_kb or 0, rss)
        except Exception as error:
            self._record_error("ps", error)
        try:
            output = subprocess.check_output(
                ["lsof", "-nP", "-p", str(self.pid)],
                text=True,
                stderr=subprocess.DEVNULL,
                timeout=10,
            )
            fds = max(0, len(output.splitlines()) - 1)
            self.peak_fds = max(self.peak_fds or 0, fds)
        except Exception as error:
            self._record_error("lsof", error)

    def _sample_database(self):
        if not self.database_url:
            return
        try:
            output = subprocess.check_output(
                [
                    "psql",
                    "-X",
                    "-A",
                    "-t",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-d",
                    self.database_url,
                    "-c",
                    DB_QUERY,
                ],
                text=True,
                stderr=subprocess.PIPE,
                timeout=5,
            ).strip()
            total, active = output.split("|", 1)
            total_value = int(total)
            active_value = int(active)
            self.peak_db_connections = max(self.peak_db_connections or 0, total_value)
            self.peak_db_active = max(self.peak_db_active or 0, active_value)
        except Exception as error:
            self._record_error("psql", error)

    def _sample(self):
        self._sample_process()
        self._sample_database()
        self.samples += 1

    def _run(self):
        while not self._stop.is_set():
            self._sample()
            self._stop.wait(self.interval)

    def stop(self):
        self._stop.set()
        self._thread.join(timeout=self.interval + 2.0)

    def start(self):
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def summary(self):
        return {
            "pid": self.pid,
            "interval_seconds": self.interval,
            "samples": self.samples,
            "errors": self.errors,
            "error_samples": self.error_samples,
            "elapsed_seconds": round(time.monotonic() - self.started, 3),
            "peak_rss_kb": self.peak_rss_kb,
            "peak_fds": self.peak_fds,
            "peak_db_connections": self.peak_db_connections,
            "peak_db_active": self.peak_db_active,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pid", type=int, default=None, help="server process pid to sample")
    parser.add_argument(
        "--database-url",
        default=os.environ.get("MA_DATABASE_URL"),
        help="Postgres URL to count connections on (default: MA_DATABASE_URL)",
    )
    parser.add_argument("--interval", type=float, default=0.25, help="sample interval seconds")
    args = parser.parse_args()
    if args.interval <= 0:
        parser.error("--interval must be positive")
    sampler = Sampler(args.pid, args.database_url, args.interval)

    def handle_signal(_signum, _frame):
        sampler._stop.set()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)
    sampler.start()
    while not sampler._stop.wait(0.5):
        pass
    sampler.stop()
    print(json.dumps(sampler.summary(), indent=2, sort_keys=True))
    sys.exit(0)


if __name__ == "__main__":
    main()
