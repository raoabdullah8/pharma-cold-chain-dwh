"""Thin Postgres access layer.

Uses psycopg2 when it is installed (the Airflow image ships it). Falls back to the `psql`
command-line client otherwise, so the pipeline can also run on a bare machine that only has
the Postgres client tools. Both back-ends expose the same four calls:

    execute(sql)                 -> run one or more statements
    query(sql)                   -> list of tuples (strings in psql mode)
    timed_query(sql)             -> (rows, elapsed_ms)  round-trip time measured by the client
    copy_csv(table, path, cols)  -> bulk load a CSV with COPY
"""
import os
import re
import subprocess
import time

from .config import PG

try:  # pragma: no cover - depends on environment
    import psycopg2  # type: ignore
    HAVE_PSYCOPG2 = True
except ImportError:
    HAVE_PSYCOPG2 = False


class Database:
    def __init__(self, cfg=None):
        self.cfg = cfg or PG
        self.backend = "psycopg2" if HAVE_PSYCOPG2 else "psql"
        self._conn = None

    # ------------------------------------------------------------------ helpers
    def _env(self):
        env = dict(os.environ)
        env["PGPASSWORD"] = self.cfg["password"]
        return env

    def _psql_base(self):
        c = self.cfg
        return ["psql", "-h", c["host"], "-p", str(c["port"]), "-U", c["user"], "-d", c["dbname"],
                "-v", "ON_ERROR_STOP=1", "-X", "-q"]

    def _connect(self):
        if self._conn is None or self._conn.closed:
            c = self.cfg
            self._conn = psycopg2.connect(host=c["host"], port=c["port"], dbname=c["dbname"],
                                          user=c["user"], password=c["password"])
            self._conn.autocommit = True
        return self._conn

    # ------------------------------------------------------------------ API
    def execute(self, sql: str):
        if self.backend == "psycopg2":
            with self._connect().cursor() as cur:
                cur.execute(sql)
            return
        r = subprocess.run(self._psql_base(), input=sql, text=True, capture_output=True, env=self._env())
        if r.returncode != 0:
            raise RuntimeError(f"psql error: {r.stderr.strip()[:2000]}")

    def execute_file(self, path):
        with open(path) as fh:
            self.execute(fh.read())

    def query(self, sql: str):
        if self.backend == "psycopg2":
            with self._connect().cursor() as cur:
                cur.execute(sql)
                return cur.fetchall() if cur.description else []
        r = subprocess.run(self._psql_base() + ["-A", "-t", "-F", "\x1f", "-c", sql],
                           text=True, capture_output=True, env=self._env())
        if r.returncode != 0:
            raise RuntimeError(f"psql error: {r.stderr.strip()[:2000]}")
        return [tuple(line.split("\x1f")) for line in r.stdout.splitlines() if line != ""]

    def scalar(self, sql: str):
        rows = self.query(sql)
        return rows[0][0] if rows else None

    def timed_query(self, sql: str):
        """Return (row_count, elapsed_ms). In psql mode the time is psql's own \\timing figure,
        which is the client round-trip and excludes process start-up."""
        if self.backend == "psycopg2":
            t0 = time.perf_counter()
            with self._connect().cursor() as cur:
                cur.execute(sql)
                rows = cur.fetchall()
            return len(rows), (time.perf_counter() - t0) * 1000
        script = "\\timing on\n" + sql.rstrip().rstrip(";") + ";\n"
        r = subprocess.run(self._psql_base() + ["-A", "-t"], input=script, text=True,
                           capture_output=True, env=self._env())
        if r.returncode != 0:
            raise RuntimeError(r.stderr.strip()[:2000])
        times = re.findall(r"^Time: ([\d.]+) ms", r.stdout, flags=re.M)
        body = [l for l in r.stdout.splitlines() if l and not l.startswith("Time:") and l != "Timing is on."]
        return len(body), float(times[-1]) if times else float("nan")

    def copy_csv(self, table: str, path: str, columns=None, header=True):
        cols = f"({', '.join(columns)})" if columns else ""
        if self.backend == "psycopg2":
            with self._connect().cursor() as cur, open(path) as fh:
                cur.copy_expert(f"COPY {table} {cols} FROM STDIN WITH (FORMAT csv, HEADER {str(header).lower()})", fh)
            return
        cmd = f"\\copy {table} {cols} FROM '{path}' WITH (FORMAT csv, HEADER {str(header).lower()})"
        r = subprocess.run(self._psql_base() + ["-c", cmd], text=True, capture_output=True, env=self._env())
        if r.returncode != 0:
            raise RuntimeError(f"COPY failed: {r.stderr.strip()[:2000]}")


def q(value):
    """Quote a Python value as a SQL literal (only used for trusted, internal values)."""
    if value is None:
        return "NULL"
    if isinstance(value, (int, float)):
        return repr(value)
    return "'" + str(value).replace("'", "''") + "'"
