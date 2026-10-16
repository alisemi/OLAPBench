"""
Helpers shared by the scripts that talk to a live Umbra database
(extract_join_key_values.py, validate_join_key_catalog.py, join_indices.py):
starting and loading Umbra, the common command-line options, and reading
query results through COPY.

Plan-JSON parsing and SQL reconstruction live in join_key_catalog.py, and
file naming in naming.py.
"""
import contextlib
import decimal
import io
import os
import sys

import pandas as pd

from naming import REPO_ROOT

# The benchmark/DBMS packages are at the repository root.
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from benchmarks.benchmark import benchmarks  # noqa: E402
from dbms.dbms import database_systems  # noqa: E402

DEFAULT_DB_DIR = os.path.join(REPO_ROOT, "db")
DEFAULT_DATA_DIR = os.path.join(REPO_ROOT, "data")


def add_database_arguments(parser):
    """--db / --data, shared by every script that starts Umbra."""
    parser.add_argument("--db", dest="db_dir", default=DEFAULT_DB_DIR, help="database directory (default: <repo>/db)")
    parser.add_argument("--data", dest="data_dir", default=DEFAULT_DATA_DIR, help="data directory (default: <repo>/data)")


@contextlib.contextmanager
def umbra_session(scale, db_dir, data_dir, before_load=None):
    """Generate TPC-H data for `scale` if needed, start Umbra in Docker,
    load the data and yield the dbms (use dbms.cursor). The container is
    stopped on exit.

    Switches to the repository root first, which the benchmark code
    expects; db_dir/data_dir are resolved against the caller's directory
    before that. `before_load`, if given, is called once the data is
    generated and before Umbra starts (for progress messages).
    """
    db_dir, data_dir = os.path.abspath(db_dir), os.path.abspath(data_dir)
    os.chdir(REPO_ROOT)
    os.makedirs(db_dir, exist_ok=True)
    os.makedirs(data_dir, exist_ok=True)

    benchmark = benchmarks()["tpch"].instantiate(data_dir, {"scale": decimal.Decimal(scale)})
    print(f"Preparing TPC-H scale {scale} data...")
    benchmark.dbgen()
    if before_load:
        before_load()

    with database_systems()["umbra"].instantiate(
        benchmark, db_dir, data_dir, {"version": "latest"}, {"usedirectio": True}
    ) as dbms:
        print("Loading database into Umbra...")
        dbms.load_database()
        print("Connected.\n")
        yield dbms


class _NullSink:
    """A file-like object that discards everything written to it, only
    counting result rows (Umbra's text-format COPY output is newline-
    delimited, one line per row)."""

    def __init__(self):
        self.rows = 0

    def write(self, data):
        self.rows += data.count(b"\n")


class _CollectSink:
    """Like _NullSink, but keeps the COPY output (tab-separated text)."""

    def __init__(self):
        self.buffer = io.BytesIO()

    def write(self, data):
        self.buffer.write(data)


def stream_and_discard(cursor, select_query):
    """
    Count `select_query`'s rows without ever holding the result set in
    memory, by wrapping it in COPY ... TO STDOUT. psycopg2 streams COPY
    output to the sink incrementally as it arrives from the server, so
    rows are discarded as they're counted rather than buffered.

    (A named/server-side cursor would be the more obvious approach, but
    Umbra does not implement DECLARE yet; COPY is supported instead.)
    """
    sink = _NullSink()
    cursor.copy_expert(f"COPY ({select_query}) TO STDOUT", sink)
    return sink.rows


def fetch_rows(cursor, select_query, dtype=str):
    """Run `select_query` through COPY and return its rows as a DataFrame
    with integer column labels 0, 1, ... (all values as text by default).
    Empty results give an empty DataFrame."""
    sink = _CollectSink()
    cursor.copy_expert(f"COPY ({select_query}) TO STDOUT", sink)
    data = sink.buffer.getvalue()
    if not data:
        return pd.DataFrame()
    return pd.read_csv(io.BytesIO(data), sep="\t", header=None, dtype=dtype, keep_default_na=False)
