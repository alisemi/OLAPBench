#!/usr/bin/env python3
"""
Run one SELECT per catalogued join key against a live Umbra database.

This is a companion to analysis/join_key_catalog.py, which statically traces
each hash-join key in the captured TPC-H query plans back to its base
table/column and reconstructs a complete, directly-runnable SQL query
(ExtractionSQL) for its real values as they reach that specific join --
and writes analysis/join_keys.csv. This script connects to an actual Umbra
instance (reusing the same instantiate-and-load pattern as sql.py), runs
each distinct ExtractionSQL once, and streams the results through Umbra's
COPY protocol -- counting rows as they arrive and discarding them rather
than storing them anywhere.

No key values are written to disk. With --partition-plots the values are
loaded into memory instead and used to test how evenly different hash
functions partition them (a PDF of plots plus a statistics CSV).

Can be run from any directory (it switches to the repository root itself,
which the benchmark/DBMS code expects):

    .venv/bin/python analysis/extract_join_key_values.py --scale 1 [--partition-plots]

--scale picks analysis/results/join_keys_tpchSf<scale>.csv (see naming.py);
with --catalog, the scale is read from the catalog's file name.
"""
import argparse
import csv
import decimal
import hashlib
import io
import os
import sys
import time
from collections import defaultdict

import numpy as np
import pandas as pd

# This script lives in analysis/; the benchmark/DBMS packages are at the
# repository root, and default paths are resolved from there.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from naming import REPO_ROOT, RESULTS_DIR, output_path, resolve_catalog  # noqa: E402

sys.path.insert(0, REPO_ROOT)

from benchmarks.benchmark import benchmarks  # noqa: E402
from dbms.dbms import database_systems  # noqa: E402

DEFAULT_DB_DIR = os.path.join(REPO_ROOT, "db")
DEFAULT_DATA_DIR = os.path.join(REPO_ROOT, "data")


def load_key_groups(catalog_path):
    """Read the join-key catalog and group traceable keys by their exact
    reconstructed ExtractionSQL, since several (Query, Join, Side) catalog
    rows can legitimately need the exact same query (the same key under
    the same conditions, reused across joins/queries).

    Returns:
      - info_by_sql: ExtractionSQL -> (table, column) it extracts
      - incomplete_by_sql: ExtractionSQL -> whether any contributing row
        was flagged incomplete (meaning the query is a known superset of
        what actually reaches the join)
      - sources_by_sql: ExtractionSQL -> sorted ["Query:Join:Side", ...]
    """
    info_by_sql = {}
    incomplete_by_sql = {}
    sources_by_sql = defaultdict(set)

    with open(catalog_path, newline="") as catalog_file:
        reader = csv.DictReader(catalog_file)
        for row in reader:
            if row.get("Traceable") != "True":
                continue
            sql = row.get("ExtractionSQL")
            table = row.get("Table")
            column = row.get("Column")
            if not sql:
                continue
            if not table or not column:
                # Computed key (e.g. a GroupBy/Map output), not a plain base column.
                table, column = "(derived)", row.get("RawIU") or "?"
            info_by_sql[sql] = (table, column)
            incomplete_by_sql[sql] = incomplete_by_sql.get(sql, False) or (
                row.get("Incomplete") == "True"
            )
            sources_by_sql[sql].add(f"{row.get('Query')}:{row.get('Join')}:{row.get('Side')}")

    sources = {sql: sorted(s) for sql, s in sources_by_sql.items()}
    return info_by_sql, incomplete_by_sql, sources


class _NullSink:
    """A file-like object that discards everything written to it, only
    counting result rows (Umbra's text-format COPY output is newline-
    delimited, one line per row)."""

    def __init__(self):
        self.rows = 0

    def write(self, data):
        self.rows += data.count(b"\n")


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


# ============================================================
# Partition quality analysis (--partition-plots)
# ============================================================

SUMMARY_BITS = range(1, 15)
DETAIL_BITS = (4, 8, 12)
PARTITION_FUNCTIONS = ("raw-low", "xor-fold", "H3", "Mult", "MultAdd", "Tab", "Murmur", "ideal")
DEFAULT_PLOT_DIR = RESULTS_DIR
MASK32 = np.uint64(0xFFFFFFFF)


def load_key_sets(catalog_path, all_joins):
    """Group catalog rows into key sets, one per (Query, Join, Side), each
    with the KeySQL that returns all of that side's key columns (k0, k1,
    ...) from the same rows. By default only real hash joins are kept."""
    key_sets = {}
    with open(catalog_path, newline="") as catalog_file:
        for row in csv.DictReader(catalog_file):
            if row.get("Traceable") != "True" or not row.get("KeySQL"):
                continue
            if not all_joins and row.get("Physical") != "hashjoin":
                continue
            entry = key_sets.setdefault((row["Query"], row["Join"], row["Side"]), {
                "sql": row["KeySQL"], "physical": row.get("Physical", ""), "columns": [],
            })
            table, column = row.get("Table"), row.get("Column")
            entry["columns"].append(f"{table}.{column}" if table and column else f"(derived) {row['RawIU']}")
    return key_sets


def key_set_order(key):
    query, join, side = key
    return int(query.split(".")[0]), int(join.lstrip("J")), side != "build"


class _CollectSink:
    """Like _NullSink, but keeps the COPY output (tab-separated text)."""

    def __init__(self):
        self.buffer = io.BytesIO()

    def write(self, data):
        self.buffer.write(data)


def column_to_uint64(values):
    """Convert one text column of keys to uint64. Decimals (e.g. a
    ps_supplycost key) become their unscaled integer, 12.34 -> 1234, which
    is how Umbra stores them. Returns (keys, note)."""
    if not values.str.contains(".", regex=False).any():
        return pd.to_numeric(values).to_numpy().astype(np.uint64), ""
    if values.str.startswith("-").any():
        raise ValueError("negative decimal keys are not supported")
    whole, _, fraction = values.str.partition(".").T.to_numpy()
    scale = max(len(part) for part in fraction)
    fraction = pd.Series(fraction).str.ljust(scale, "0")
    unscaled = (pd.to_numeric(pd.Series(whole)).to_numpy().astype(np.uint64) * np.uint64(10 ** scale)
                + pd.to_numeric(fraction).to_numpy().astype(np.uint64))
    return unscaled, f"unscaled x10^{scale}"


def fetch_keys(cursor, select_query, columns):
    """Run a KeySQL and return (keys as one uint64 array, notes). Composite
    keys are packed as (k0 << 32) | k1."""
    sink = _CollectSink()
    cursor.copy_expert(f"COPY ({select_query}) TO STDOUT", sink)
    data = sink.buffer.getvalue()
    if not data:
        return np.zeros(0, dtype=np.uint64), []

    frame = pd.read_csv(io.BytesIO(data), sep="\t", header=None, dtype=str, keep_default_na=False)
    parts, notes = [], []
    for index, name in enumerate(columns):
        part, note = column_to_uint64(frame[index])
        parts.append(part)
        if note:
            notes.append(f"{name} {note}")

    if len(parts) == 1:
        return parts[0], notes
    if len(parts) != 2:
        raise ValueError(f"can't pack a {len(parts)}-column key into 64 bits")
    if (parts[1] > MASK32).any() or (parts[0] > MASK32).any():
        notes.append("WARNING: a key part exceeds 32 bits, packing loses bits")
    notes.append(f"packed ({columns[0]} << 32) | {columns[1]}")
    return (parts[0] << np.uint64(32)) | parts[1], notes


def mul_hi64(x, y):
    """High 64 bits of the 128-bit product of uint64 array x and uint64 y,
    via 32-bit limbs (numpy has no 128-bit integers)."""
    x0, x1 = x & MASK32, x >> np.uint64(32)
    y0, y1 = y & MASK32, y >> np.uint64(32)
    p00, p01, p10, p11 = x0 * y0, x0 * y1, x1 * y0, x1 * y1
    middle = (p00 >> np.uint64(32)) + (p01 & MASK32) + (p10 & MASK32)
    return p11 + (p01 >> np.uint64(32)) + (p10 >> np.uint64(32)) + (middle >> np.uint64(32))


class PartitionFunctions:
    """The partition functions under test. All random parameters come from
    one seeded generator, so a run is repeatable from its seed."""

    def __init__(self, seed):
        self.seed = seed
        random = np.random.default_rng(seed).bit_generator.random_raw  # uniform uint64
        self.h3_q = random(64).astype(np.uint64)
        self.mult_z = np.uint64(random()) | np.uint64(1)
        self.multadd_a_hi, self.multadd_a_lo, self.multadd_b_hi, self.multadd_b_lo = (
            np.uint64(value) for value in random(4))
        self.tab = random(8 * 256).astype(np.uint64).reshape(8, 256)
        self.h3_tables = np.zeros((8, 256), dtype=np.uint64)
        for i in range(8):
            for b in range(256):
                for j in range(8):
                    if b >> j & 1:
                        self.h3_tables[i][b] ^= self.h3_q[8 * i + j]

    # Each hash returns a 64-bit value per key; pid = its top d bits.
    def h3(self, keys):
        """XOR of q_j over the 1-bits of k. H3 is linear in the bits, so it
        is evaluated byte-wise: table i, entry b = XOR of q_(8i+j) over the
        1-bits j of b. Same result as the bit loop, 8 lookups instead of 64."""
        h = np.zeros_like(keys)
        for i in range(8):
            h ^= self.h3_tables[i][((keys >> np.uint64(8 * i)) & np.uint64(0xFF)).astype(np.intp)]
        return h

    def mult(self, keys):
        return keys * self.mult_z

    def multadd(self, keys):
        """High 64 bits of (a*k + b) mod 2^128, a and b 128-bit."""
        low = keys * self.multadd_a_lo
        high = mul_hi64(keys, self.multadd_a_lo) + keys * self.multadd_a_hi
        low_sum = low + self.multadd_b_lo
        carry = (low_sum < low).astype(np.uint64)
        return high + self.multadd_b_hi + carry

    def tabulation(self, keys):
        h = np.zeros_like(keys)
        for i in range(8):
            h ^= self.tab[i][((keys >> np.uint64(8 * i)) & np.uint64(0xFF)).astype(np.intp)]
        return h

    @staticmethod
    def murmur(keys):
        k = keys.copy()
        k ^= k >> np.uint64(33)
        k *= np.uint64(0xFF51AFD7ED558CCD)
        k ^= k >> np.uint64(33)
        k *= np.uint64(0xC4CEB9FE1A85EC53)
        k ^= k >> np.uint64(33)
        return k

    def ideal(self, keys):
        """BLAKE2b of each key. hashlib isn't vectorized, so only the
        distinct values are hashed and then expanded back."""
        distinct, inverse = np.unique(keys, return_inverse=True)
        salt = self.seed.to_bytes(8, "little", signed=False)
        hashes = np.fromiter(
            (int.from_bytes(hashlib.blake2b(value.to_bytes(8, "little"), digest_size=8, key=salt).digest(), "little")
             for value in distinct.tolist()),
            dtype=np.uint64, count=len(distinct))
        return hashes[inverse]

    @staticmethod
    def xor_fold(keys, d):
        mask = np.uint64((1 << d) - 1)
        pid = keys & mask
        chunk = np.empty_like(keys)
        for shift in range(d, 64, d):
            np.right_shift(keys, np.uint64(shift), out=chunk)
            chunk &= mask
            pid ^= chunk
        return pid

    def partition_ids(self, keys):
        """Yield (function, d, pid array) for every function and d."""
        with np.errstate(over="ignore"):
            for name in PARTITION_FUNCTIONS:
                if name == "raw-low":
                    for d in SUMMARY_BITS:
                        yield name, d, keys & np.uint64((1 << d) - 1)
                    continue
                if name == "xor-fold":
                    for d in SUMMARY_BITS:
                        yield name, d, self.xor_fold(keys, d)
                    continue
                h = {"H3": self.h3, "Mult": self.mult, "MultAdd": self.multadd,
                     "Tab": self.tabulation, "Murmur": self.murmur, "ideal": self.ideal}[name](keys)
                for d in SUMMARY_BITS:
                    yield name, d, h >> np.uint64(64 - d)

    def self_check(self, samples=1000):
        """Compare Mult/MultAdd against Python big-int arithmetic."""
        keys = np.random.default_rng(self.seed + 1).bit_generator.random_raw(samples).astype(np.uint64)
        a = (int(self.multadd_a_hi) << 64) | int(self.multadd_a_lo)
        b = (int(self.multadd_b_hi) << 64) | int(self.multadd_b_lo)
        with np.errstate(over="ignore"):
            mult, multadd = self.mult(keys), self.multadd(keys)
        for k, got_mult, got_multadd in zip(keys.tolist(), mult.tolist(), multadd.tolist()):
            if got_mult != (k * int(self.mult_z)) % 2 ** 64 or got_multadd != ((a * k + b) % 2 ** 128) >> 64:
                raise AssertionError(f"128-bit emulation mismatch for key {k}")


def partition_stats(functions, keys):
    """Per function and d: (empty partitions, max / average). Also keeps
    the full partition counts for the DETAIL_BITS bar charts."""
    n = len(keys)
    stats, detail = {}, {}
    for name, d, pid in functions.partition_ids(keys):
        counts = np.bincount(pid.astype(np.intp), minlength=1 << d)
        average = n / (1 << d)
        stats[(name, d)] = (int((counts == 0).sum()), counts.max() / average)
        if d in DETAIL_BITS:
            detail[(name, d)] = counts
    return stats, detail


def format_ratio(ratio):
    return f"{ratio:.2f}" if ratio < 100 else f"{ratio:.0f}"


def render_cover_page(pdf, plt, functions, pages):
    figure = plt.figure(figsize=(17, 22))
    lines = [
        "Partition quality of TPC-H join keys",
        "",
        f"Random seed: {functions.seed}   (all random parameters: H3, Mult, MultAdd, Tab, ideal salt)",
        f"Partitions: 2^d, d = {SUMMARY_BITS.start}..{SUMMARY_BITS.stop - 1} in the summary, "
        f"d = {', '.join(map(str, DETAIL_BITS))} in the bar charts",
        "Keys: one per tuple entering the join (duplicates kept), as unsigned 64-bit integers.",
        "Composite keys are packed as (k0 << 32) | k1; decimal keys use their unscaled integer.",
        "max/avg = largest partition / (n / 2^d); 1.0 is perfectly even.",
        "",
        "Each page: top = summary over d = 1..14 (x = d, y = largest partition / fair share, log scale).",
        "Bottom three rows = bar charts for d = 4, 8, 12, one panel per function:",
        "  x = partition number 0..2^d-1 (the partition id the function computed),",
        "  y = number of keys that landed in that partition (same y-scale within a row),",
        "  dashed line = fair share n / 2^d. Flat block at the line = even; spikes / gaps = skewed / empty.",
        "",
        "Functions:",
        "  raw-low   k & (2^d - 1)                      xor-fold  XOR of the d-bit chunks of k",
        "  H3        XOR of q_j over the 1-bits of k   Mult      top d bits of k*z mod 2^64 (z odd)",
        "  MultAdd   top d bits of (a*k+b) mod 2^128    Tab       top d bits of T0[b0]^...^T7[b7]",
        "  Murmur    top d bits of fmix64(k)            ideal     top d bits of BLAKE2b(k) (reference)",
        "",
        "Pages:",
    ]
    lines += [f"  {page:3d}  {query} {join} {side}: {', '.join(columns)}"
              for page, (query, join, side, columns) in enumerate(pages, start=2)]
    figure.text(0.04, 0.97, "\n".join(lines), family="monospace", fontsize=9, va="top")
    pdf.savefig(figure)
    plt.close(figure)


def render_key_set_page(pdf, plt, key, info, n, distinct, notes, stats, detail):
    from matplotlib import ticker

    query, join, side = key
    figure = plt.figure(figsize=(17, 20))
    grid = figure.add_gridspec(5, 10, height_ratios=[3, 1.1, 2, 2, 2], width_ratios=[1] * 8 + [0.15, 1.7],
                               hspace=0.5, wspace=0.25, left=0.05, right=0.99, top=0.94, bottom=0.03)
    title = f"{query} {join} {side}: {', '.join(info['columns'])}   (n = {n:,}, distinct = {distinct:,}, {info['physical']})"
    if notes:
        title += "\n" + "; ".join(notes)
    figure.suptitle(title, fontsize=14)

    colors = dict(zip(PARTITION_FUNCTIONS, plt.get_cmap("tab10").colors))

    summary = figure.add_subplot(grid[0, :6])
    bits = list(SUMMARY_BITS)
    for name in PARTITION_FUNCTIONS:
        style = dict(color="black", linestyle="--", linewidth=2) if name == "ideal" else dict(color=colors[name])
        summary.plot(bits, [stats[(name, d)][1] for d in bits], marker="o", markersize=3, label=name, **style)
    summary.axhline(1.0, color="gray", linewidth=1)
    summary.set_yscale("log")
    low, high = summary.get_ylim()
    ticks = [t for t in [1, 1.1, 1.25, 1.5, 2, 3] + [2 ** e for e in range(2, 15)] if low <= t <= high]
    summary.yaxis.set_major_locator(ticker.FixedLocator(ticks))
    summary.yaxis.set_major_formatter(ticker.FuncFormatter(lambda value, _: f"{value:g}"))
    summary.yaxis.set_minor_formatter(ticker.NullFormatter())
    summary.set_xticks(bits)
    summary.set_xlabel("d (2^d partitions)")
    summary.set_ylabel("largest / average partition")
    summary.set_title("Summary: max/avg partition size (1.0 = perfectly even)")
    summary.legend(loc="upper left", bbox_to_anchor=(1.01, 1.0), fontsize=10)
    summary.grid(True, which="both", alpha=0.3)

    table_axis = figure.add_subplot(grid[1, :])
    table_axis.axis("off")
    header = f"{'max/avg (empty)':<16}" + "".join(f"{f'd={d}':>14}" for d in bits)
    rows = [header] + [
        f"{name:<16}" + "".join(f"{format_ratio(stats[(name, d)][1]) + ' (' + str(stats[(name, d)][0]) + ')':>14}"
                                for d in bits)
        for name in PARTITION_FUNCTIONS
    ]
    table_axis.text(0, 1, "\n".join(rows), family="monospace", fontsize=8, va="top")

    for row, d in enumerate(DETAIL_BITS, start=2):
        average = n / (1 << d)
        top = max(detail[(name, d)].max() for name in PARTITION_FUNCTIONS) * 1.05
        # One bar per partition: x = partition number (the pid the function
        # assigned), y = how many keys landed in it. Evenly spread keys give
        # a flat block at the dashed fair-share line n / 2^d.
        for column, name in enumerate(PARTITION_FUNCTIONS):
            axis = figure.add_subplot(grid[row, column])
            axis.stairs(detail[(name, d)], np.arange((1 << d) + 1), fill=True, color=colors[name], linewidth=0)
            axis.axhline(average, color="black", linestyle="--", linewidth=0.8)
            axis.set_ylim(0, top)
            axis.set_xlim(0, 1 << d)
            axis.set_xticks([0, (1 << d) // 2, (1 << d) - 1])
            axis.set_title(f"{name}, d={d}", fontsize=9)
            axis.set_xlabel(f"partition number (0..{(1 << d) - 1})", fontsize=7)
            axis.tick_params(labelsize=6)
            axis.yaxis.set_major_formatter(ticker.FuncFormatter(lambda value, _: f"{value:,.0f}"))
            if column:
                axis.set_yticklabels([])
            else:
                axis.set_ylabel("keys in partition", fontsize=8)
        figure.text(0.05, grid[row, 0].get_position(figure).y1 + 0.017,
                    f"d = {d}: {1 << d:,} partitions. Each bar is one partition; its height is how many of the "
                    f"{n:,} keys the function sent there. Dashed line = fair share ({average:,.1f} keys). "
                    f"Flat block at the line = even; spikes and gaps = skew (gaps are empty partitions).",
                    fontsize=9, style="italic")
        table_axis = figure.add_subplot(grid[row, 9])
        table_axis.axis("off")
        rows = [f"d={d}  avg={average:,.1f}", f"{'':<9}{'empty':>6}{'max/avg':>9}"] + [
            f"{name:<9}{stats[(name, d)][0]:>6}{format_ratio(stats[(name, d)][1]):>9}" for name in PARTITION_FUNCTIONS
        ]
        table_axis.text(0, 0.95, "\n".join(rows), family="monospace", fontsize=8, va="top")

    pdf.savefig(figure)
    plt.close(figure)


def run_partition_analysis(cursor, args):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.backends.backend_pdf import PdfPages

    functions = PartitionFunctions(args.seed)
    functions.self_check()
    print(f"Random seed: {args.seed} (Mult/MultAdd 128-bit self-check passed)")

    key_sets = load_key_sets(args.catalog, args.all_joins)
    if not key_sets:
        print(f"No key sets with a KeySQL in {args.catalog}; re-run analysis/join_key_catalog.py first.")
        return

    # Identical queries (same keys under the same conditions) run once.
    keys_by_sql = defaultdict(list)
    for key, info in key_sets.items():
        keys_by_sql[info["sql"]].append(key)
    print(f"{len(key_sets)} key sets, {len(keys_by_sql)} distinct queries\n")

    results = {}
    for sql, set_keys in keys_by_sql.items():
        columns = key_sets[set_keys[0]]["columns"]
        start = time.time()
        keys, notes = fetch_keys(cursor, sql, columns)
        stats, detail = partition_stats(functions, keys) if len(keys) else ({}, {})
        distinct = len(np.unique(keys))
        for key in set_keys:
            results[key] = (len(keys), distinct, notes, stats, detail)
        print(f"  {', '.join(':'.join(key) for key in sorted(set_keys, key=key_set_order))}: "
              f"{', '.join(columns)} n={len(keys):,} distinct={distinct:,} ({time.time() - start:.1f}s)")
        for note in notes:
            print(f"    note: {note}")
        if stats:
            print("    " + f"{'max/avg (empty)':<16}" + "".join(f"{f'd={d}':>13}" for d in DETAIL_BITS))
            for name in PARTITION_FUNCTIONS:
                print("    " + f"{name:<16}" + "".join(
                    f"{format_ratio(stats[(name, d)][1]) + ' (' + str(stats[(name, d)][0]) + ')':>13}"
                    for d in DETAIL_BITS))

    os.makedirs(args.plot_dir, exist_ok=True)
    ordered = [key for key in sorted(results, key=key_set_order) if results[key][0]]
    skipped = sorted(set(results) - set(ordered), key=key_set_order)
    if skipped:
        print(f"\nNo keys (empty input), no page: {', '.join(':'.join(key) for key in skipped)}")

    stats_path = output_path("partition_stats", args.tag, args.plot_dir)
    with open(stats_path, "w", newline="") as stats_file:
        writer = csv.writer(stats_file)
        writer.writerow(["Query", "Join", "Side", "Columns", "N", "Distinct", "Function", "D", "Partitions", "Empty", "MaxOverAvg"])
        for key in ordered:
            n, distinct, _, stats, _ = results[key]
            for name in PARTITION_FUNCTIONS:
                for d in SUMMARY_BITS:
                    empty, ratio = stats[(name, d)]
                    writer.writerow([*key, " + ".join(key_sets[key]["columns"]), n, distinct, name, d, 1 << d, empty, f"{ratio:.4f}"])

    pdf_path = output_path("partition_plots", args.tag, args.plot_dir)
    print(f"\nRendering {len(ordered)} pages...")
    with PdfPages(pdf_path) as pdf:
        render_cover_page(pdf, plt, functions, [(*key, key_sets[key]["columns"]) for key in ordered])
        for key in ordered:
            n, distinct, notes, stats, detail = results[key]
            render_key_set_page(pdf, plt, key, key_sets[key], n, distinct, notes, stats, detail)

    print(f"Plots written to {pdf_path}")
    print(f"Statistics written to {stats_path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--catalog", default=None,
                         help="join key catalog CSV produced by join_key_catalog.py "
                              "(default: analysis/results/join_keys_tpchSf<scale>.csv)")
    parser.add_argument("--scale", type=str, default=None,
                         help="TPC-H scale factor to load (default: read from the catalog name, else 1)")
    parser.add_argument("--db", dest="db_dir", default=DEFAULT_DB_DIR, help="database directory (default: <repo>/db)")
    parser.add_argument("--data", dest="data_dir", default=DEFAULT_DATA_DIR, help="data directory (default: <repo>/data)")
    parser.add_argument("--partition-plots", action="store_true",
                         help="instead of discarding the keys, test how evenly each partition function spreads them "
                              "and write a PDF (one page per query/join/side) plus a statistics CSV")
    parser.add_argument("--plot-dir", default=DEFAULT_PLOT_DIR,
                         help="output directory for --partition-plots; files are named "
                              "partition_plots_<input>.pdf / partition_stats_<input>.csv (default: analysis/results)")
    parser.add_argument("--seed", type=int, default=42,
                         help="random seed for the partition functions' parameters (default: 42)")
    parser.add_argument("--all-joins", action="store_true",
                         help="with --partition-plots, also include joins that aren't hash joins "
                              "(indexnljoin, singletonjoin)")
    args = parser.parse_args()

    # Paths given on the command line are relative to where the script was
    # called from; resolve them before switching to the repository root.
    args.catalog, args.scale, args.tag = resolve_catalog(args.catalog, args.scale)
    print(f"Catalog: {args.catalog} (scale {args.scale})")
    args.plot_dir = os.path.abspath(args.plot_dir)
    db_dir = os.path.abspath(args.db_dir)
    data_dir = os.path.abspath(args.data_dir)
    os.chdir(REPO_ROOT)

    info_by_sql, incomplete_by_sql, sources_by_sql = load_key_groups(args.catalog)
    if not info_by_sql:
        print(f"No traceable keys found in {args.catalog}; run analysis/join_key_catalog.py first.")
        return

    os.makedirs(db_dir, exist_ok=True)
    os.makedirs(data_dir, exist_ok=True)

    benchmark_map = benchmarks()
    benchmark = benchmark_map["tpch"].instantiate(data_dir, {"scale": decimal.Decimal(args.scale)})

    dbms_descriptions = database_systems()
    params = {"version": "latest"}
    settings = {"usedirectio": True}

    print(f"Preparing TPC-H scale {args.scale} data...")
    benchmark.dbgen()

    if not args.partition_plots:
        print(f"\n{len(info_by_sql)} distinct extraction quer{'y' if len(info_by_sql) == 1 else 'ies'} to run "
              f"(rows are counted and discarded, nothing is written to disk):\n")

    with dbms_descriptions["umbra"].instantiate(benchmark, db_dir, data_dir, params, settings) as dbms:
        print("Loading database into Umbra...")
        dbms.load_database()
        print("Connected.\n")

        if args.partition_plots:
            run_partition_analysis(dbms.cursor, args)
            return

        for sql, (table, column) in sorted(info_by_sql.items()):
            start = time.time()
            row_count = stream_and_discard(dbms.cursor, sql)
            elapsed = time.time() - start

            note = ""
            if incomplete_by_sql[sql]:
                note = "  [INCOMPLETE: additional pre-join filtering exists and was not reconstructed]"

            sources = sources_by_sql[sql]
            print(f"  {table}.{column:<15} rows={row_count:,} time={elapsed:.2f}s{note}")
            print(f"    sql: {sql}")
            print(f"    used by: {', '.join(sources)}")


if __name__ == "__main__":
    main()
