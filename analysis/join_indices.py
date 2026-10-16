#!/usr/bin/env python3
"""
For every join in the captured Umbra plans, find which tuples of the build
side and which tuples of the probe side end up in the join's final result,
and write their indices to NumPy files.

Each side's subtree is rendered back to SQL exactly as join_key_catalog.py
does, so a side's tuples are the same ones the key catalog describes. The
tuples of a side are numbered 0..n-1 by

    row_number() OVER (ORDER BY <key columns>, <other join-condition columns>) - 1

Tuples that tie on all of these columns are indistinguishable to the join
(either all of them match or none do), so the matched sets don't depend on
how ties are ordered. Each output file stores this ordered side query
(build_sql / probe_sql); re-running it gives the tuple list the indices
point into.

A tuple counts as matched if it satisfies the *whole* join condition with
some tuple of the other side: equal keys and every extra condition (e.g.
Q21's l_suppkey <> l_suppkey). Per join type:

    inner   build_idx / probe_idx: tuples that have at least one partner
    semi    the same; the kept side's set is the join's result
    anti    the kept side's tuples WITHOUT a partner (the result);
            the other side's array is empty

Outputs (see naming.py), e.g. for --scale 1:
    analysis/results/join_indices_tpchSf1/<query>_<join>.npz   e.g. 8_J6.npz
    analysis/results/join_indices_tpchSf1.csv                  one row per join

    .venv/bin/python analysis/join_indices.py --scale 1
"""
import argparse
import csv
import os
import sys
import time

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import add_database_arguments, fetch_rows, umbra_session  # noqa: E402
from join_key_catalog import (  # noqa: E402
    collect_joins, determine_build_probe, extract_hash_join_key_ius, get_cardinality, get_output_ius,
    index_operators, joins_in, node_system, parse_json, render, translate_conjuncts,
)
from naming import input_tag, output_path, resolve_input, scale_from_tag  # noqa: E402

SUMMARY_COLUMNS = [
    "Query", "Join", "Type", "Physical", "KeptSide", "BuildSize", "ProbeSize",
    "BuildMatched", "ProbeMatched", "ResultRows", "PlanResultRows", "Status",
]


def referenced_ius(expr, found=None):
    """All IUs an expression tree references, in first-seen order."""
    if found is None:
        found = []
    if isinstance(expr, dict):
        if expr.get("expression") == "iuref" and expr.get("iu") not in found:
            found.append(expr.get("iu"))
        for value in expr.values():
            referenced_ius(value, found)
    elif isinstance(expr, list):
        for value in expr:
            referenced_ius(value, found)
    return found


class JoinSpec:
    """Everything needed to compute one join's matched index sets."""

    def __init__(self, query, join_node, operators):
        self.query = query
        self.join_id = join_node.get("_attrs", {}).get("operator_id")
        system = node_system(join_node)
        self.jointype = system.get("type") or "inner"
        self.physical = system.get("physicalOperator", "")
        self.plan_rows = get_cardinality(join_node)[1]
        self.problem = None
        self.kept_side = ""

        children = join_node.get("_children", [])
        if len(children) != 2:
            self.problem = "join without two inputs"
            return
        build, probe = determine_build_probe(children[0], children[1])
        if self.jointype != "inner":
            keep = children[0] if self.jointype.startswith("left") else children[1]
            self.kept_side = "build" if keep is build else "probe"

        rendered = {
            "build": render(build, operators, joins_in(build), frozenset()),
            "probe": render(probe, operators, joins_in(probe), frozenset()),
        }
        for side, side_rendered in rendered.items():
            if side_rendered is None:
                self.problem = f"{side} side can't be rendered as SQL"
                return
            if side_rendered.incomplete:
                self.problem = f"{side} side is incomplete (a filter couldn't be translated)"
                return

        # Columns per side: hash keys first (in key order), then any other
        # column the join condition uses.
        condition = system.get("condition")
        hash_keys = extract_hash_join_key_ius(join_node, get_output_ius(build), get_output_ius(probe))
        ius = {"build": [b for b, _ in hash_keys], "probe": [p for _, p in hash_keys]}
        for iu in referenced_ius(condition):
            side = "build" if iu in rendered["build"].columns else "probe" if iu in rendered["probe"].columns else None
            if side is None:
                self.problem = f"condition references {iu}, which neither side provides"
                return
            if iu not in ius[side]:
                ius[side].append(iu)

        self.key_columns = [f"{rendered['build'].origins.get(b, ('', b))[1] or b}={rendered['probe'].origins.get(p, ('', p))[1] or p}"
                            for b, p in hash_keys]
        self.side_sql, alias_columns = {}, {}
        for side, alias in (("build", "b"), ("probe", "p")):
            names = [f"c{i}" for i in range(len(ius[side]))]
            inner = rendered[side].select_many(
                [(rendered[side].columns[iu], name) for iu, name in zip(ius[side], names)]
            ) if names else rendered[side].select("1", alias="c_unused")
            order = f"ORDER BY {', '.join(names)}" if names else ""
            self.side_sql[side] = (
                f"SELECT row_number() OVER ({order}) - 1 AS idx{''.join(', ' + n for n in names)} "
                f"FROM ({inner}) AS s"
            )
            alias_columns.update({iu: f"{alias}.{name}" for iu, name in zip(ius[side], names)})

        terms, complete = translate_conjuncts(condition, alias_columns) if condition else ([], True)
        if not terms or not complete:
            self.problem = "join condition can't be fully translated"
            return
        self.condition_sql = " AND ".join(terms)

    @property
    def name(self):
        return f"{self.query.split('.')[0]}_J{self.join_id}"

    def with_clause(self):
        return f"WITH b AS ({self.side_sql['build']}), p AS ({self.side_sql['probe']})"

    def matched_sql(self, side, matched=True):
        own, other = ("b", "p") if side == "build" else ("p", "b")
        exists = "EXISTS" if matched else "NOT EXISTS"
        # No ORDER BY: at scale 10 Umbra fails with "unable to allocate memory"
        # when sorting this result (Q9), so the indices are sorted in NumPy.
        return (f"{self.with_clause()} SELECT {own}.idx FROM {own} "
                f"WHERE {exists} (SELECT 1 FROM {other} WHERE {self.condition_sql})")


def fetch_indices(cursor, sql):
    """Run a matched-set query; returns its indices sorted ascending."""
    frame = fetch_rows(cursor, sql, dtype=np.int64)
    return np.sort(frame[0].to_numpy()) if not frame.empty else np.zeros(0, dtype=np.int64)


def index_dtype(size):
    return np.uint32 if size < 2 ** 32 else np.uint64


def compute(cursor, spec):
    """Run the queries for one join; returns (arrays for the npz, summary row)."""
    sizes = fetch_rows(cursor, f"{spec.with_clause()} SELECT (SELECT count(*) FROM b), (SELECT count(*) FROM p)",
                       dtype=np.int64)
    build_size, probe_size = int(sizes.iloc[0, 0]), int(sizes.iloc[0, 1])

    empty = np.zeros(0, dtype=np.int64)
    if spec.jointype.endswith("anti"):
        kept = fetch_indices(cursor, spec.matched_sql(spec.kept_side, matched=False))
        build_idx, probe_idx = (kept, empty) if spec.kept_side == "build" else (empty, kept)
        result_rows = len(kept)
    else:
        build_idx = fetch_indices(cursor, spec.matched_sql("build"))
        probe_idx = fetch_indices(cursor, spec.matched_sql("probe"))
        if spec.jointype == "inner":
            result_rows = int(fetch_rows(
                cursor, f"{spec.with_clause()} SELECT count(*) FROM b, p WHERE {spec.condition_sql}",
                dtype=np.int64).iloc[0, 0])
        else:
            result_rows = len(build_idx if spec.kept_side == "build" else probe_idx)

    arrays = {
        "build_idx": build_idx.astype(index_dtype(build_size)),
        "probe_idx": probe_idx.astype(index_dtype(probe_size)),
        "build_size": np.int64(build_size),
        "probe_size": np.int64(probe_size),
        "join_type": np.array(spec.jointype),
        "physical": np.array(spec.physical),
        "kept_side": np.array(spec.kept_side),
        "key_columns": np.array(spec.key_columns),
        "build_sql": np.array(spec.side_sql["build"]),
        "probe_sql": np.array(spec.side_sql["probe"]),
    }
    row = {
        "BuildSize": build_size, "ProbeSize": probe_size,
        "BuildMatched": len(build_idx), "ProbeMatched": len(probe_idx),
        "ResultRows": result_rows,
        "Status": "ok" if result_rows == spec.plan_rows else "result differs from plan",
    }
    return arrays, row


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--scale", default=None,
                        help="TPC-H scale factor; reads test/umbra/tpchSf<scale>.csv and loads that scale (default: 1)")
    parser.add_argument("--input", default=None,
                        help="captured plan CSV; overrides --scale (its name must contain Sf<scale>)")
    parser.add_argument("--all-joins", action="store_true",
                        help="also include joins that aren't hash joins (indexnljoin, singletonjoin)")
    parser.add_argument("--out-dir", default=None,
                        help="where to write join_indices_<input>/ and join_indices_<input>.csv (default: analysis/results)")
    add_database_arguments(parser)
    args = parser.parse_args()

    plans = resolve_input(args.input, args.scale)
    tag = input_tag(plans)
    scale = args.scale or scale_from_tag(tag)
    if scale is None:
        parser.error(f"can't tell the scale factor from {os.path.basename(plans)}; pass --scale")
    out_kwargs = {"directory": os.path.abspath(args.out_dir)} if args.out_dir else {}
    index_dir = output_path("join_indices", tag, **out_kwargs)
    summary_path = output_path("join_indices_summary", tag, **out_kwargs)
    os.makedirs(index_dir, exist_ok=True)
    print(f"Plans: {plans} (scale {scale})")

    specs = []
    for _, row in pd.read_csv(plans).iterrows():
        plan = parse_json(row["plan"])
        if not plan or not plan.get("queryPlan"):
            continue
        operators = index_operators(plan["queryPlan"])
        for join in collect_joins(plan["queryPlan"]):
            spec = JoinSpec(row["query"], join, operators)
            if args.all_joins or spec.physical == "hashjoin":
                specs.append(spec)

    summary = []
    with umbra_session(scale, args.db_dir, args.data_dir) as dbms:
        for spec in specs:
            row = {"Query": spec.query, "Join": f"J{spec.join_id}", "Type": spec.jointype,
                   "Physical": spec.physical, "KeptSide": spec.kept_side, "PlanResultRows": spec.plan_rows}
            label = f"{spec.query:7} J{spec.join_id:<3} {spec.jointype:9} {spec.physical:13}"
            if spec.problem:
                row["Status"] = f"skipped: {spec.problem}"
                summary.append(row)
                print(f"  {label} SKIPPED: {spec.problem}")
                continue
            start = time.time()
            arrays, computed = compute(dbms.cursor, spec)
            row.update(computed)
            summary.append(row)
            np.savez_compressed(os.path.join(index_dir, f"{spec.name}.npz"), **arrays)
            print(f"  {label} build {row['BuildMatched']:,}/{row['BuildSize']:,}  "
                  f"probe {row['ProbeMatched']:,}/{row['ProbeSize']:,}  "
                  f"result {row['ResultRows']:,} (plan {spec.plan_rows:,}) "
                  f"{'' if row['Status'] == 'ok' else row['Status'].upper() + ' '}({time.time() - start:.1f}s)")

    with open(summary_path, "w", newline="") as summary_file:
        writer = csv.DictWriter(summary_file, fieldnames=SUMMARY_COLUMNS)
        writer.writeheader()
        writer.writerows(summary)

    statuses = pd.Series([row["Status"] for row in summary]).value_counts()
    print("\nStatus: " + ", ".join(f"{status}={count}" for status, count in statuses.items()))
    print(f"Index files written to {index_dir}")
    print(f"Summary written to {summary_path}")


if __name__ == "__main__":
    main()
