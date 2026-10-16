#!/usr/bin/env python3
"""
Run the whole join analysis for one captured-plan file, step by step:

  analysis   analysis.py               join statistics CSV + plan report TXT
  catalog    join_key_catalog.py       join key catalog CSV
  validate   validate_join_key_catalog.py
                                       row counts vs. the plan (live Umbra)
  indices    join_indices.py           matched tuple indices per join (live Umbra)
  extract    extract_join_key_values.py
                                       run the key queries, discard values (live Umbra)
  plots      extract_join_key_values.py --partition-plots
                                       partition plots PDF + statistics CSV (live Umbra)

All outputs go to analysis/results/, named after the input file (see
naming.py), e.g. for --scale 1: join_statistics_tpchSf1.csv,
plan_report_tpchSf1.txt, join_keys_tpchSf1.csv, partition_plots_tpchSf1.pdf,
partition_stats_tpchSf1.csv, join_indices_tpchSf1/ + join_indices_tpchSf1.csv.

    .venv/bin/python analysis/run_pipeline.py --scale 1
    .venv/bin/python analysis/run_pipeline.py --scale 10 --steps analysis,catalog
"""
import argparse
import os
import subprocess
import sys
import time

from naming import input_tag, output_path, resolve_input, scale_from_tag

ANALYSIS_DIR = os.path.dirname(os.path.abspath(__file__))
STEPS = ("analysis", "catalog", "validate", "indices", "extract", "plots")
DEFAULT_STEPS = "analysis,catalog,plots"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--scale", default=None,
                        help="TPC-H scale factor; uses test/umbra/tpchSf<scale>.csv (default: 1)")
    parser.add_argument("--input", default=None,
                        help="captured plan CSV; overrides --scale (its name must contain Sf<scale> "
                             "for the database steps)")
    parser.add_argument("--steps", default=DEFAULT_STEPS,
                        help=f"comma-separated steps to run, in pipeline order, from: {', '.join(STEPS)} "
                             f"(default: {DEFAULT_STEPS})")
    parser.add_argument("--seed", type=int, default=42, help="random seed for the partition functions (default: 42)")
    parser.add_argument("--all-joins", action="store_true",
                        help="plots/indices steps: also include joins that aren't hash joins")
    args = parser.parse_args()

    steps = [step.strip() for step in args.steps.split(",") if step.strip()]
    unknown = [step for step in steps if step not in STEPS]
    if unknown:
        parser.error(f"unknown step(s): {', '.join(unknown)}; choose from {', '.join(STEPS)}")

    plans = resolve_input(args.input, args.scale)
    tag = input_tag(plans)
    scale = args.scale or scale_from_tag(tag)
    if not os.path.isfile(plans):
        parser.error(f"plan file not found: {plans}")
    if scale is None and any(step in ("validate", "indices", "extract", "plots") for step in steps):
        parser.error(f"can't tell the scale factor from {os.path.basename(plans)}; pass --scale")

    catalog = output_path("join_keys", tag)
    db_args = ["--catalog", catalog, "--scale", scale] if scale else []
    commands = {
        "analysis": ["analysis.py", "--input", plans],
        "catalog": ["join_key_catalog.py", "--input", plans],
        "validate": ["validate_join_key_catalog.py", "--plans", plans, *db_args],
        "indices": ["join_indices.py", "--input", plans, *(["--scale", scale] if scale else []),
                    *(["--all-joins"] if args.all_joins else [])],
        "extract": ["extract_join_key_values.py", *db_args],
        "plots": ["extract_join_key_values.py", *db_args, "--partition-plots", "--seed", str(args.seed),
                  *(["--all-joins"] if args.all_joins else [])],
    }

    print(f"Input: {plans} (tag {tag})\nSteps: {', '.join(step for step in STEPS if step in steps)}")
    for step in STEPS:  # always in pipeline order
        if step not in steps:
            continue
        script, *script_args = commands[step]
        print(f"\n=== {step}: {script} {' '.join(script_args)}", flush=True)
        start = time.time()
        result = subprocess.run([sys.executable, os.path.join(ANALYSIS_DIR, script), *script_args])
        if result.returncode != 0:
            sys.exit(f"Step '{step}' failed (exit code {result.returncode}); stopping.")
        print(f"=== {step} done in {time.time() - start:.0f}s", flush=True)

    print("\nOutputs in analysis/results/:")
    for kind in ("join_statistics", "plan_report", "join_keys", "partition_plots", "partition_stats",
                 "join_indices", "join_indices_summary"):
        path = output_path(kind, tag)
        if os.path.exists(path):
            print(f"  {os.path.basename(path)}")


if __name__ == "__main__":
    main()
