"""
File locations and naming convention shared by the analysis scripts.

Every output is named after the captured-plan file it was derived from:
its "tag" is that file's name without extension (test/umbra/tpchSf1.csv ->
"tpchSf1"), and all outputs go to analysis/results/:

    join_statistics_tpchSf1.csv   analysis.py: per-join sizes
    plan_report_tpchSf1.txt       analysis.py: full plan/join report
    join_keys_tpchSf1.csv         join_key_catalog.py: key catalog
    partition_plots_tpchSf1.pdf   extract_join_key_values.py --partition-plots
    partition_stats_tpchSf1.csv   extract_join_key_values.py --partition-plots
    join_indices_tpchSf1/         join_indices.py: matched tuple indices per join
    join_indices_tpchSf1.csv      join_indices.py: one summary row per join

The TPC-H scale factor is read back from the tag (tpchSf10 -> "10"), so the
scripts that need a live database can check that they load the scale the
catalog was built for.
"""
import os
import re

ANALYSIS_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(ANALYSIS_DIR)
PLANS_DIR = os.path.join(REPO_ROOT, "test", "umbra")
RESULTS_DIR = os.path.join(ANALYSIS_DIR, "results")
DEFAULT_SCALE = "1"

OUTPUT_FILES = {
    "join_statistics": "join_statistics_{tag}.csv",
    "plan_report": "plan_report_{tag}.txt",
    "join_keys": "join_keys_{tag}.csv",
    "partition_plots": "partition_plots_{tag}.pdf",
    "partition_stats": "partition_stats_{tag}.csv",
    "join_indices": "join_indices_{tag}",  # a directory of <query>_<join>.npz files
    "join_indices_summary": "join_indices_{tag}.csv",
}


def plans_for_scale(scale):
    """Captured-plan CSV for a TPC-H scale factor (test/umbra/tpchSf<scale>.csv)."""
    return os.path.join(PLANS_DIR, f"tpchSf{scale}.csv")


def tag_for_scale(scale):
    return f"tpchSf{scale}"


def input_tag(path):
    """Tag of a captured-plan file: its name without extension."""
    return os.path.splitext(os.path.basename(path))[0]


def scale_from_tag(tag):
    """TPC-H scale factor encoded in a tag ("tpchSf10" -> "10"), or None."""
    match = re.search(r"Sf([0-9.]+)$", tag)
    return match.group(1) if match else None


def output_path(kind, tag, directory=RESULTS_DIR):
    return os.path.join(directory, OUTPUT_FILES[kind].format(tag=tag))


def tag_from_output(path, kind):
    """Inverse of output_path(): "join_keys_tpchSf10.csv" -> "tpchSf10", or
    None if the file name doesn't follow the convention."""
    prefix, suffix = OUTPUT_FILES[kind].split("{tag}")
    name = os.path.basename(path)
    if name.startswith(prefix) and name.endswith(suffix) and len(name) > len(prefix) + len(suffix):
        return name[len(prefix):len(name) - len(suffix)]
    return None


def resolve_input(input_path, scale):
    """The captured-plan file to read: --input if given, else the file for --scale."""
    return os.path.abspath(input_path) if input_path else plans_for_scale(scale or DEFAULT_SCALE)


def resolve_catalog(catalog_path, scale):
    """Pick the join key catalog and the scale to load for it.

    Returns (catalog_path, scale, tag). Without --catalog, the catalog for
    --scale (default 1) is used. With --catalog, the scale is read from its
    name; an explicit --scale that contradicts it is an error, since the
    queries would run against a database of the wrong size.
    """
    if catalog_path is None:
        scale = scale or DEFAULT_SCALE
        tag = tag_for_scale(scale)
        return output_path("join_keys", tag), scale, tag

    catalog_path = os.path.abspath(catalog_path)
    tag = tag_from_output(catalog_path, "join_keys")
    catalog_scale = scale_from_tag(tag) if tag else None
    if scale and catalog_scale and scale != catalog_scale:
        raise SystemExit(f"--scale {scale} doesn't match the catalog {os.path.basename(catalog_path)} "
                         f"(built for scale {catalog_scale})")
    scale = scale or catalog_scale
    if scale is None:
        raise SystemExit(f"Can't tell the scale factor from {os.path.basename(catalog_path)}; pass --scale")
    return catalog_path, scale, tag or tag_for_scale(scale)
