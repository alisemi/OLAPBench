import argparse
import contextlib
import os
import pandas as pd
import json

# Default paths follow the naming convention in naming.py (outputs go to
# analysis/results/, named after the input file), so the script can be run
# from any directory.
from naming import input_tag, output_path, resolve_input

# ============================================================
# CLI arguments
# ============================================================

_parser = argparse.ArgumentParser(description="Analyze captured Umbra query plans.")
_parser.add_argument("--scale", default=None,
                      help="TPC-H scale factor; reads test/umbra/tpchSf<scale>.csv (default: 1)")
_parser.add_argument("--input", default=None,
                      help="captured plan CSV to read; overrides --scale")
_parser.add_argument("--output", default=None,
                      help="join statistics CSV to write (default: analysis/results/join_statistics_<input>.csv)")
_parser.add_argument("--report", default=None,
                      help="text report of every plan and join, i.e. what this script used to print "
                           "(default: analysis/results/plan_report_<input>.txt)")
_args = _parser.parse_args()
_args.input = resolve_input(_args.input, _args.scale)
_tag = input_tag(_args.input)
_args.output = os.path.abspath(_args.output) if _args.output else output_path("join_statistics", _tag)
_args.report = os.path.abspath(_args.report) if _args.report else output_path("plan_report", _tag)
os.makedirs(os.path.dirname(_args.output), exist_ok=True)
os.makedirs(os.path.dirname(_args.report), exist_ok=True)
print(f"Reading plans from: {_args.input}")

# ============================================================
# Load CSV
# ============================================================

df = pd.read_csv(_args.input)


# ============================================================
# JSON helpers
# ============================================================


def parse_json(value):
    """Parse JSON stored in the CSV."""

    if pd.isna(value) or not value:
        return None

    try:
        return json.loads(value)
    except (json.JSONDecodeError, TypeError):
        return None


def parse_system_representation(value):
    """
    Parse Umbra's system_representation.

    This is JSON embedded inside the plan JSON and may therefore
    need to be decoded more than once.
    """

    if not value:
        return None

    try:
        parsed = json.loads(value)

        while isinstance(parsed, str):
            parsed = json.loads(parsed)

        if isinstance(parsed, list) and parsed:
            parsed = parsed[0]

        return parsed

    except (json.JSONDecodeError, TypeError):
        return None


# ============================================================
# Formatting
# ============================================================


def format_number(value):

    if value is None:
        return "unknown"

    if isinstance(value, float) and value.is_integer():
        value = int(value)

    if isinstance(value, (int, float)):
        return f"{value:,}"

    return str(value)


def format_type(type_info):
    """
    Convert Umbra type metadata into readable SQL-ish notation.
    """

    if not isinstance(type_info, dict):
        return "unknown"

    type_name = type_info.get("type", "unknown")

    if "precision" in type_info:

        precision = type_info.get("precision")

        scale = type_info.get("scale")

        if scale is not None:

            return f"{type_name}" f"({precision},{scale})"

        return f"{type_name}" f"({precision})"

    return type_name


def get_type_size(type_info_or_name):
    """
    Estimate the physical/logical size in bytes of a value.

    This is intentionally a simple type-size model.
    It is NOT claiming to reproduce Umbra's internal tuple layout.

    Returns:
        integer number of bytes, or None if unknown.
    """

    # --------------------------------------------------------
    # Handle a type-info dictionary
    # --------------------------------------------------------

    if isinstance(type_info_or_name, dict):

        type_name = type_info_or_name.get("type")

        if not type_name:
            return None

        type_name = str(type_name).lower()

    # --------------------------------------------------------
    # Handle a formatted type string
    # --------------------------------------------------------

    elif isinstance(type_info_or_name, str):

        type_name = type_info_or_name.lower()

    else:

        return None

    # --------------------------------------------------------
    # Remove parameters
    #
    # numeric(12,2) -> numeric
    # char(25)      -> char
    # --------------------------------------------------------

    base_type = type_name.split("(", 1)[0].strip()

    sizes = {
        "boolean": 1,
        "bool": 1,

        "tinyint": 1,
        "smallint": 2,
        "integer": 4,
        "int": 4,
        "bigint": 8,

        "real": 4,
        "float": 8,
        "double": 8,

        "date": 4,
        "time": 8,
        "timestamp": 8,

        "numeric": 8,
        "decimal": 8,
        "bignumeric": 16,

        "char": None,
        "varchar": None,
        "string": None,
    }

    return sizes.get(base_type)


def get_column_size(type_name):
    """
    Return the estimated byte size for a column type.

    Examples:

        integer       -> 4
        bigint        -> 8
        char(25)      -> 16
        numeric(12,2) -> 8

    Returns None when the size cannot be determined.
    """

    if not isinstance(type_name, str):
        return None

    type_name = type_name.lower().strip()

    # --------------------------------------------------------
    # CHAR(n)
    # --------------------------------------------------------

    if type_name.startswith("char(") or type_name.startswith("text("):
        return 16

    # --------------------------------------------------------
    # VARCHAR(n)
    #
    # For now we use declared maximum length.
    # Later we can distinguish maximum vs actual size.
    # --------------------------------------------------------

    if type_name.startswith("varchar("):

        try:
            length = type_name.split("(", 1)[1].rstrip(")")

            return int(length)

        except (ValueError, IndexError):

            return None

    # --------------------------------------------------------
    # Everything else
    # --------------------------------------------------------

    return get_type_size(type_name)


def calculate_columns_size(columns):
    """
    Calculate the total size of a list of output columns.

    Returns:
        {
            "size": total_bytes_or_None,
            "columns": [
                {
                    ...
                    "size": ...
                }
            ]
        }
    """

    total = 0
    unknown = False

    result = []

    for column in columns:

        type_name = column.get("type", "unknown")

        size = get_column_size(type_name)

        item = dict(column)

        item["size"] = size

        result.append(item)

        if size is None:

            unknown = True

        else:

            total += size

    return {
        "size": None if unknown else total,
        "columns": result,
    }


def calculate_join_key_size(join_keys):
    """
    Calculate the logical width of the hash-join key.

    Each key is represented as:

        {
            "build": {...},
            "probe": {...}
        }

    We count the key once, using the build-side width.
    """

    if not join_keys:
        return None

    total = 0

    for key in join_keys:

        build = key.get("build", {})

        if not isinstance(build, dict):
            return None

        size = get_column_size(build.get("type"))

        if size is None:
            return None

        total += size

    return total


def split_key_and_data_columns(columns, key_iu_names):
    """
    Split an operator's output columns into:

        key columns
        data columns

    based on IU names.

    The join key itself is excluded from the data/payload.
    """

    key_columns = []
    data_columns = []

    for column in columns:

        iu = column.get("name")

        if iu in key_iu_names:

            key_columns.append(column)

        else:

            data_columns.append(column)

    return key_columns, data_columns


def analyze_join_input(input_info, key_iu_names):
    """
    Calculate key and payload information for one Join input.
    """

    if input_info is None:
        return None

    columns = input_info.get("output_columns", [])

    key_columns, data_columns = split_key_and_data_columns(
        columns,
        key_iu_names
    )

    key_result = calculate_columns_size(key_columns)

    data_result = calculate_columns_size(data_columns)

    return {
        "operator_id": input_info.get("operator_id"),
        "operator": input_info.get("operator"),
        "table": input_info.get("table"),

        "cardinality": input_info.get("cardinality"),

        "key_columns": key_result["columns"],
        "key_size": key_result["size"],

        "data_columns": data_result["columns"],
        "data_size": data_result["size"],
    }


def analyze_join(join_node, iu_metadata):

    attrs = join_node.get("_attrs", {})

    join_id = attrs.get("operator_id")

    # --------------------------------------------------------
    # Join condition
    # --------------------------------------------------------

    condition = extract_join_condition(
        join_node,
        iu_metadata
    )

    # --------------------------------------------------------
    # Direct children
    # --------------------------------------------------------

    children = join_node.get("_children", [])

    if len(children) < 2:
        return None

    left = children[0]
    right = children[1]

    # --------------------------------------------------------
    # Determine physical build/probe side.
    #
    # For now: smaller exact cardinality becomes build.
    # --------------------------------------------------------

    left_cardinality = get_cardinality(left)
    right_cardinality = get_cardinality(right)

    left_exact = left_cardinality.get("exact")
    right_exact = right_cardinality.get("exact")

    if (
        left_exact is not None
        and right_exact is not None
    ):

        if left_exact <= right_exact:
            build = left
            probe = right
        else:
            build = right
            probe = left

    else:

        # Fallback when exact cardinality is unavailable.
        build = left
        probe = right

    # --------------------------------------------------------
    # Extract candidate hash keys
    # --------------------------------------------------------

    hash_keys = extract_hash_join_keys(
        condition,
        build,
        probe,
        iu_metadata
    )

    # --------------------------------------------------------
    # Identify key IUs
    # --------------------------------------------------------

    build_key_ius, probe_key_ius = get_join_key_ius(
        hash_keys
    )

    # --------------------------------------------------------
    # Operator information
    # --------------------------------------------------------

    build_info = get_operator_info(
        build,
        iu_metadata
    )

    probe_info = get_operator_info(
        probe,
        iu_metadata
    )

    # --------------------------------------------------------
    # Analyze key/data sizes
    # --------------------------------------------------------

    build_analysis = analyze_join_input(
        build_info,
        build_key_ius
    )

    probe_analysis = analyze_join_input(
        probe_info,
        probe_key_ius
    )

    # --------------------------------------------------------
    # Join output
    # --------------------------------------------------------

    output_columns = extract_output_columns(
        join_node,
        iu_metadata
    )

    return {
        "operator_id": join_id,

        # Umbra's logical join type (inner, leftsemi, leftanti,
        # rightanti, ...) and physical method (hash, index, singleton).
        "join_type": attrs.get("type"),
        "method": attrs.get("method"),

        "condition": condition,

        "hash_keys": hash_keys,

        "build": build_analysis,

        "probe": probe_analysis,

        "output": {
            "cardinality": get_cardinality(join_node),
            "columns": output_columns,
        },
    }


def print_join_analysis(result):
    """
    Print a readable summary of one Join.

    Shows:
        - join ID
        - hash keys
        - build side
        - probe side
        - key/data columns
        - key/data sizes
        - cardinalities
        - join output
    """

    if not isinstance(result, dict):
        return

    print()
    print("=" * 100)
    print(f"JOIN {result.get('operator_id')}")
    print(f"type={result.get('join_type')}, method={result.get('method')}")
    print("=" * 100)

    # ========================================================
    # Join condition
    # ========================================================

    condition = result.get("condition")

    if condition:

        print()
        print("JOIN CONDITION:")

        for predicate in condition.get("conditions", []):

            left = predicate.get("left", {})
            right = predicate.get("right", {})

            print(
                f"  {left.get('expression', 'unknown')} "
                f"{predicate.get('operator', 'unknown')} "
                f"{right.get('expression', 'unknown')}"
            )

    # ========================================================
    # Hash keys
    # ========================================================

    hash_keys = result.get("hash_keys", [])

    print()
    print("HASH JOIN KEYS:")

    if not hash_keys:

        print("  None")

    else:

        for key in hash_keys:

            build = key.get("build", {})
            probe = key.get("probe", {})

            print(
                f"  BUILD: {build.get('expression', 'unknown')} "
                f"[{build.get('type', 'unknown')}]"
            )

            print(
                f"  PROBE: {probe.get('expression', 'unknown')} "
                f"[{probe.get('type', 'unknown')}]"
            )

    # ========================================================
    # Build side
    # ========================================================

    print()
    print("BUILD INPUT:")

    print_join_side(result.get("build"))

    # ========================================================
    # Probe side
    # ========================================================

    print()
    print("PROBE INPUT:")

    print_join_side(result.get("probe"))

    # ========================================================
    # Output
    # ========================================================

    output = result.get("output", {})

    print()
    print("JOIN OUTPUT:")

    cardinality = output.get("cardinality", {})

    print(
        "  cardinality: "
        f"estimated={format_number(cardinality.get('estimated'))}, "
        f"exact={format_number(cardinality.get('exact'))}"
    )

    columns = output.get("columns", [])

    if columns:

        print("  columns:")

        for column in columns:

            print(
                f"    {column.get('expression', column.get('name', 'unknown'))}"
                f" [{column.get('type', 'unknown')}]"
            )


def print_join_side(side):
    """
    Print build/probe input information.
    """

    if not isinstance(side, dict):
        print("  unavailable")
        return

    operator_id = side.get("operator_id")
    operator = side.get("operator")
    table = side.get("table")

    cardinality = side.get("cardinality", {})

    print(
        f"  operator: {operator} "
        f"[operator_id={operator_id}]"
    )

    if table is not None:

        print(f"  table: {table}")

    print(
        "  cardinality: "
        f"estimated={format_number(cardinality.get('estimated'))}, "
        f"exact={format_number(cardinality.get('exact'))}"
    )

    # --------------------------------------------------------
    # Key columns
    # --------------------------------------------------------

    key_columns = side.get("key_columns", [])

    print()

    print("  KEY COLUMNS:")

    if not key_columns:

        print("    None")

    else:

        for column in key_columns:

            print(
                f"    {column.get('expression', column.get('name', 'unknown'))}"
                f" [{column.get('type', 'unknown')}]"
                f" size={format_number(column.get('size'))} bytes"
            )

    print(
        f"  KEY SIZE: "
        f"{format_number(side.get('key_size'))} bytes"
    )

    # --------------------------------------------------------
    # Data columns
    # --------------------------------------------------------

    data_columns = side.get("data_columns", [])

    print()

    print("  DATA COLUMNS:")

    if not data_columns:

        print("    None")

    else:

        for column in data_columns:

            print(
                f"    {column.get('expression', column.get('name', 'unknown'))}"
                f" [{column.get('type', 'unknown')}]"
                f" size={format_number(column.get('size'))} bytes"
            )

    print(
        f"  DATA SIZE: "
        f"{format_number(side.get('data_size'))} bytes"
    )

# ============================================================
# IU metadata
# ============================================================


def extract_iu_metadata(query_plan):
    """
    Build a map from Umbra's internal IU names to their
    expression and type.

    Example:

        {
            "l_quantity": {
                "expression": "l_quantity",
                "type": "numeric(12,2)"
            },

            "sum(l_quantity)": {
                "expression": "sum(l_quantity)",
                "type": "bignumeric(38,2)"
            }
        }
    """

    metadata = {}

    def walk(node):

        if not isinstance(node, dict):
            return

        attrs = node.get("_attrs", {})

        system = parse_system_representation(attrs.get("system_representation"))

        if isinstance(system, dict):

            # ------------------------------------------------
            # Umbra's "ius" array
            # ------------------------------------------------

            for iu_info in system.get("ius", []):

                if not isinstance(iu_info, dict):
                    continue

                iu_name = iu_info.get("iu")

                type_info = iu_info.get("type")

                if iu_name:

                    metadata[iu_name] = {
                        "expression": iu_name,
                        "type": format_type(type_info),
                        "type_info": type_info,
                    }

        for child in node.get("_children", []):

            walk(child)

    walk(query_plan)

    return metadata


# ============================================================
# Resolve an IU
# ============================================================


def resolve_iu(iu, iu_metadata):
    """
    Resolve an Umbra IU name to human-readable expression/type.

    If Umbra gives us:

        sum()25

    and that IU is present in the metadata, we return its
    actual expression and type.

    Otherwise we fall back to the IU name itself.
    """

    if not iu:
        return {"expression": "unknown", "type": "unknown"}

    info = iu_metadata.get(iu)

    if info is None:

        return {"expression": iu, "type": "unknown"}

    return {
        "expression": info.get("expression", iu),
        "type": info.get("type", "unknown"),
    }


# ============================================================
# Collect operators
# ============================================================


def collect_operators(node, operators=None):

    if operators is None:
        operators = {}

    if not isinstance(node, dict):
        return operators

    attrs = node.get("_attrs", {})

    operator_id = attrs.get("operator_id")

    operator_name = node.get("_label", "Unknown")

    system = parse_system_representation(attrs.get("system_representation"))

    table_name = attrs.get("table_name")

    if operator_id is not None:

        operators[operator_id] = {
            "name": operator_name,
            "table": table_name,
            "attrs": attrs,
            "system": system,
        }

    for child in node.get("_children", []):

        collect_operators(child, operators)

    return operators


def expression_to_sql(expr, iu_metadata=None):
    """
    Recursively reconstruct an Umbra expression as SQL-ish text.
    """

    if not isinstance(expr, dict):
        return str(expr)

    expression = expr.get("expression")

    # --------------------------------------------------------
    # IU reference
    # --------------------------------------------------------

    if expression == "iuref":

        iu = expr.get("iu")

        if iu_metadata and iu in iu_metadata:

            return iu_metadata[iu].get("expression", iu)

        return iu or "unknown"

    # --------------------------------------------------------
    # Constant
    # --------------------------------------------------------

    if expression == "const":

        value = expr.get("value", {})

        if isinstance(value, dict):

            value = value.get("value", value)

        if isinstance(value, str):

            return f"'{value}'"

        return str(value)

    # --------------------------------------------------------
    # Binary operators
    # --------------------------------------------------------

    binary_ops = {
        "add": "+",
        "sub": "-",
        "mul": "*",
        "div": "/",
        "mod": "%",
        "eq": "=",
        "neq": "<>",
        "lt": "<",
        "lte": "<=",
        "gt": ">",
        "gte": ">=",
        "and": "AND",
        "or": "OR",
    }

    if expression in binary_ops:

        left = expression_to_sql(expr.get("left"), iu_metadata)

        right = expression_to_sql(expr.get("right"), iu_metadata)

        op = binary_ops[expression]

        return f"({left} {op} {right})"

    # --------------------------------------------------------
    # Unary operators
    # --------------------------------------------------------

    unary_ops = {"neg": "-", "not": "NOT "}

    if expression in unary_ops:

        child = expression_to_sql(expr.get("input"), iu_metadata)

        return f"{unary_ops[expression]}" f"({child})"

    # --------------------------------------------------------
    # Cast
    # --------------------------------------------------------

    if expression == "cast":

        child = expression_to_sql(expr.get("input"), iu_metadata)

        type_info = expr.get("type", {})

        type_name = format_type(type_info)

        return f"CAST({child} AS {type_name})"

    # --------------------------------------------------------
    # Function-like expressions
    # --------------------------------------------------------

    if expression in ("isnull", "isnotnull", "lower", "upper", "abs"):

        child = expression_to_sql(expr.get("input"), iu_metadata)

        return f"{expression.upper()}" f"({child})"

    # --------------------------------------------------------
    # Fallback
    # --------------------------------------------------------

    # Some Umbra expressions have a nested "input".
    if "input" in expr:

        return expression_to_sql(expr["input"], iu_metadata)

    return expr.get("iu", expression or "unknown")


def build_expression_map(system):
    """
    Build:

        expression_id -> expression node

    from Umbra's expression/IU metadata.
    """

    expressions = {}

    if not isinstance(system, dict):
        return expressions

    def walk(expr):

        if not isinstance(expr, dict):
            return

        expr_id = expr.get("id")

        if expr_id is not None:
            expressions[expr_id] = expr

        for key in ("left", "right", "input"):

            child = expr.get(key)

            if isinstance(child, dict):
                walk(child)

    # Umbra puts expressions inside the "values"
    # of operators such as GroupBy.
    for value in system.get("values", []):

        walk(value)

    return expressions


# ============================================================
# Find pipelines
# ============================================================


def find_pipelines(node):

    if not isinstance(node, dict):
        return []

    attrs = node.get("_attrs", {})

    system = parse_system_representation(attrs.get("system_representation"))

    if isinstance(system, dict):

        pipelines = system.get("analyzePlanPipelines")

        if pipelines:
            return pipelines

    for child in node.get("_children", []):

        pipelines = find_pipelines(child)

        if pipelines:
            return pipelines

    return []


# ============================================================
# Extract TableScan information
# ============================================================


def extract_table_scan_info(node):

    if not isinstance(node, dict):
        return None

    if node.get("_label") != "TableScan":
        return None

    attrs = node.get("_attrs", {})

    system = parse_system_representation(attrs.get("system_representation"))

    if not isinstance(system, dict):
        return None

    attributes = system.get("attributes", [])

    columns = []

    for attr in attributes:

        if isinstance(attr, dict):

            name = attr.get("name")

            if name:
                columns.append(name)

    return {
        "table": system.get("tablename", attrs.get("table_name")),
        "table_size": system.get("tableSize", attrs.get("table_size")),
        "columns": columns,
        "cardinality": system.get("cardinality", attrs.get("exact_cardinality")),
        "estimated_cardinality": attrs.get("estimated_cardinality"),
        "exact_cardinality": attrs.get("exact_cardinality"),
        "ius": system.get("_ius", []),
    }


# ============================================================
# GroupBy materialization
# ============================================================


def extract_groupby_materialization(node, iu_metadata):

    if not isinstance(node, dict):
        return None

    if node.get("_label") != "GroupBy":
        return None

    attrs = node.get("_attrs", {})

    system = parse_system_representation(attrs.get("system_representation"))

    if not isinstance(system, dict):
        return None

    # --------------------------------------------------------
    # Build expression map
    # --------------------------------------------------------

    expression_map = build_expression_map(system)

    # --------------------------------------------------------
    # Group keys
    # --------------------------------------------------------

    keys = []

    for key in system.get("key", []):

        if not isinstance(key, dict):
            continue

        iu = key.get("iu")

        if iu:

            resolved = resolve_iu(iu, iu_metadata)

            keys.append(
                {"expression": resolved["expression"], "type": resolved["type"]}
            )

    # --------------------------------------------------------
    # Aggregate state
    # --------------------------------------------------------

    aggregates = []

    for aggregate in system.get("aggregates", []):

        if not isinstance(aggregate, dict):
            continue

        op = aggregate.get("op")

        iu = aggregate.get("iu")

        arg_index = aggregate.get("arg")

        # ----------------------------------------------------
        # Resolve actual aggregate argument
        # ----------------------------------------------------

        argument = None

        values = system.get("values", [])

        if (
            arg_index is not None
            and isinstance(arg_index, int)
            and arg_index < len(values)
        ):

            argument = values[arg_index]

        # ----------------------------------------------------
        # Reconstruct expression
        # ----------------------------------------------------

        if argument is not None:

            expression = expression_to_sql(argument, iu_metadata)

        else:

            resolved = resolve_iu(iu, iu_metadata)

            expression = resolved["expression"]

        # ----------------------------------------------------
        # Aggregate SQL expression
        # ----------------------------------------------------

        if op == "countstar":

            aggregate_expression = "count(*)"

        else:

            aggregate_expression = f"{op}({expression})"

        # ----------------------------------------------------
        # Type
        # ----------------------------------------------------

        resolved = resolve_iu(iu, iu_metadata)

        aggregates.append(
            {
                "operation": op,
                "iu": iu,
                "expression": aggregate_expression,
                "type": resolved["type"],
            }
        )

    return {
        "type": "aggregation",
        "keys": keys,
        "aggregates": aggregates,
        "estimated_cardinality": attrs.get("estimated_cardinality"),
        "exact_cardinality": attrs.get("exact_cardinality"),
    }


# ============================================================
# Sort materialization
# ============================================================


def extract_sort_materialization(node, iu_metadata):

    if not isinstance(node, dict):
        return None

    if node.get("_label") != "Sort":
        return None

    attrs = node.get("_attrs", {})

    system = parse_system_representation(attrs.get("system_representation"))

    if not isinstance(system, dict):
        return None

    # --------------------------------------------------------
    # All output IUs
    # --------------------------------------------------------

    columns = []

    for iu in system.get("_ius", []):

        columns.append(resolve_iu(iu, iu_metadata))

    # --------------------------------------------------------
    # Sort keys
    # --------------------------------------------------------

    order_columns = []

    for order in system.get("order", []):

        if not isinstance(order, dict):
            continue

        value = order.get("value", {})

        if not isinstance(value, dict):
            continue

        iu = value.get("iu")

        if iu:

            order_columns.append(resolve_iu(iu, iu_metadata))

    return {
        "type": "sort",
        "columns": columns,
        "order_columns": order_columns,
        "estimated_cardinality": attrs.get("estimated_cardinality"),
        "exact_cardinality": attrs.get("exact_cardinality"),
    }


def extract_output_columns(node, iu_metadata=None):
    """
    Extract the columns actually emitted by an operator.

    Result:
        Use system["output"] because Result has a final SQL projection.

    Other operators:
        Use system["_ius"], which represents the IUs emitted by
        that physical operator.
    """

    if not isinstance(node, dict):
        return []

    attrs = node.get("_attrs", {})

    system = parse_system_representation(attrs.get("system_representation"))

    if not isinstance(system, dict):
        return []

    operator = node.get("_label")

    # ========================================================
    # Result
    # ========================================================

    if operator == "Result":

        columns = []

        for output in system.get("output", []):

            if not isinstance(output, dict):
                continue

            name = output.get("name")

            expression = output.get("iu")

            if name is None:
                name = "unknown"

            if isinstance(expression, dict):

                expression_sql = expression_to_sql(expression, iu_metadata)

                type_name = expression.get("_type", "unknown")

            else:

                expression_sql = str(expression)

                type_name = "unknown"

            columns.append(
                {
                    "name": name,
                    "expression": expression_sql,
                    "type": type_name,
                }
            )

        return columns

    # ========================================================
    # Other operators
    # ========================================================

    columns = []

    for iu in system.get("_ius", []):

        resolved = resolve_iu(iu, iu_metadata)

        columns.append(
            {
                "name": iu,
                "expression": resolved["expression"],
                "type": resolved["type"],
            }
        )

    return columns


def extract_join_condition(join_node, iu_metadata):
    """
    Extract all comparison predicates from an Umbra Join condition.

    Handles conditions such as:

        a = b

    and:

        (a = b) AND (c = d)

    Returns:

        {
            "operator": "AND",
            "conditions": [
                {
                    "operator": "=",
                    "left": {...},
                    "right": {...}
                },
                ...
            ]
        }

    """

    if not isinstance(join_node, dict):
        return None

    attrs = join_node.get("_attrs", {})

    system = parse_system_representation(attrs.get("system_representation"))

    if not isinstance(system, dict):
        return None

    condition = system.get("condition")

    if not isinstance(condition, dict):
        return None

    # --------------------------------------------------------
    # Recursively extract comparison predicates.
    # --------------------------------------------------------

    def extract_predicates(expr):

        if not isinstance(expr, dict):
            return []

        expression = expr.get("expression")

        # ----------------------------------------------------
        # Simple comparison
        # ----------------------------------------------------

        if expression == "compare":

            left = expr.get("left")
            right = expr.get("right")

            if not isinstance(left, dict):
                return []

            if not isinstance(right, dict):
                return []

            left_iu = left.get("iu")
            right_iu = right.get("iu")

            if not left_iu or not right_iu:
                return []

            left_resolved = resolve_iu(left_iu, iu_metadata)

            right_resolved = resolve_iu(right_iu, iu_metadata)

            return [
                {
                    "operator": expr.get("direction", "unknown"),
                    "left": {
                        "iu": left_iu,
                        "expression": left_resolved["expression"],
                        "type": left_resolved["type"],
                    },
                    "right": {
                        "iu": right_iu,
                        "expression": right_resolved["expression"],
                        "type": right_resolved["type"],
                    },
                }
            ]

        # ----------------------------------------------------
        # AND
        # ----------------------------------------------------

        if expression == "and":

            predicates = []

            inputs = expr.get("input", [])

            for child in inputs:

                predicates.extend(extract_predicates(child))

            return predicates

        return []

    predicates = extract_predicates(condition)

    if not predicates:
        return None

    return {"conditions": predicates}


def extract_hash_join_keys(condition, build, probe, iu_metadata):
    """
    Extract equality predicates where one side belongs to the
    build input and the other side belongs to the probe input.

    This prevents predicates such as:

        ps_supplycost = min(ps_supplycost)

    from being incorrectly classified as hash join keys.
    """

    if not isinstance(condition, dict):
        return []

    if not isinstance(build, dict):
        return []

    if not isinstance(probe, dict):
        return []

    build_ius = get_child_output_ius(build, iu_metadata)
    probe_ius = get_child_output_ius(probe, iu_metadata)

    keys = []

    for predicate in condition.get("conditions", []):

        if not isinstance(predicate, dict):
            continue

        # ----------------------------------------------------
        # Only equality predicates can be hash keys
        # ----------------------------------------------------

        if predicate.get("operator") != "=":
            continue

        left = predicate.get("left")
        right = predicate.get("right")

        if not isinstance(left, dict):
            continue

        if not isinstance(right, dict):
            continue

        left_iu = left.get("iu")
        right_iu = right.get("iu")

        if not left_iu or not right_iu:
            continue

        # ----------------------------------------------------
        # Determine which input each side belongs to
        # ----------------------------------------------------

        left_is_build = left_iu in build_ius
        left_is_probe = left_iu in probe_ius

        right_is_build = right_iu in build_ius
        right_is_probe = right_iu in probe_ius

        # ----------------------------------------------------
        # Valid hash key:
        #
        #   build = probe
        #
        # Either orientation is allowed.
        # ----------------------------------------------------

        if left_is_build and right_is_probe:

            keys.append(
                {
                    "build": left,
                    "probe": right,
                }
            )

        elif left_is_probe and right_is_build:

            keys.append(
                {
                    "build": right,
                    "probe": left,
                }
            )

    return keys

def get_join_key_ius(hash_keys):
    """
    Return the IUs used as hash keys on the build and probe sides.
    """

    build_key_ius = set()
    probe_key_ius = set()

    for key in hash_keys:

        build = key.get("build", {})
        probe = key.get("probe", {})

        build_iu = build.get("iu")
        probe_iu = probe.get("iu")

        if build_iu:
            build_key_ius.add(build_iu)

        if probe_iu:
            probe_key_ius.add(probe_iu)

    return build_key_ius, probe_key_ius


def print_join_condition(condition, indent):

    prefix = "  " * indent

    if not condition:
        return

    predicates = condition.get("conditions", [])

    if not predicates:
        return

    print(prefix + "join conditions:")

    for predicate in predicates:

        left = predicate["left"]
        right = predicate["right"]
        operator = predicate["operator"]

        print(
            prefix
            + "  "
            + left["expression"]
            + " "
            + operator
            + " "
            + right["expression"]
        )

        print(prefix + "    left: " + left["iu"] + ", type=" + left["type"])

        print(prefix + "    right: " + right["iu"] + ", type=" + right["type"])


def collect_join_info(join, iu_metadata):
    """
    Extract the structural information for a Join.

    This does NOT yet calculate byte sizes or determine the
    physical hash-build side. It simply tells us:

        - join condition
        - left child
        - right child
        - input cardinalities
        - input columns
        - output cardinality
        - output columns
    """

    if not isinstance(join, dict):
        return None

    if join.get("_label") != "Join":
        return None

    attrs = join.get("_attrs", {})

    operator_id = attrs.get("operator_id")

    children = join.get("_children", [])

    if len(children) != 2:
        return {
            "operator_id": operator_id,
            "error": f"Expected 2 children, found {len(children)}",
        }

    left = children[0]
    right = children[1]

    # --------------------------------------------------------
    # Join condition
    # --------------------------------------------------------

    condition = extract_join_condition(join, iu_metadata)
    

    # --------------------------------------------------------
    # Child information
    # --------------------------------------------------------

    def child_info(node):

        child_attrs = node.get("_attrs", {})

        child_operator_id = child_attrs.get("operator_id")
        child_operator = node.get("_label")

        table = child_attrs.get("table_name")

        cardinality = {
            "estimated": child_attrs.get("estimated_cardinality"),
            "exact": child_attrs.get("exact_cardinality"),
        }

        columns = extract_output_columns(node, iu_metadata)

        return {
            "operator_id": child_operator_id,
            "operator": child_operator,
            "table": table,
            "cardinality": cardinality,
            "columns": columns,
        }

    left_info = child_info(left)
    right_info = child_info(right)

    # --------------------------------------------------------
    # Determine build (R) and probe (S) sides
    # --------------------------------------------------------

    left_exact = left_info["cardinality"]["exact"]
    right_exact = right_info["cardinality"]["exact"]

    build = None
    probe = None

    if left_exact is not None and right_exact is not None:

        if left_exact <= right_exact:
            build = left_info
            probe = right_info
        else:
            build = right_info
            probe = left_info

    hash_keys = extract_hash_join_keys(condition, build, probe, iu_metadata)

    # --------------------------------------------------------
    # Join output
    # --------------------------------------------------------

    output_columns = extract_output_columns(join, iu_metadata)

    return {
        "operator_id": operator_id,
        "condition": condition,

        "left": left_info,
        "right": right_info,

        "build": build,
        "probe": probe,

        "hash_keys": hash_keys,

        "output": {
            "cardinality": {
                "estimated": attrs.get("estimated_cardinality"),
                "exact": attrs.get("exact_cardinality"),
            },
            "columns": output_columns,
        },
    }


def get_child_output_ius(node, iu_metadata):
    """
    Return the internal IU identifiers emitted by an operator.

    We first inspect system["_ius"]. If that is unavailable,
    fall back to the operator's output columns and map their
    resolved expressions back to IU metadata.
    """

    if not isinstance(node, dict):
        return set()

    attrs = node.get("_attrs", {})

    system = parse_system_representation(
        attrs.get("system_representation")
    )

    if not isinstance(system, dict):
        return set()

    # print()
    # print("DEBUG OPERATOR:", node.get("_label"))
    # print("DEBUG OPERATOR ID:", attrs.get("operator_id"))
    # print("DEBUG SYSTEM _ius:", system.get("_ius"))
    # print("DEBUG SYSTEM KEYS:", list(system.keys()))


    # --------------------------------------------------------
    # Direct IU list
    # --------------------------------------------------------

    ius = system.get("_ius", [])


    if isinstance(ius, list) and ius:
        return {
            iu
            for iu in ius
            if isinstance(iu, str)
        }

    # --------------------------------------------------------
    # Fallback
    #
    # Use the operator's output columns.
    # --------------------------------------------------------

    columns = extract_output_columns(node, iu_metadata)

    result = set()

    for column in columns:

        name = column.get("name")

        expression = column.get("expression")

        if name:
            result.add(name)

        if expression:
            result.add(expression)

    return result


def print_output_columns(columns, indent):

    prefix = "  " * indent

    if not columns:
        return

    print(prefix + "output columns:")

    for column in columns:

        name = column.get("name", "unknown")
        expression = column.get("expression", "unknown")
        type_name = column.get("type", "unknown")

        print(prefix + "  " + name)

        if expression != name:
            print(prefix + "    expression: " + expression)

        print(prefix + "    type: " + type_name)


def debug_all_system_representations(node):

    if not isinstance(node, dict):
        return

    attrs = node.get("_attrs", {})

    operator_id = attrs.get("operator_id")
    operator = node.get("_label")

    if operator_id is not None:

        system = parse_system_representation(attrs.get("system_representation"))

        print()
        print("=" * 100)
        print(f"{operator} [operator_id={operator_id}]")
        print("=" * 100)

        if isinstance(system, dict):

            print("keys:")
            print(list(system.keys()))

            print()

            for key, value in system.items():

                if key in (
                    "_ius",
                    "ius",
                    "values",
                    "key",
                    "aggregates",
                    "attributes",
                    "output",
                    "outputs",
                    "condition",
                ):

                    print(f"{key}:")
                    print(json.dumps(value, indent=2))

        else:

            print("No system representation")

    for child in node.get("_children", []):
        debug_all_system_representations(child)


def get_table_name(node):
    """
    Return the table name for a TableScan node.
    """
    if not isinstance(node, dict):
        return None

    if node.get("_label") != "TableScan":
        return None

    attrs = node.get("_attrs", {})

    return attrs.get("table_name")


def get_cardinality(node):
    attrs = node.get("_attrs", {})

    return {
        "estimated": attrs.get("estimated_cardinality"),
        "exact": attrs.get("exact_cardinality"),
    }


def get_operator_info(node, iu_metadata):
    """
    Extract the information needed to describe what an operator
    receives and emits.

    Returns:
        {
            "operator_id": ...,
            "operator": ...,
            "table": ...,
            "cardinality": {
                "estimated": ...,
                "exact": ...
            },
            "output_columns": [...]
        }
    """

    if not isinstance(node, dict):
        return None

    attrs = node.get("_attrs", {})

    return {
        "operator_id": attrs.get("operator_id"),
        "operator": node.get("_label"),
        "table": attrs.get("table_name"),
        "cardinality": get_cardinality(node),
        "output_columns": extract_output_columns(node, iu_metadata),
    }

def extract_join_inputs(join_node, iu_metadata):
    """
    Extract the two direct inputs of a Join.

    Important:
        We deliberately use the direct children of the Join.
        We do NOT recursively search for tables here.

    This lets us answer:

        What does this Join actually receive?

    rather than:

        What tables exist somewhere underneath this Join?
    """

    if not isinstance(join_node, dict):
        return None

    children = join_node.get("_children", [])

    if len(children) < 2:
        return None

    left = children[0]
    right = children[1]

    return {
        "left": get_operator_info(left, iu_metadata),
        "right": get_operator_info(right, iu_metadata),
    }


# ============================================================
# Materialization dispatcher
# ============================================================


def extract_materialization(node, iu_metadata):

    operator = node.get("_label")

    if operator == "GroupBy":

        return extract_groupby_materialization(node, iu_metadata)

    if operator == "Sort":

        return extract_sort_materialization(node, iu_metadata)

    return None


def collect_tables(node):
    """
    Recursively collect all base tables below a plan node.
    """

    if not isinstance(node, dict):
        return []

    table = get_table_name(node)

    if table:
        return [table]

    tables = []

    for child in node.get("_children", []):

        tables.extend(collect_tables(child))

    # Remove duplicates while preserving order
    return list(dict.fromkeys(tables))


def build_pipeline_map(pipelines):
    """
    Build two mappings from Umbra's analyzePlanPipelines:

        operator_to_pipelines:
            operator_id -> [pipeline_id, ...]

        pipeline_map:
            pipeline_id -> pipeline metadata

    The input is the list returned by find_pipelines().
    """

    operator_to_pipelines = {}
    pipeline_map = {}

    if not isinstance(pipelines, list):
        return {}, {}

    for pipeline in pipelines:

        if not isinstance(pipeline, dict):
            continue

        pipeline_id = pipeline.get("pipelineId")

        if pipeline_id is None:
            continue

        # pipeline_id -> complete pipeline information
        pipeline_map[pipeline_id] = pipeline

        # operator_id -> pipeline IDs
        for operator_id in pipeline.get("operators", []):

            operator_to_pipelines.setdefault(operator_id, []).append(pipeline_id)

    return operator_to_pipelines, pipeline_map


# ============================================================
# Collect joins
# ============================================================


def collect_joins(node, joins=None):

    if joins is None:
        joins = []

    if not isinstance(node, dict):
        return joins

    if node.get("_label") == "Join":
        joins.append(node)

    for child in node.get("_children", []):
        collect_joins(child, joins)

    return joins


# ============================================================
# Collect materializations
# ============================================================


def collect_materializations(node, iu_metadata, materializations=None):

    if materializations is None:
        materializations = {}

    if not isinstance(node, dict):
        return materializations

    attrs = node.get("_attrs", {})

    operator_id = attrs.get("operator_id")

    materialization = extract_materialization(node, iu_metadata)

    if operator_id is not None and materialization is not None:

        materializations[operator_id] = materialization

    for child in node.get("_children", []):

        collect_materializations(child, iu_metadata, materializations)

    return materializations


# ============================================================
# Print pipeline marker
# ============================================================


def print_pipeline_marker(pipeline, indent):

    prefix = "  " * indent

    print(prefix + f"├─ Pipeline " + f"{pipeline['pipelineId']}")

    print(
        prefix
        + f"│  duration="
        + f"{pipeline['duration']}, "
        + f"parallelism="
        + f"{pipeline['parallelism']}"
    )


# ============================================================
# Print resolved expression
# ============================================================


def print_resolved_expression(item, indent):

    prefix = "  " * indent

    expression = item.get("expression", "unknown")

    type_name = item.get("type", "unknown")

    print(prefix + expression)

    print(prefix + f"  type: {type_name}")


# ============================================================
# Print materialization
# ============================================================


def print_materialization(materialization, indent):

    prefix = "  " * indent

    materialization_type = materialization.get("type")

    print(prefix + "materialization: " + materialization_type.upper())

    # --------------------------------------------------------
    # Aggregation
    # --------------------------------------------------------

    if materialization_type == "aggregation":

        keys = materialization.get("keys", [])

        aggregates = materialization.get("aggregates", [])

        values = materialization.get("values", [])

        # --------------------------------------------
        # Group keys
        # --------------------------------------------

        if keys:

            print(prefix + "group keys:")

            for key in keys:

                print_resolved_expression(key, indent + 1)

        # --------------------------------------------
        # Aggregate state
        # --------------------------------------------

        if aggregates:

            print(prefix + "aggregate state:")

            for aggregate in aggregates:

                print_resolved_expression(aggregate, indent + 1)

        # --------------------------------------------
        # Input values
        # --------------------------------------------

        if values:

            print(prefix + "input values:")

            for value in values:

                print_resolved_expression(value, indent + 1)

    # --------------------------------------------------------
    # Sort
    # --------------------------------------------------------

    elif materialization_type == "sort":

        columns = materialization.get("columns", [])

        order_columns = materialization.get("order_columns", [])

        if columns:

            print(prefix + "materialized columns:")

            for column in columns:

                print_resolved_expression(column, indent + 1)

        if order_columns:

            print(prefix + "sort keys:")

            for column in order_columns:

                print_resolved_expression(column, indent + 1)


def print_join_inputs(join_node, iu_metadata, indent=0):

    prefix = "  " * indent

    join_attrs = join_node.get("_attrs", {})

    join_id = join_attrs.get("operator_id")

    print(prefix + "JOIN INPUTS:")

    inputs = extract_join_inputs(join_node, iu_metadata)

    if inputs is None:
        print(prefix + "  unable to determine two direct inputs")
        return

    for side in ("left", "right"):

        info = inputs[side]

        if info is None:
            continue

        print(prefix + f"  {side.upper()}:")

        print(
            prefix
            + f"    operator_id: {info['operator_id']}"
        )

        print(
            prefix
            + f"    operator: {info['operator']}"
        )

        if info.get("table") is not None:

            print(
                prefix
                + f"    table: {info['table']}"
            )

        cardinality = info.get("cardinality", {})

        print(
            prefix
            + "    cardinality: "
            + f"estimated={format_number(cardinality.get('estimated'))}, "
            + f"exact={format_number(cardinality.get('exact'))}"
        )

        columns = info.get("output_columns", [])

        if columns:

            print(prefix + "    output columns:")

            for column in columns:

                print(
                    prefix
                    + f"      {column.get('expression', column.get('name', 'unknown'))}"
                    + f" [{column.get('type', 'unknown')}]"
                )


# ============================================================
# Print plan tree
# ============================================================


def print_plan(
    node, operator_to_pipelines, pipeline_map, materializations, iu_metadata, indent=0
):

    if not isinstance(node, dict):
        return

    attrs = node.get("_attrs", {})

    operator = node.get("_label", "Unknown")

    operator_id = attrs.get("operator_id")

    estimated = attrs.get("estimated_cardinality")

    exact = attrs.get("exact_cardinality")

    table_name = attrs.get("table_name")

    table_size = attrs.get("table_size")

    prefix = "  " * indent

    # --------------------------------------------------------
    # Operator
    # --------------------------------------------------------

    line = f"{prefix}{operator}" f" [operator_id={operator_id}]"

    if table_name is not None:

        line += f" [table={table_name}]"

    print(line)

    # --------------------------------------------------------
    # Table size
    # --------------------------------------------------------

    if table_size is not None:

        print("  " * (indent + 1) + "table_size=" + format_number(table_size))

    # --------------------------------------------------------
    # Cardinality
    # --------------------------------------------------------

    if estimated is not None or exact is not None:

        print(
            "  " * (indent + 1)
            + "cardinality: "
            + f"estimated="
            + format_number(estimated)
            + ", exact="
            + format_number(exact)
        )

    # --------------------------------------------------------
    # Output columns
    # --------------------------------------------------------

    output_columns = extract_output_columns(node, iu_metadata)

    print_output_columns(output_columns, indent + 1)

    # --------------------------------------------------------
    # Join condition
    # --------------------------------------------------------

    if operator == "Join":
        condition = extract_join_condition(node, iu_metadata)
        if condition is not None:
            print_join_condition(condition, indent + 1)

    # --------------------------------------------------------
    # Materialization
    # --------------------------------------------------------

    materialization = materializations.get(operator_id)

    if materialization is not None:

        print_materialization(materialization, indent + 1)

    # --------------------------------------------------------
    # Pipelines
    # --------------------------------------------------------

    pipeline_ids = operator_to_pipelines.get(operator_id, [])

    for pipeline_id in pipeline_ids:

        pipeline = pipeline_map.get(pipeline_id)

        if pipeline is not None:

            print_pipeline_marker(pipeline, indent + 1)

    # --------------------------------------------------------
    # Children
    # --------------------------------------------------------

    for child in node.get("_children", []):

        print_plan(
            child,
            operator_to_pipelines,
            pipeline_map,
            materializations,
            iu_metadata,
            indent + 1,
        )


# ============================================================
# Print pipeline summary
# ============================================================


def print_pipeline_summary(pipelines, operator_map):

    print()
    print("PIPELINES:")
    print()

    for pipeline in pipelines:

        pipeline_id = pipeline.get("pipelineId")

        operator_ids = pipeline.get("operators", [])

        formatted = []

        for operator_id in operator_ids:

            operator = operator_map.get(operator_id)

            if operator is None:

                formatted.append(f"{operator_id}(unknown)")

            else:

                name = operator["name"]

                table = operator.get("table")

                if table:

                    formatted.append(f"{operator_id}" f"({name}:{table})")

                else:

                    formatted.append(f"{operator_id}" f"({name})")

        print(f"Pipeline {pipeline_id}")

        print("  operators=" + "[" + ", ".join(formatted) + "]")

        print(f"  duration=" f"{pipeline.get('duration')}")

        print(f"  start=" f"{pipeline.get('start')}")

        print(f"  stop=" f"{pipeline.get('stop')}")

        print(f"  parallelism=" f"{pipeline.get('parallelism')}")

        print()


def debug_join_conditions(node):

    if not isinstance(node, dict):
        return

    if node.get("_label") == "Join":

        attrs = node.get("_attrs", {})

        operator_id = attrs.get("operator_id")

        system = parse_system_representation(attrs.get("system_representation"))

        print()
        print("=" * 80)
        print(f"JOIN {operator_id}")
        print("=" * 80)

        if not isinstance(system, dict):
            print("No system representation")
        else:
            print("condition:")
            print(json.dumps(system.get("condition"), indent=2))

            print()
            print("keys:")
            print(list(system.keys()))

    for child in node.get("_children", []):
        debug_join_conditions(child)


def data_column_sizes(side):
    """
    Per-column byte sizes of one join input's data (payload) columns,
    as a JSON array in column order, e.g. "[4, 16, 8]".

    An empty payload gives "[]"; a column of unknown size gives null.
    """

    columns = side.get("data_columns") or []

    return json.dumps([column.get("size") for column in columns])


def join_result_to_csv_row(result, query_name):
    """
    Convert one analyze_join() result into a flat CSV row.

    Returns a dictionary whose keys correspond to the final CSV columns.
    """

    if not isinstance(result, dict):
        return None

    build = result.get("build") or {}
    probe = result.get("probe") or {}
    output = result.get("output") or {}

    build_cardinality = build.get("cardinality") or {}
    probe_cardinality = probe.get("cardinality") or {}
    output_cardinality = output.get("cardinality") or {}

    return {
        "Query": query_name,

        "Join": f"J{result.get('operator_id')}",

        "Join Type": result.get("join_type"),

        "Method": result.get("method"),

        "Build (R) No. of Tuples":
            build_cardinality.get("exact"),

        "Build (R) Key Size":
            build.get("key_size"),

        "Build (R) Data Size":
            data_column_sizes(build),

        "Probe (S) No. of Tuples":
            probe_cardinality.get("exact"),

        "Probe (S) Key Size":
            probe.get("key_size"),

        "Probe (S) Data Size":
            data_column_sizes(probe),

        "Join No. of Tuples":
            output_cardinality.get("exact"),
    }


def write_join_results_to_csv(rows, filename):
    """
    Write flattened join analysis results to CSV.
    """

    if not rows:
        print("No join results to write.")
        return

    columns = [
        "Query",
        "Join",
        "Join Type",
        "Method",
        "Build (R) No. of Tuples",
        "Build (R) Key Size",
        "Build (R) Data Size",
        "Probe (S) No. of Tuples",
        "Probe (S) Key Size",
        "Probe (S) Data Size",
        "Join No. of Tuples",
    ]

    output_df = pd.DataFrame(
        rows,
        columns=columns
    )

    output_df.to_csv(
        filename,
        index=False
    )

    print()
    print(f"Join results written to: {filename}")


# ============================================================
# Process queries
# ============================================================

join_csv_rows = []

# The per-query plan/join report is long; it goes to the report file
# instead of the terminal.
_report_file = open(_args.report, "w")
_report_redirect = contextlib.redirect_stdout(_report_file)
_report_redirect.__enter__()

for _, row in df.iterrows():
    plan = parse_json(row["plan"])

    if not plan:
        continue

    query_plan = plan.get("queryPlan")

    if not query_plan:
        continue

    # --------------------------------------------------------
    # Build metadata
    # --------------------------------------------------------

    iu_metadata = extract_iu_metadata(query_plan)

    operator_map = collect_operators(query_plan)

    pipelines = find_pipelines(query_plan)

    operator_to_pipelines, pipeline_map = build_pipeline_map(pipelines)

    materializations = collect_materializations(query_plan, iu_metadata)

    joins = collect_joins(query_plan)

    # --------------------------------------------------------
    # Header
    # --------------------------------------------------------

    print()
    print("=" * 100)

    print(f"DBMS  : {row['title']}")

    print(f"QUERY : {row['query']}")

    # --------------------------------------------------------
    # SQL
    # --------------------------------------------------------

    print()
    print("SQL:")
    print()

    print(plan.get("queryText", "").strip())

    # --------------------------------------------------------
    # Plan
    # --------------------------------------------------------

    print()
    print("PLAN:")
    print()

    print_plan(
        query_plan, operator_to_pipelines, pipeline_map, materializations, iu_metadata
    )

    # debug_all_system_representations(query_plan)

    # --------------------------------------------------------
    # Pipelines
    # --------------------------------------------------------

    print_pipeline_summary(pipelines, operator_map)

    # debug_join_conditions(query_plan)

    print()
    print("JOIN INFORMATION:")
    print()

    for join in joins:
        result = analyze_join(join, iu_metadata)

        if result is None:
            continue

        print_join_analysis(result)

        # --------------------------------------------------------
        # Add this join to CSV output
        # --------------------------------------------------------

        csv_row = join_result_to_csv_row(result, query_name=row["query"])

        if csv_row is not None:

            join_csv_rows.append(csv_row)


_report_redirect.__exit__(None, None, None)
_report_file.close()
print(f"Plan report written to: {_args.report}")

write_join_results_to_csv(join_csv_rows, _args.output)
