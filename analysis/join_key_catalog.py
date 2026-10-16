#!/usr/bin/env python3
"""
Static analysis of captured Umbra query plans: for every Join operator,
find its hash-join keys and reconstruct, for each side, a SQL query that
yields that key's values exactly as they reach the join.

The reconstruction mirrors the plan: a join side's whole subtree is
rendered back into SQL -- TableScans become FROM items with their own
pushed-down restrictions, inner Joins become join conditions, semi/anti
Joins become [NOT] EXISTS, GroupBy becomes a GROUP BY derived table,
Select becomes a WHERE filter, Map adds computed columns. The result
returns one row per tuple the subtree actually emits (duplicates
included), so its row count should match that subtree's root operator's
exact_cardinality in the plan.

Bloom-filter ("joinfilter") and zone-map ("minmax") restrictions that
Umbra pushed into a scan are skipped when the join that produced them is
itself inside the rendered subtree (the join already does the exact
filtering). They're only reconstructed -- as IN / BETWEEN subqueries
against that join's other side -- when the producing join sits *outside*
the subtree, which is exactly the case for a join's own direct inputs.

This is a companion to analysis.py. It only reads the already-captured
plan CSV -- no database connection is made here.

Can be run from any directory (defaults are relative to the repo):

    python analysis/join_key_catalog.py [--scale N | --input FILE] [--output FILE]

Reads:  test/umbra/tpchSf<N>.csv (--scale, default 1) or --input: the
        captured-plan CSV analysis.py also reads.
Writes: --output (default analysis/results/join_keys_<input>.csv, see
        naming.py), one row per hash-join key column reference.

The output catalog is consumed by extract_join_key_values.py, which
dedupes it by the reconstructed ExtractionSQL and runs each distinct
query against a live Umbra database.
"""
import argparse
import datetime
import json
import os
from decimal import Decimal

import pandas as pd

from naming import input_tag, output_path, resolve_input


# ============================================================
# Plan JSON helpers (minimal subset duplicated from analysis.py)
# ============================================================


def parse_json(value):
    if pd.isna(value) or not value:
        return None
    try:
        return json.loads(value)
    except (json.JSONDecodeError, TypeError):
        return None


def parse_system_representation(value):
    """Umbra's system_representation is JSON embedded inside the plan JSON
    and may therefore need to be decoded more than once."""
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


def node_system(node):
    system = parse_system_representation(node.get("_attrs", {}).get("system_representation"))
    return system if isinstance(system, dict) else {}


def get_cardinality(node):
    attrs = node.get("_attrs", {})
    return attrs.get("estimated_cardinality"), attrs.get("exact_cardinality")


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


def joins_in(node):
    return {id(join) for join in collect_joins(node)}


def get_output_ius(node):
    """IUs emitted by an operator, read directly from system["_ius"]."""
    if not isinstance(node, dict):
        return set()
    ius = node_system(node).get("_ius", [])
    if isinstance(ius, list):
        return {iu for iu in ius if isinstance(iu, str)}
    return set()


def extract_join_condition_ius(join_node):
    """Return [(operator, left_iu, right_iu), ...] for each AND-ed
    comparison predicate in the join condition."""
    condition = node_system(join_node).get("condition")
    if not isinstance(condition, dict):
        return []

    def walk(expr):
        if not isinstance(expr, dict):
            return []
        kind = expr.get("expression")
        if kind == "compare":
            left = expr.get("left")
            right = expr.get("right")
            if not isinstance(left, dict) or not isinstance(right, dict):
                return []
            left_iu = left.get("iu")
            right_iu = right.get("iu")
            if not left_iu or not right_iu:
                return []
            return [(expr.get("direction", "unknown"), left_iu, right_iu)]
        if kind == "and":
            predicates = []
            for child in expr.get("input", []):
                predicates.extend(walk(child))
            return predicates
        return []

    return walk(condition)


def extract_hash_join_key_ius(join_node, build_ius, probe_ius):
    """Equality predicates where one side belongs to the build input and
    the other to the probe input -- i.e. candidate hash-join keys."""
    keys = []
    for operator, left_iu, right_iu in extract_join_condition_ius(join_node):
        if operator != "=":
            continue
        left_is_build = left_iu in build_ius
        left_is_probe = left_iu in probe_ius
        right_is_build = right_iu in build_ius
        right_is_probe = right_iu in probe_ius
        if left_is_build and right_is_probe:
            keys.append((left_iu, right_iu))
        elif left_is_probe and right_is_build:
            keys.append((right_iu, left_iu))
    return keys


# ============================================================
# Translating Umbra expressions to SQL
# ============================================================

# Umbra represents DATE constants as Julian Day Numbers. 2440588 is the
# JDN for 1970-01-01 (Python's date epoch); verified against TPC-H Q1's
# "date '1998-12-01' - interval '90' day", which is stored as the
# constant 2451059 -> 2451059 - 2440588 = 10471 days after 1970-01-01
# = 1998-09-02, the correct folded value.
JULIAN_DAY_UNIX_EPOCH_OFFSET = 2440588

COMPARISON_OPERATORS = {"=", "<", "<=", ">", ">=", "<>", "!="}

ARITHMETIC_OPERATORS = {"add": "+", "sub": "-", "mul": "*", "div": "/"}

AGGREGATE_FUNCTIONS = {"sum", "avg", "min", "max", "count"}


class UnmodeledExpression(Exception):
    """Raised when part of an expression can't be safely reconstructed as
    SQL (an unsupported construct, or a reference to an IU that isn't
    available at that point of the rendered subtree)."""


def format_value_info(value_info):
    """Format a raw {"type": {...}, "value": ...} payload as a SQL
    literal. Shared by format_const() (which unwraps a "const" expression
    node first) and "in"'s "values" list (which already *is* this payload,
    with no surrounding "const" wrapper)."""
    if not isinstance(value_info, dict):
        raise UnmodeledExpression("value payload is not a dict")

    raw_value = value_info.get("value")
    type_info = value_info.get("type")
    type_name = type_info.get("type") if isinstance(type_info, dict) else None

    if type_name == "date":
        if not isinstance(raw_value, int):
            raise UnmodeledExpression("non-integer date constant")
        day = datetime.date(1970, 1, 1) + datetime.timedelta(
            days=raw_value - JULIAN_DAY_UNIX_EPOCH_OFFSET
        )
        return f"DATE '{day.isoformat()}'"

    if type_name in ("numeric", "decimal", "bignumeric"):
        if value_info.get("value2") not in (None, 0):
            # High word of a 128-bit value -- not needed for any constant
            # seen so far; don't silently mistranslate one that does.
            raise UnmodeledExpression("bignumeric constant with a non-zero high word")
        scale = type_info.get("scale") or 0
        return str(Decimal(raw_value).scaleb(-scale))

    if type_name in ("boolean", "bool"):
        return "true" if raw_value else "false"

    if type_name == "char1" and isinstance(raw_value, int):
        # Single-character constants are stored as their character code
        # (e.g. l_returnflag = 'R' is the value 82).
        raw_value = chr(raw_value)
        type_name = "char"

    if type_name in ("text", "varchar", "char", "string"):
        escaped = str(raw_value).replace("'", "''")
        return f"'{escaped}'"

    if type_name in ("integer", "bigint", "smallint", "tinyint"):
        return str(int(raw_value))

    raise UnmodeledExpression(f"unsupported const type: {type_name}")


def format_const(const_expr):
    value_info = const_expr.get("value")
    if not isinstance(value_info, dict):
        raise UnmodeledExpression("const without a value payload")
    return format_value_info(value_info)


def expr_to_sql(expr, columns):
    """Translate an Umbra expression tree into SQL, resolving "iuref"
    nodes via `columns` (IU -> SQL expression available at this point)."""
    if not isinstance(expr, dict):
        raise UnmodeledExpression("non-dict expression node")

    kind = expr.get("expression")

    if kind == "iuref":
        iu = expr.get("iu")
        sql = columns.get(iu)
        if sql is None:
            raise UnmodeledExpression(f"iuref {iu} not available here")
        return sql

    if kind == "const":
        return format_const(expr)

    if kind == "compare":
        operator = expr.get("direction")
        if operator not in COMPARISON_OPERATORS:
            raise UnmodeledExpression(f"unsupported compare direction: {operator}")
        left = expr_to_sql(expr.get("left"), columns)
        right = expr_to_sql(expr.get("right"), columns)
        return f"({left} {operator} {right})"

    if kind in ARITHMETIC_OPERATORS:
        left = expr_to_sql(expr.get("left"), columns)
        right = expr_to_sql(expr.get("right"), columns)
        return f"({left} {ARITHMETIC_OPERATORS[kind]} {right})"

    if kind in ("and", "or"):
        parts = [expr_to_sql(child, columns) for child in expr.get("input", [])]
        if not parts:
            raise UnmodeledExpression(f"{kind} with no operands")
        joiner = " AND " if kind == "and" else " OR "
        return "(" + joiner.join(parts) + ")"

    if kind == "not":
        child = expr_to_sql(expr.get("input"), columns)
        return f"NOT ({child})"

    if kind == "like":
        operands = expr.get("input", [])
        if len(operands) != 2:
            raise UnmodeledExpression("like without exactly 2 operands")
        left = expr_to_sql(operands[0], columns)
        right = expr_to_sql(operands[1], columns)
        return f"({left} LIKE {right})"

    if kind in ("contains", "startswith", "endswith"):
        operands = expr.get("input", [])
        if len(operands) != 2:
            raise UnmodeledExpression(f"{kind} without exactly 2 operands")
        left = expr_to_sql(operands[0], columns)
        pattern_source = operands[1]
        if not isinstance(pattern_source, dict) or pattern_source.get("expression") != "const":
            raise UnmodeledExpression(f"{kind} with a non-constant pattern")
        value_info = pattern_source.get("value")
        if not isinstance(value_info, dict) or not isinstance(value_info.get("value"), str):
            raise UnmodeledExpression(f"{kind} with a non-text pattern")
        text = value_info["value"].replace("'", "''")
        pattern = {"contains": f"%{text}%", "startswith": f"{text}%", "endswith": f"%{text}"}[kind]
        return f"({left} LIKE '{pattern}')"

    if kind == "in":
        operands = expr.get("input", [])
        if not operands:
            raise UnmodeledExpression("in without an input operand")
        targets = [expr_to_sql(operand, columns) for operand in operands]
        formatted_values = [format_value_info(value) for value in expr.get("values", [])]
        if not formatted_values or len(formatted_values) % len(targets):
            raise UnmodeledExpression("in with a value list that doesn't fit its inputs")
        if len(targets) == 1:
            return f"({targets[0]} IN ({', '.join(formatted_values)}))"
        # Row-valued IN, e.g. (n1.n_name, n2.n_name) IN (('FRANCE', 'GERMANY'), ...):
        # "values" is the flattened list of tuples. Spelled out as OR of ANDs.
        width = len(targets)
        alternatives = [
            "(" + " AND ".join(f"{target} = {value}" for target, value in zip(targets, formatted_values[i:i + width])) + ")"
            for i in range(0, len(formatted_values), width)
        ]
        return "(" + " OR ".join(alternatives) + ")"

    if kind == "between":
        operands = expr.get("input", [])
        if len(operands) != 3:
            raise UnmodeledExpression("between without exactly 3 operands")
        value, lower, upper = (expr_to_sql(operand, columns) for operand in operands)
        return f"({value} BETWEEN {lower} AND {upper})"

    if kind == "substring":
        operands = expr.get("input", [])
        if len(operands) != 3:
            raise UnmodeledExpression("substring without exactly 3 operands")
        value, start, length = (expr_to_sql(operand, columns) for operand in operands)
        return f"SUBSTRING({value} FROM {start} FOR {length})"

    if kind == "cast":
        # Comparisons tolerate the implicit cast; reconstructing it
        # explicitly risks a target-type name mismatch with real SQL.
        return expr_to_sql(expr.get("input"), columns)

    raise UnmodeledExpression(f"unsupported expression kind: {kind}")


def restriction_to_sql(restriction, columns, columns_by_index):
    mode = restriction.get("mode")

    if mode == "expression":
        return expr_to_sql(restriction["value"], columns)

    column = columns_by_index.get(restriction.get("attribute"))
    if column is None:
        raise UnmodeledExpression(
            f"restriction references unknown attribute index {restriction.get('attribute')}"
        )

    if mode in COMPARISON_OPERATORS:
        value_sql = expr_to_sql(restriction["value"], columns)
        return f"({column} {mode} {value_sql})"

    if mode == "[]":
        lower_sql = expr_to_sql(restriction["value"], columns)
        upper_sql = expr_to_sql(restriction["upper"], columns)
        return f"({column} BETWEEN {lower_sql} AND {upper_sql})"

    raise UnmodeledExpression(f"unsupported restriction mode: {mode}")


def conjuncts(expr):
    if isinstance(expr, dict) and expr.get("expression") == "and":
        terms = []
        for child in expr.get("input", []):
            terms.extend(conjuncts(child))
        return terms
    return [expr]


def translate_conjuncts(expr, columns):
    """Translate an AND-tree term by term. Returns (sql_terms, complete):
    untranslatable terms are dropped and reported via complete=False."""
    terms, complete = [], True
    for term in conjuncts(expr):
        try:
            terms.append(expr_to_sql(term, columns))
        except UnmodeledExpression:
            complete = False
    return terms, complete


# ============================================================
# Pushed-down join filters (joinfilter / minmax artifacts)
# ============================================================


def collect_table_scans(node, scans=None):
    """Recursively find TableScan nodes under `node`."""
    if scans is None:
        scans = []
    if not isinstance(node, dict):
        return scans
    if node.get("_label") == "TableScan":
        scans.append({"operator_id": node.get("_attrs", {}).get("operator_id"), "system": node_system(node)})
    for child in node.get("_children", []):
        collect_table_scans(child, scans)
    return scans


def index_operators(query_plan):
    """Once per query: operator_id -> plan node, for every operator."""
    operators = {}

    def walk(node):
        if not isinstance(node, dict):
            return
        operators[node.get("_attrs", {}).get("operator_id")] = node
        for child in node.get("_children", []):
            walk(child)

    walk(query_plan)
    return operators


def contains_operator(node, operator_id):
    if not isinstance(node, dict):
        return False
    if node.get("_attrs", {}).get("operator_id") == operator_id:
        return True
    return any(contains_operator(child, operator_id) for child in node.get("_children", []))


def trace_to_scan_attribute(iu, node, operators):
    """Follow `iu` down through operators that merely pass it along or
    rename it (GroupBy keys / any() aggregates, Map, early execution,
    PipelineBreakerScan) to the TableScan column it comes from. Returns
    (scan_operator_id, attribute_index), or None if it's computed or
    ambiguous."""
    if not isinstance(node, dict):
        return None
    label = node.get("_label")
    system = node_system(node)
    children = node.get("_children", [])

    if label == "TableScan":
        for index, attribute in enumerate(system.get("attributes", [])):
            if isinstance(attribute, dict) and attribute.get("iu", attribute.get("name")) == iu:
                return node.get("_attrs", {}).get("operator_id"), index
        return None

    if label == "GroupBy":
        values = system.get("values", [])
        sources = [key.get("arg") for key in system.get("key", []) if key.get("iu") == iu]
        sources += [agg.get("arg") for agg in system.get("aggregates", [])
                    if agg.get("iu") == iu and agg.get("op") == "any"]
        if len(sources) != 1 or not isinstance(sources[0], int) or not 0 <= sources[0] < len(values):
            return None
        source = values[sources[0]]
        if source.get("expression") != "iuref" or len(children) != 1:
            return None
        return trace_to_scan_attribute(source.get("iu"), children[0], operators)

    if label == "Map":
        for value in system.get("values", []):
            if isinstance(value, dict) and value.get("iu") == iu:
                expression = value.get("exp")
                if not isinstance(expression, dict) or expression.get("expression") != "iuref":
                    return None
                iu = expression.get("iu")
                break

    if label == "CustomOperator":
        sources = [entry.get("key") for entry in (system.get("mapping") or {}).get("mapping", [])
                   if entry.get("value") == iu]
        if len(sources) != 1:
            return None
        iu = sources[0]

    if label == "PipelineBreakerScan":
        sources = [entry.get("originalIU") for entry in system.get("output", []) if entry.get("iu") == iu]
        if len(sources) != 1:
            return None
        return trace_to_scan_attribute(sources[0], operators.get(system.get("scannedOperator")), operators)

    hits = [hit for hit in (trace_to_scan_attribute(iu, child, operators) for child in children) if hit]
    return hits[0] if len(hits) == 1 else None


# ============================================================
# Rendering a plan subtree back into SQL
# ============================================================


class Rendered:
    """A plan subtree rendered as SQL.

    from_items: FROM-clause items ("lineitem AS t11", "(SELECT ...) AS g2")
    where:      predicates over those items (all ANDed)
    columns:    IU -> SQL expression, for every IU this subtree outputs
                that could be translated
    origins:    IU -> (table, column) for IUs that are a plain base-table
                column (not computed)
    incomplete: True if some filter or join condition couldn't be
                translated and was dropped, so the result is a superset of
                the tuples the subtree really emits
    """

    def __init__(self, from_items, where, columns, origins, incomplete=False):
        self.from_items = from_items
        self.where = where
        self.columns = columns
        self.origins = origins
        self.incomplete = incomplete

    def select(self, expression, alias="keycol"):
        return self.select_many([(expression, alias)])

    def select_many(self, expressions):
        """SELECT several (expression, alias) pairs from the same rows."""
        items = ", ".join(f"{expression} AS {alias}" for expression, alias in expressions)
        sql = f"SELECT {items} FROM {', '.join(self.from_items)}"
        if self.where:
            sql += " WHERE " + " AND ".join(self.where)
        return sql


def alias_for(prefix, node):
    operator_id = node.get("_attrs", {}).get("operator_id")
    return f"{prefix}{operator_id if operator_id is not None else id(node)}"


def pushed_filter_sql(restriction, mode, operator_id, column, operators, scope, expanding):
    """Reconstruct a scan's joinfilter/minmax restriction.

    The restriction's "op" names the join that produced it. Returns
    (predicate_sql_or_None, incomplete). If that join is inside the
    subtree being rendered (`scope`), the join itself already applies the
    exact match, so the pre-filter is skipped as redundant. Otherwise it's
    rendered as a subquery over the join's other side -- a joinfilter
    (Bloom filter) as exact IN membership, a minmax (zone-map prune) as
    only the other side's [min, max] range, matching how weak Umbra's own
    pre-filter really was. `expanding` holds joins whose other side is
    already being rendered for this purpose higher up, so two scans whose
    filters point at each other can't recurse forever.
    """
    join = operators.get(restriction.get("op"))
    if column is None or join is None or join.get("_label") != "Join":
        return None, True
    if id(join) in scope:
        return None, False
    if id(join) in expanding:
        return None, True

    children = join.get("_children", [])
    if len(children) != 2:
        return None, True
    own_index = 0 if contains_operator(children[0], operator_id) else 1
    own_node, sibling_node = children[own_index], children[1 - own_index]
    own_ius, sibling_ius = get_output_ius(own_node), get_output_ius(sibling_node)

    pairs = []
    for operator, left_iu, right_iu in extract_join_condition_ius(join):
        if operator != "=":
            continue
        if left_iu in own_ius and right_iu in sibling_ius:
            pairs.append((left_iu, right_iu))
        elif right_iu in own_ius and left_iu in sibling_ius:
            pairs.append((right_iu, left_iu))
    target = (operator_id, restriction.get("attribute"))
    matching = [pair for pair in pairs if trace_to_scan_attribute(pair[0], own_node, operators) == target]
    if not matching and len(pairs) == 1:
        # The key reached this column only through join equivalences
        # (e.g. pushed past a lower join on the same key) -- with a single
        # key pair there's no doubt which one it was.
        matching = pairs
    if len(matching) != 1:
        return None, True
    sibling_iu = matching[0][1]

    jointype = node_system(join).get("type") or "inner"
    keep_index = 0 if jointype.startswith("left") else 1
    polarity = "not_in" if jointype.endswith("anti") and own_index == keep_index else "in"

    sibling = render(sibling_node, operators, joins_in(sibling_node), expanding | {id(join)})
    if sibling is None or sibling_iu not in sibling.columns:
        return None, True
    inner = sibling.select(sibling.columns[sibling_iu], alias="v")

    if mode == "joinfilter":
        operator = "IN" if polarity == "in" else "NOT IN"
        return f"({column} {operator} ({inner}))", sibling.incomplete

    if polarity != "in":
        return None, True
    return (
        f"({column} BETWEEN (SELECT MIN(v) FROM ({inner}) AS s) "
        f"AND (SELECT MAX(v) FROM ({inner}) AS s))"
    ), sibling.incomplete


def render_table_scan(node, operators, scope, expanding):
    system = node_system(node)
    attrs = node.get("_attrs", {})
    operator_id = attrs.get("operator_id")
    table = system.get("tablename", attrs.get("table_name"))
    alias = alias_for("t", node)

    columns, origins, columns_by_index = {}, {}, {}
    for index, attribute in enumerate(system.get("attributes", [])):
        if not isinstance(attribute, dict) or not attribute.get("name"):
            continue
        name = attribute["name"]
        iu = attribute.get("iu", name)
        columns[iu] = f"{alias}.{name}"
        origins[iu] = (table, name)
        columns_by_index[index] = f"{alias}.{name}"

    where, incomplete = [], False
    for restriction in system.get("restrictions") or []:
        mode = restriction.get("mode")
        if mode in ("joinfilter", "minmax"):
            column = columns_by_index.get(restriction.get("attribute"))
            predicate, predicate_incomplete = pushed_filter_sql(
                restriction, mode, operator_id, column, operators, scope, expanding
            )
            if predicate:
                where.append(predicate)
            incomplete = incomplete or predicate_incomplete
            continue
        try:
            where.append(restriction_to_sql(restriction, columns, columns_by_index))
        except UnmodeledExpression:
            incomplete = True

    for residual in system.get("residuals") or []:
        try:
            where.append(expr_to_sql(residual, columns))
        except UnmodeledExpression:
            incomplete = True

    return Rendered([f"{table} AS {alias}"], where, columns, origins, incomplete)


def render_join(node, operators, scope, expanding):
    children = node.get("_children", [])
    if len(children) != 2:
        return None
    left = render(children[0], operators, scope, expanding)
    right = render(children[1], operators, scope, expanding)
    if left is None or right is None:
        return None

    system = node_system(node)
    jointype = system.get("type") or "inner"
    condition = system.get("condition")
    terms, complete = translate_conjuncts(condition, {**left.columns, **right.columns}) if condition else ([], True)
    if not terms:
        return None  # would degenerate into a cross product / unconditional (NOT) EXISTS
    incomplete = left.incomplete or right.incomplete or not complete

    if jointype == "inner":
        return Rendered(
            left.from_items + right.from_items,
            left.where + right.where + terms,
            {**left.columns, **right.columns},
            {**left.origins, **right.origins},
            incomplete,
        )

    if jointype in ("leftsemi", "leftanti", "rightsemi", "rightanti"):
        keep, other = (left, right) if jointype.startswith("left") else (right, left)
        anti = jointype.endswith("anti")
        if anti and not complete:
            # Dropping a term would make NOT EXISTS *stricter* -- a subset,
            # not a safe superset -- so don't render this at all.
            return None
        exists = f"EXISTS (SELECT 1 FROM {', '.join(other.from_items)} WHERE {' AND '.join(other.where + terms)})"
        return Rendered(
            keep.from_items,
            keep.where + [("NOT " if anti else "") + exists],
            keep.columns,
            keep.origins,
            incomplete,
        )

    return None


def render_group_by(node, operators, scope, expanding):
    children = node.get("_children", [])
    if len(children) != 1:
        return None
    child = render(children[0], operators, scope, expanding)
    if child is None:
        return None

    system = node_system(node)
    values = system.get("values", [])
    alias = alias_for("g", node)

    def value_sql(index):
        if not isinstance(index, int) or not 0 <= index < len(values):
            raise UnmodeledExpression(f"value index {index} out of range")
        return expr_to_sql(values[index], child.columns)

    select_items, group_exprs, columns, origins = [], [], {}, {}
    key_column_by_expression = {}

    for i, key in enumerate(system.get("key", [])):
        try:
            expression = value_sql(key.get("arg"))
        except UnmodeledExpression:
            return None  # can't group correctly without every key
        select_items.append(f"{expression} AS k{i}")
        group_exprs.append(expression)
        columns[key["iu"]] = f"{alias}.k{i}"
        key_column_by_expression.setdefault(expression, (f"{alias}.k{i}", key["iu"]))
        source = values[key["arg"]]
        if source.get("expression") == "iuref" and source.get("iu") in child.origins:
            origins[key["iu"]] = child.origins[source["iu"]]

    for i, aggregate in enumerate(system.get("aggregates", [])):
        op = aggregate.get("op")
        try:
            if op == "countstar":
                expression = "count(*)"
            elif op == "any":
                argument = value_sql(aggregate.get("arg"))
                if argument in key_column_by_expression:
                    # any() of a grouping column is just that group's key. Use
                    # the key column directly: exact, and it sidesteps an Umbra
                    # bug where min() of a grouping column returned 0 (Q20).
                    key_column, key_iu = key_column_by_expression[argument]
                    columns[aggregate["iu"]] = key_column
                    if key_iu in origins:
                        origins[aggregate["iu"]] = origins[key_iu]
                    continue
                # Otherwise "any" carries a value that's constant per group
                # (functionally dependent on the key), so min() picks the same one.
                expression = f"min({argument})"
            elif op in AGGREGATE_FUNCTIONS:
                expression = f"{op}({value_sql(aggregate.get('arg'))})"
            else:
                continue  # left unavailable; anything referencing it gets flagged
        except UnmodeledExpression:
            continue
        select_items.append(f"{expression} AS a{i}")
        columns[aggregate["iu"]] = f"{alias}.a{i}"

    if not select_items:
        return None

    sql = f"SELECT {', '.join(select_items)} FROM {', '.join(child.from_items)}"
    if child.where:
        sql += " WHERE " + " AND ".join(child.where)
    if group_exprs:
        sql += " GROUP BY " + ", ".join(group_exprs)
    return Rendered([f"({sql}) AS {alias}"], [], columns, origins, child.incomplete)


def render_select(node, operators, scope, expanding):
    children = node.get("_children", [])
    if len(children) != 1:
        return None
    child = render(children[0], operators, scope, expanding)
    if child is None:
        return None
    condition = node_system(node).get("condition")
    terms, complete = translate_conjuncts(condition, child.columns) if condition else ([], True)
    return Rendered(child.from_items, child.where + terms, child.columns, child.origins,
                    child.incomplete or not complete)


def render_map(node, operators, scope, expanding):
    children = node.get("_children", [])
    if len(children) != 1:
        return None
    child = render(children[0], operators, scope, expanding)
    if child is None:
        return None
    columns, origins = dict(child.columns), dict(child.origins)
    for value in node_system(node).get("values", []):
        if not isinstance(value, dict) or "iu" not in value:
            continue
        expression = value.get("exp")
        try:
            columns[value["iu"]] = expr_to_sql(expression, child.columns)
        except UnmodeledExpression:
            continue  # left unavailable; anything referencing it gets flagged
        if isinstance(expression, dict) and expression.get("expression") == "iuref" and expression.get("iu") in child.origins:
            origins[value["iu"]] = child.origins[expression["iu"]]
    return Rendered(child.from_items, child.where, columns, origins, child.incomplete)


def render_early_execution(node, operators, scope, expanding):
    """CustomOperator "earlyexecution": a small subtree Umbra ran ahead of
    time; it renames the child's IUs (mapping: child IU -> output IU) and
    may re-apply filters (residuals) over the renamed IUs."""
    system = node_system(node)
    children = node.get("_children", [])
    if system.get("operator") != "earlyexecution" or len(children) != 1:
        return None
    child = render(children[0], operators, scope, expanding)
    if child is None:
        return None

    columns, origins = {}, {}
    for entry in (system.get("mapping") or {}).get("mapping", []):
        source, target = entry.get("key"), entry.get("value")
        if source in child.columns:
            columns[target] = child.columns[source]
            if source in child.origins:
                origins[target] = child.origins[source]

    terms, complete = [], True
    for residual in system.get("residuals") or []:
        residual_terms, residual_complete = translate_conjuncts(residual, columns)
        terms.extend(residual_terms)
        complete = complete and residual_complete
    return Rendered(child.from_items, child.where + terms, columns, origins,
                    child.incomplete or not complete)


def render_pipeline_breaker_scan(node, operators, scope, expanding):
    """PipelineBreakerScan re-reads the output of another operator elsewhere
    in the plan (e.g. a CTE used twice, as in Q15's revenue view), renaming
    its IUs (output: originalIU -> iu)."""
    system = node_system(node)
    scanned = operators.get(system.get("scannedOperator"))
    if scanned is None:
        return None
    source = render(scanned, operators, scope | joins_in(scanned), expanding)
    if source is None:
        return None

    columns, origins = {}, {}
    for entry in system.get("output", []):
        original, iu = entry.get("originalIU"), entry.get("iu")
        if original in source.columns:
            columns[iu] = source.columns[original]
            if original in source.origins:
                origins[iu] = source.origins[original]
    return Rendered(source.from_items, source.where, columns, origins, source.incomplete)


def render(node, operators, scope, expanding):
    """Render a plan subtree as SQL (see module docstring). Returns a
    Rendered, or None if the subtree contains an operator that can't be
    reproduced (e.g. GroupJoin, or a join whose condition can't be
    translated at all).

    `scope` is the set of Join node ids inside the subtree whose root this
    rendering started at -- pushed-down filters produced by those joins
    are skipped as redundant (see pushed_filter_sql()).
    """
    if not isinstance(node, dict):
        return None

    label = node.get("_label")
    if label == "TableScan":
        return render_table_scan(node, operators, scope, expanding)
    if label == "Join":
        return render_join(node, operators, scope, expanding)
    if label == "GroupBy":
        return render_group_by(node, operators, scope, expanding)
    if label == "Select":
        return render_select(node, operators, scope, expanding)
    if label == "Map":
        return render_map(node, operators, scope, expanding)
    if label == "CustomOperator":
        return render_early_execution(node, operators, scope, expanding)
    if label == "PipelineBreakerScan":
        return render_pipeline_breaker_scan(node, operators, scope, expanding)
    if label in ("Sort", "Temp"):
        children = node.get("_children", [])
        return render(children[0], operators, scope, expanding) if len(children) == 1 else None
    return None


# ============================================================
# Per-join processing
# ============================================================


def determine_build_probe(left, right):
    """Smaller exact cardinality becomes the build side (same heuristic
    as analyze_join() in analysis.py)."""
    _, left_exact = get_cardinality(left)
    _, right_exact = get_cardinality(right)

    if left_exact is not None and right_exact is not None:
        if left_exact <= right_exact:
            return left, right
        return right, left

    return left, right


def analyze_join_keys(join_node, query_name, operators):
    rows = []

    join_id = join_node.get("_attrs", {}).get("operator_id")
    # "hashjoin" for real hash joins; "indexnljoin" / "singletonjoin" don't
    # hash their keys (and an index-NL join's lookup side isn't scanned, so
    # the plan reports 0 rows for it).
    physical = node_system(join_node).get("physicalOperator", "")
    children = join_node.get("_children", [])
    if len(children) < 2:
        return rows

    build, probe = determine_build_probe(children[0], children[1])
    hash_keys = extract_hash_join_key_ius(join_node, get_output_ius(build), get_output_ius(probe))
    if not hash_keys:
        return rows

    # Each side is rendered starting at the join's own child, so the join
    # being catalogued is outside the rendered scope: what comes out is
    # exactly what's fed *into* it (including any pre-filter it pushed
    # down into a direct child scan), not what survives it.
    rendered_sides = {
        "build": render(build, operators, joins_in(build), frozenset()),
        "probe": render(probe, operators, joins_in(probe), frozenset()),
    }

    # One query per side returning all of its key columns from the same
    # rows (k0, k1, ...) -- composite keys need them together.
    key_sql = {}
    for side, position in (("build", 0), ("probe", 1)):
        rendered = rendered_sides[side]
        expressions = [rendered.columns.get(pair[position]) if rendered is not None else None
                       for pair in hash_keys]
        key_sql[side] = "" if None in expressions else rendered.select_many(
            [(expression, f"k{i}") for i, expression in enumerate(expressions)])

    for build_iu, probe_iu in hash_keys:
        for side, iu in (("build", build_iu), ("probe", probe_iu)):
            rendered = rendered_sides[side]
            expression = rendered.columns.get(iu) if rendered is not None else None

            if expression is None:
                rows.append({
                    "Query": query_name, "Join": f"J{join_id}", "Physical": physical, "Side": side, "RawIU": iu,
                    "Table": "", "Column": "", "Traceable": False,
                    "ExtractionSQL": "", "KeySQL": key_sql[side], "Incomplete": False,
                })
                continue

            table, column = rendered.origins.get(iu, ("", ""))
            rows.append({
                "Query": query_name, "Join": f"J{join_id}", "Physical": physical, "Side": side, "RawIU": iu,
                "Table": table, "Column": column, "Traceable": True,
                "ExtractionSQL": rendered.select(expression), "KeySQL": key_sql[side],
                "Incomplete": rendered.incomplete,
            })

    return rows


def main():
    parser = argparse.ArgumentParser(description="Catalog hash-join keys from captured Umbra query plans.")
    parser.add_argument("--scale", default=None,
                         help="TPC-H scale factor; reads test/umbra/tpchSf<scale>.csv (default: 1)")
    parser.add_argument("--input", default=None,
                         help="captured plan CSV to read; overrides --scale")
    parser.add_argument("--output", default=None,
                         help="join key catalog CSV to write (default: analysis/results/join_keys_<input>.csv)")
    args = parser.parse_args()
    args.input = resolve_input(args.input, args.scale)
    args.output = os.path.abspath(args.output) if args.output else output_path("join_keys", input_tag(args.input))
    os.makedirs(os.path.dirname(args.output), exist_ok=True)
    print(f"Reading plans from: {args.input}")

    df = pd.read_csv(args.input)

    all_rows = []

    for _, row in df.iterrows():
        plan = parse_json(row["plan"])
        if not plan:
            continue

        query_plan = plan.get("queryPlan")
        if not query_plan:
            continue

        operators = index_operators(query_plan)
        for join in collect_joins(query_plan):
            all_rows.extend(analyze_join_keys(join, row["query"], operators))

    out_df = pd.DataFrame(
        all_rows,
        columns=[
            "Query", "Join", "Physical", "Side", "RawIU", "Table", "Column",
            "Traceable", "ExtractionSQL", "KeySQL", "Incomplete",
        ],
    )
    out_df.to_csv(args.output, index=False)

    traceable = out_df[out_df["Traceable"]]
    non_traceable = out_df[~out_df["Traceable"]]
    incomplete = traceable[traceable["Incomplete"]]

    print(f"Processed {len(df)} query plan(s).")
    print(
        f"Found {len(out_df)} join key references "
        f"({len(traceable)} traceable, {len(non_traceable)} flagged non-traceable)."
    )
    print(
        f"{len(incomplete)} of {len(traceable)} traceable key references are flagged incomplete "
        f"(extraction will be a superset of the real runtime values for those)."
    )

    if not traceable.empty:
        print(f"\n{traceable['ExtractionSQL'].nunique()} distinct extraction queries needed "
              f"(after deduping identical reconstructions across joins/queries).")

    if not non_traceable.empty:
        print("\nFlagged (non-traceable) keys:")
        for _, r in non_traceable.iterrows():
            print(f"  {r['Query']} {r['Join']} {r['Side']}: {r['RawIU']}")

    print(f"\nCatalog written to {args.output}")


if __name__ == "__main__":
    main()
