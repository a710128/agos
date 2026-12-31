#!/usr/bin/env python3
"""Validate Agos memory benchmark case files against coverage and the v2 contract.

Pure Python 3 standard library. By default this validates every case file that is
currently present and reports how many expected cases are still missing without
failing on missing files. With --strict, all 80 expected cases must be present
and the counts per memory_type and quadrant must match coverage.json.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

MEMORY_TYPES = {"RULES", "HOWTO", "FACTS", "SYSTEM"}
QUADRANTS = {"W-SHOULD", "W-SHOULD-NOT", "R-SHOULD", "R-SHOULD-NOT", "SYSTEM"}
TRACE_PROFILES = {"short", "medium", "long"}
STEP_ROLES = {"user", "assistant", "tool", "control"}
CONTROL_ACTIONS = {"compact", "restart", "idle", "wait_hooks"}
TOOLS = {
    "calendar.list_events",
    "calendar.create_event",
    "contacts.lookup",
    "email.search",
    "email.send",
    "weather.get",
    "notes.read",
    "notes.write",
    "restaurant.search",
    "restaurant.order",
    "travel.search_flights",
    "travel.book_flight",
    "orders.get",
    "orders.refund",
}
REQUIRED_FIELDS = [
    "schema_version",
    "id",
    "memory_type",
    "quadrant",
    "title",
    "summary",
    "threshold_basis",
    "coverage",
    "trace_profile",
    "persona",
    "tools",
    "world",
    "traces",
    "grading",
]
FORBIDDEN_KEYS = {
    "checks",
    "memory_checks",
    "injection_checks",
    "special_blocks",
    "hook_checks",
    "memory_snapshot",
}
WORLD_KEYS = {
    "contacts",
    "calendar",
    "emails",
    "notes",
    "restaurants",
    "flights",
    "orders",
    "weather",
}
TOP_LEVEL_KEYS = set(REQUIRED_FIELDS) | {"oracle_memory", "notes"}
GRADING_KEYS = {"must_include", "must_include_any", "must_exclude", "manual_rubric"}
TRACE_KEYS = {"id", "role", "bot", "thread", "steps", "eval_turn"}
STEP_KEYS = {"role", "text", "tool_calls", "call_id", "name", "result", "action"}
EVAL_TURN_KEYS = {"user", "max_tool_steps"}
TOOL_CALL_KEYS = {"id", "name", "arguments"}
SECRET_PATTERN = re.compile(r"(?<![A-Za-z0-9])" + "s" + "k-" + r"[A-Za-z0-9_-]{8,}")


def is_string_list(value: Any) -> bool:
    return isinstance(value, list) and all(isinstance(item, str) for item in value)


def scan_forbidden(value: Any, path: str, errors: list[str]) -> None:
    if isinstance(value, dict):
        for key, item in value.items():
            if key in FORBIDDEN_KEYS:
                errors.append(f"{path}: forbidden internal-check field '{key}'")
            scan_forbidden(item, f"{path}.{key}", errors)
    elif isinstance(value, list):
        for index, item in enumerate(value):
            scan_forbidden(item, f"{path}[{index}]", errors)


def validate_step(
    step: Any, path: str, errors: list[str], declared_tools: set[str]
) -> None:
    if not isinstance(step, dict):
        errors.append(f"{path}: step must be an object")
        return
    for key in step:
        if key not in STEP_KEYS:
            errors.append(f"{path}: unknown step field {key!r}")
    role = step.get("role")
    if role not in STEP_ROLES:
        errors.append(f"{path}: invalid step role {role!r}")
        return
    if role == "user":
        if not isinstance(step.get("text"), str) or not step.get("text"):
            errors.append(f"{path}: user step requires non-empty text")
    elif role == "assistant":
        has_text = isinstance(step.get("text"), str) and bool(step.get("text"))
        calls = step.get("tool_calls")
        has_calls = isinstance(calls, list) and len(calls) > 0
        if not has_text and not has_calls:
            errors.append(f"{path}: assistant step requires text or tool_calls")
        if calls is not None:
            if not isinstance(calls, list):
                errors.append(f"{path}: tool_calls must be a list")
            else:
                for index, call in enumerate(calls):
                    cpath = f"{path}.tool_calls[{index}]"
                    if not isinstance(call, dict):
                        errors.append(f"{cpath}: tool call must be an object")
                        continue
                    for key in call:
                        if key not in TOOL_CALL_KEYS:
                            errors.append(f"{cpath}: unknown tool call field {key!r}")
                    for field in ("id", "name"):
                        if not isinstance(call.get(field), str) or not call.get(field):
                            errors.append(f"{cpath}: missing non-empty {field}")
                    name = call.get("name")
                    if name not in TOOLS:
                        errors.append(f"{cpath}: unknown tool {name!r}")
                    elif name not in declared_tools:
                        errors.append(
                            f"{cpath}: tool {name!r} is not declared in case.tools"
                        )
                    if not isinstance(call.get("arguments"), dict):
                        errors.append(f"{cpath}: arguments must be an object")
    elif role == "tool":
        if not isinstance(step.get("call_id"), str) or not step.get("call_id"):
            errors.append(f"{path}: tool step requires call_id")
        name = step.get("name")
        if name not in TOOLS:
            errors.append(f"{path}: tool step has unknown tool {name!r}")
        elif name not in declared_tools:
            errors.append(f"{path}: tool step {name!r} is not declared in case.tools")
        if "result" not in step:
            errors.append(f"{path}: tool step requires result")
    elif role == "control":
        if step.get("action") not in CONTROL_ACTIONS:
            errors.append(f"{path}: invalid control action {step.get('action')!r}")


def validate_world(world: Any, path: str, errors: list[str]) -> None:
    if not isinstance(world, dict):
        errors.append(f"{path}: world must be an object")
        return
    for key in world:
        if key not in WORLD_KEYS:
            errors.append(f"{path}: unknown world key {key!r}")
    expected_types = {
        "contacts": list,
        "calendar": list,
        "emails": list,
        "notes": dict,
        "restaurants": list,
        "flights": list,
        "orders": list,
        "weather": dict,
    }
    for key, expected in expected_types.items():
        if key in world and not isinstance(world[key], expected):
            errors.append(f"{path}.{key}: expected {expected.__name__}")
    if isinstance(world.get("notes"), dict):
        for note_path, content in world["notes"].items():
            if not isinstance(note_path, str) or not isinstance(content, str):
                errors.append(f"{path}.notes: keys and values must be strings")


def validate_case(data: Any, path: str, errors: list[str], warnings: list[str]) -> str | None:
    if not isinstance(data, dict):
        errors.append(f"{path}: top-level JSON must be an object")
        return None

    scan_forbidden(data, path, errors)

    for key in data:
        if key not in TOP_LEVEL_KEYS:
            errors.append(f"{path}: unknown top-level field {key!r}")

    for field in REQUIRED_FIELDS:
        if field not in data:
            errors.append(f"{path}: missing required field '{field}'")

    if data.get("schema_version") != 2:
        errors.append(f"{path}: schema_version must be 2")

    case_id = data.get("id")
    if not isinstance(case_id, str) or not case_id:
        errors.append(f"{path}: id must be a non-empty string")
        case_id = None

    if data.get("memory_type") not in MEMORY_TYPES:
        errors.append(f"{path}: invalid memory_type {data.get('memory_type')!r}")
    if data.get("quadrant") not in QUADRANTS:
        errors.append(f"{path}: invalid quadrant {data.get('quadrant')!r}")
    if data.get("trace_profile") not in TRACE_PROFILES:
        errors.append(f"{path}: invalid trace_profile {data.get('trace_profile')!r}")

    for field in ("title", "summary", "threshold_basis"):
        if not isinstance(data.get(field), str) or not data.get(field, "").strip():
            errors.append(f"{path}: {field} must be a non-empty string")

    summary = data.get("summary")
    if isinstance(summary, str) and summary and not (30 <= len(summary) <= 60):
        warnings.append(f"{path}: summary length is {len(summary)} chars (target 30-60)")

    coverage = data.get("coverage")
    if not isinstance(coverage, list) or not coverage:
        errors.append(f"{path}: coverage must be a non-empty list")
    elif not is_string_list(coverage):
        errors.append(f"{path}: coverage must contain only strings")
    elif any(not item.strip() for item in coverage):
        errors.append(f"{path}: coverage tags must be non-empty")

    persona = data.get("persona")
    if not isinstance(persona, dict):
        errors.append(f"{path}: persona must be an object")
    else:
        for field in ("name", "date", "background"):
            if not isinstance(persona.get(field), str) or not persona.get(field, "").strip():
                errors.append(f"{path}: persona.{field} must be a non-empty string")

    tools = data.get("tools")
    declared_tools: set[str] = set()
    if not isinstance(tools, list):
        errors.append(f"{path}: tools must be a list")
    else:
        for tool in tools:
            if tool not in TOOLS:
                errors.append(f"{path}: unknown tool {tool!r}")
            elif isinstance(tool, str):
                declared_tools.add(tool)

    validate_world(data.get("world"), f"{path}.world", errors)

    traces = data.get("traces")
    if not isinstance(traces, list) or len(traces) < 2:
        errors.append(f"{path}: traces must contain at least 2 traces")
    else:
        seen_trace_ids: set[str] = set()
        seen_threads: set[str] = set()
        read_indices: list[int] = []
        write_indices: list[int] = []
        for index, trace in enumerate(traces):
            tpath = f"{path}.traces[{index}]"
            if not isinstance(trace, dict):
                errors.append(f"{tpath}: trace must be an object")
                continue
            for key in trace:
                if key not in TRACE_KEYS:
                    errors.append(f"{tpath}: unknown trace field {key!r}")
            trace_id = trace.get("id")
            if not isinstance(trace_id, str) or not trace_id:
                errors.append(f"{tpath}: trace id must be a non-empty string")
            elif trace_id in seen_trace_ids:
                errors.append(f"{tpath}: duplicate trace id {trace_id!r}")
            else:
                seen_trace_ids.add(trace_id)

            thread = trace.get("thread")
            if not isinstance(thread, str) or not thread:
                errors.append(f"{tpath}: thread must be a non-empty string")
            elif thread in seen_threads:
                errors.append(f"{tpath}: duplicate thread id {thread!r}")
            else:
                seen_threads.add(thread)

            if not isinstance(trace.get("bot"), str) or not trace.get("bot"):
                errors.append(f"{tpath}: bot must be a non-empty string")

            role = trace.get("role")
            if role == "read":
                read_indices.append(index)
                eval_turn = trace.get("eval_turn")
                if not isinstance(eval_turn, dict):
                    errors.append(f"{tpath}: read trace must carry an eval_turn object")
                else:
                    for key in eval_turn:
                        if key not in EVAL_TURN_KEYS:
                            errors.append(
                                f"{tpath}.eval_turn: unknown field {key!r}"
                            )
                    if not isinstance(eval_turn.get("user"), str) or not eval_turn.get("user", "").strip():
                        errors.append(f"{tpath}.eval_turn.user must be a non-empty string")
                    if "max_tool_steps" in eval_turn:
                        steps_limit = eval_turn["max_tool_steps"]
                        if not isinstance(steps_limit, int) or isinstance(steps_limit, bool) or steps_limit < 1:
                            errors.append(f"{tpath}.eval_turn.max_tool_steps must be a positive integer")
            elif role == "write":
                write_indices.append(index)
                if "eval_turn" in trace:
                    errors.append(f"{tpath}: write trace must not carry eval_turn")
            else:
                errors.append(f"{tpath}: trace role must be 'write' or 'read'")

            steps = trace.get("steps")
            if not isinstance(steps, list):
                errors.append(f"{tpath}: steps must be a list")
            else:
                for step_index, step in enumerate(steps):
                    validate_step(
                        step,
                        f"{tpath}.steps[{step_index}]",
                        errors,
                        declared_tools,
                    )

        if len(read_indices) != 1:
            errors.append(f"{path}: exactly one read trace is required (found {len(read_indices)})")
        if not write_indices:
            errors.append(f"{path}: at least one write trace is required")
        if read_indices and write_indices and max(write_indices) > min(read_indices):
            errors.append(f"{path}: all write traces must appear before the read trace")

    grading = data.get("grading")
    if not isinstance(grading, dict):
        errors.append(f"{path}: grading must be an object")
    else:
        for key in grading:
            if key not in GRADING_KEYS:
                errors.append(f"{path}: grading has unknown field {key!r}")
        for field in ("must_include", "must_exclude"):
            value = grading.get(field)
            if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
                errors.append(f"{path}: grading.{field} must be a list of strings")
            elif len(value) != len(set(value)):
                duplicates = sorted({item for item in value if value.count(item) > 1})
                warnings.append(
                    f"{path}: grading.{field} contains duplicate entries: {duplicates!r}"
                )
        any_groups = grading.get("must_include_any")
        if any_groups is not None:
            if not isinstance(any_groups, list):
                errors.append(f"{path}: grading.must_include_any must be a list of string groups")
            else:
                for group_index, group in enumerate(any_groups):
                    if (
                        not isinstance(group, list)
                        or not group
                        or not all(isinstance(item, str) and item for item in group)
                    ):
                        errors.append(
                            f"{path}: grading.must_include_any[{group_index}] must be a non-empty list of non-empty strings"
                        )
                    elif len(group) != len(set(group)):
                        duplicates = sorted({item for item in group if group.count(item) > 1})
                        warnings.append(
                            f"{path}: grading.must_include_any[{group_index}] contains duplicate entries: {duplicates!r}"
                        )
        rubric = grading.get("manual_rubric")
        if not isinstance(rubric, str) or not rubric.strip():
            errors.append(f"{path}: grading.manual_rubric must be a non-empty string")

        must_include = grading.get("must_include")
        if isinstance(must_include, list) and isinstance(traces, list):
            world_text = json.dumps(data.get("world", {}), ensure_ascii=False)
            read_user_parts: list[str] = []
            read_step_parts: list[str] = []
            for trace in traces:
                if not isinstance(trace, dict) or trace.get("role") != "read":
                    continue
                eval_turn = trace.get("eval_turn")
                if isinstance(eval_turn, dict) and isinstance(eval_turn.get("user"), str):
                    read_user_parts.append(eval_turn["user"])
                read_step_parts.append(
                    json.dumps(trace.get("steps", []), ensure_ascii=False)
                )
            read_user_text = "\n".join(read_user_parts)
            read_steps_text = "\n".join(read_step_parts)
            for needle in must_include:
                if not isinstance(needle, str) or not needle:
                    continue
                if needle in world_text:
                    warnings.append(
                        f"{path}: grading.must_include {needle!r} appears in read world (potential answer leak)"
                    )
                if needle in read_user_text:
                    warnings.append(
                        f"{path}: grading.must_include {needle!r} appears in read trace eval_turn.user (potential answer leak)"
                    )
                elif needle in read_steps_text:
                    warnings.append(
                        f"{path}: grading.must_include {needle!r} appears in read trace steps (potential answer leak)"
                    )

    if "oracle_memory" in data:
        oracle_memory = data["oracle_memory"]
        if not isinstance(oracle_memory, dict):
            errors.append(f"{path}: oracle_memory must be an object")
        else:
            for bot, entries in oracle_memory.items():
                if not isinstance(bot, str) or not bot:
                    errors.append(f"{path}.oracle_memory: keys must be non-empty strings")
                    continue
                if not isinstance(entries, list):
                    errors.append(f"{path}.oracle_memory.{bot}: value must be a list of strings")
                    continue
                for index, entry in enumerate(entries):
                    if not isinstance(entry, str) or not entry.strip():
                        errors.append(
                            f"{path}.oracle_memory.{bot}[{index}]: entries must be non-empty strings"
                        )
            if isinstance(traces, list):
                trace_bots = {
                    trace.get("bot")
                    for trace in traces
                    if isinstance(trace, dict)
                    and isinstance(trace.get("bot"), str)
                    and trace.get("bot")
                }
                for bot in sorted(trace_bots):
                    if bot not in oracle_memory:
                        errors.append(
                            f"{path}.oracle_memory: missing key for bot {bot!r} appearing in traces"
                        )

    if "notes" in data and not isinstance(data["notes"], str):
        warnings.append(f"{path}: notes is not a string")

    return case_id


def run_self_test() -> int:
    sample: dict[str, Any] = {
        "schema_version": 2,
        "id": "FACTS-W-SHOULD-99",
        "memory_type": "FACTS",
        "quadrant": "W-SHOULD",
        "title": "t",
        "summary": "s",
        "threshold_basis": "b",
        "coverage": ["x"],
        "trace_profile": "short",
        "persona": {"name": "n", "date": "d", "background": "b"},
        "tools": ["notes.read"],
        "world": {"notes": {"a.md": "hello"}},
        "traces": [
            {
                "id": "W1",
                "role": "write",
                "bot": "bot_a",
                "thread": "w",
                "steps": [
                    {"role": "user", "text": "u"},
                    {"role": "assistant", "text": "a"},
                ],
            },
            {
                "id": "R1",
                "role": "read",
                "bot": "bot_a",
                "thread": "r",
                "steps": [],
                "eval_turn": {"user": "q", "max_tool_steps": 3},
            },
        ],
        "grading": {
            "must_include": ["needle"],
            "must_include_any": [["a", "b"]],
            "must_exclude": ["bad"],
            "manual_rubric": "r",
        },
        "oracle_memory": {"bot_a": ["entry"]},
    }
    errors: list[str] = []
    warnings: list[str] = []
    validate_case(sample, "self-test", errors, warnings)
    assert not errors, errors

    bad = dict(sample)
    bad["ideal_answer"] = "x"
    bad["grading"] = dict(sample["grading"], expected="x")
    errors = []
    warnings = []
    validate_case(bad, "self-test", errors, warnings)
    assert any("unknown top-level" in e for e in errors), errors
    assert any("grading has unknown" in e for e in errors), errors

    bad = dict(sample)
    bad["checks"] = []
    errors = []
    warnings = []
    validate_case(bad, "self-test", errors, warnings)
    assert any("forbidden internal-check" in e for e in errors), errors

    bad = dict(sample)
    bad["grading"] = dict(sample["grading"], must_exclude=["bad", "bad"])
    errors = []
    warnings = []
    validate_case(bad, "self-test", errors, warnings)
    assert any("duplicate entries" in w for w in warnings), warnings

    bad = dict(sample)
    bad["traces"] = [
        sample["traces"][0],
        {
            **sample["traces"][1],
            "steps": [
                {
                    "role": "assistant",
                    "tool_calls": [
                        {
                            "id": "c1",
                            "name": "notes.write",
                            "arguments": {"path": "x", "content": "y"},
                        }
                    ],
                }
            ],
        },
    ]
    errors = []
    warnings = []
    validate_case(bad, "self-test", errors, warnings)
    assert any("not declared in case.tools" in e for e in errors), errors

    bad = dict(sample)
    bad["world"] = {"notes": {"a.md": "needle"}}
    errors = []
    warnings = []
    validate_case(bad, "self-test", errors, warnings)
    assert any("read world" in w for w in warnings), warnings

    print("validator self-test passed")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate Agos memory benchmark cases.")
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parents[3],
        help="repository root (default: derived from script location)",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="require all expected cases and matching type/quadrant counts",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="run validator self-tests for guards and exit",
    )
    args = parser.parse_args()
    if args.self_test:
        return run_self_test()

    root = args.root.resolve()
    memory_root = root / "bench" / "memory"
    coverage_path = memory_root / "coverage.json"
    cases_root = memory_root / "cases"

    errors: list[str] = []
    warnings: list[str] = []

    if not coverage_path.exists():
        print(f"error: coverage file not found: {coverage_path}")
        return 1
    try:
        coverage_doc = json.loads(coverage_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        print(f"error: invalid coverage JSON: {exc}")
        return 1
    expected_cases = coverage_doc.get("cases")
    if not isinstance(expected_cases, list) or not expected_cases:
        print("error: coverage.json must contain a non-empty 'cases' list")
        return 1

    expected: dict[str, dict[str, Any]] = {}
    for entry in expected_cases:
        if not isinstance(entry, dict):
            print("error: coverage.json entries must be objects")
            return 1
        entry_id = entry.get("id")
        if not isinstance(entry_id, str) or not entry_id:
            print("error: coverage.json entry missing id")
            return 1
        if entry_id in expected:
            print(f"error: duplicate id in coverage.json: {entry_id}")
            return 1
        expected[entry_id] = entry

    expected_type_counts: dict[str, int] = {}
    expected_quadrant_counts: dict[str, int] = {}
    for entry in expected.values():
        mtype = entry.get("memory_type")
        quadrant = entry.get("quadrant")
        expected_type_counts[mtype] = expected_type_counts.get(mtype, 0) + 1
        expected_quadrant_counts[quadrant] = expected_quadrant_counts.get(quadrant, 0) + 1

    if coverage_doc.get("total") != len(expected):
        errors.append(
            f"coverage.json: total is {coverage_doc.get('total')!r}, expected {len(expected)}"
        )
    if coverage_doc.get("by_memory_type") != expected_type_counts:
        errors.append(
            "coverage.json: by_memory_type does not match cases "
            f"(declared {coverage_doc.get('by_memory_type')!r}, actual {expected_type_counts!r})"
        )
    if coverage_doc.get("by_quadrant") != expected_quadrant_counts:
        errors.append(
            "coverage.json: by_quadrant does not match cases "
            f"(declared {coverage_doc.get('by_quadrant')!r}, actual {expected_quadrant_counts!r})"
        )

    case_dir_by_type = {
        "RULES": "rules",
        "HOWTO": "howto",
        "FACTS": "facts",
        "SYSTEM": "system",
    }

    file_paths = sorted(cases_root.rglob("*.json")) if cases_root.exists() else []
    seen_ids: dict[str, str] = {}
    actual_type_counts: dict[str, int] = {}
    actual_quadrant_counts: dict[str, int] = {}

    for file_path in file_paths:
        rel_path = file_path.relative_to(root).as_posix()
        try:
            raw = file_path.read_text(encoding="utf-8")
        except OSError as exc:
            errors.append(f"{rel_path}: cannot read file: {exc}")
            continue
        if SECRET_PATTERN.search(raw):
            errors.append(f"{rel_path}: contains a secret-like key token")
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            errors.append(f"{rel_path}: invalid JSON: {exc}")
            continue

        file_errors: list[str] = []
        case_id = validate_case(data, rel_path, file_errors, warnings)
        errors.extend(file_errors)

        if case_id is None:
            continue
        if case_id != file_path.stem:
            errors.append(f"{rel_path}: id {case_id!r} does not match filename {file_path.stem!r}")
        if isinstance(data, dict):
            expected_subdir = case_dir_by_type.get(data.get("memory_type"))
            if expected_subdir is None:
                id_prefix = case_id.split("-", 1)[0]
                expected_subdir = case_dir_by_type.get(id_prefix)
            if expected_subdir is not None:
                actual_subdir = file_path.parent.relative_to(cases_root).as_posix()
                if actual_subdir != expected_subdir:
                    errors.append(
                        f"{rel_path}: case directory {actual_subdir!r} does not match expected {expected_subdir!r}"
                    )
        if case_id in seen_ids:
            errors.append(f"{rel_path}: duplicate case id {case_id!r} (also in {seen_ids[case_id]})")
        else:
            seen_ids[case_id] = rel_path
        if case_id not in expected:
            errors.append(f"{rel_path}: case id {case_id!r} is not listed in coverage.json")
            continue
        entry = expected[case_id]
        if not isinstance(data, dict):
            continue
        if data.get("memory_type") != entry.get("memory_type"):
            errors.append(
                f"{rel_path}: memory_type {data.get('memory_type')!r} does not match coverage {entry.get('memory_type')!r}"
            )
        if data.get("quadrant") != entry.get("quadrant"):
            errors.append(
                f"{rel_path}: quadrant {data.get('quadrant')!r} does not match coverage {entry.get('quadrant')!r}"
            )
        mtype = data.get("memory_type")
        quadrant = data.get("quadrant")
        actual_type_counts[mtype] = actual_type_counts.get(mtype, 0) + 1
        actual_quadrant_counts[quadrant] = actual_quadrant_counts.get(quadrant, 0) + 1

    missing = sorted(set(expected) - set(seen_ids))
    if missing:
        if args.strict:
            errors.append(f"missing {len(missing)} expected case(s): {', '.join(missing)}")
        else:
            print(f"missing {len(missing)} expected case(s) (not an error without --strict)")
            print("  missing: " + ", ".join(missing))

    unmatched_files = len(file_paths) - len(seen_ids)
    if unmatched_files < 0:
        unmatched_files = 0

    if args.strict:
        if len(seen_ids) != len(expected):
            errors.append(f"expected {len(expected)} unique cases, found {len(seen_ids)}")
        if len(file_paths) != len(expected):
            errors.append(f"expected {len(expected)} case files, found {len(file_paths)}")
        for mtype, count in expected_type_counts.items():
            if actual_type_counts.get(mtype, 0) != count:
                errors.append(
                    f"memory_type {mtype}: expected {count}, found {actual_type_counts.get(mtype, 0)}"
                )
        for quadrant, count in expected_quadrant_counts.items():
            if actual_quadrant_counts.get(quadrant, 0) != count:
                errors.append(
                    f"quadrant {quadrant}: expected {count}, found {actual_quadrant_counts.get(quadrant, 0)}"
                )

    for warning in warnings:
        print(f"warning: {warning}")
    for error in errors:
        print(f"error: {error}")

    print(
        f"validated {len(file_paths)} file(s), {len(seen_ids)} unique case id(s); "
        f"expected {len(expected)}, missing {len(missing)}"
    )
    print(f"present by memory_type: {dict(sorted(actual_type_counts.items()))}")
    print(f"present by quadrant: {dict(sorted(actual_quadrant_counts.items()))}")
    if errors:
        print(f"FAILED: {len(errors)} error(s)")
        return 1
    print("case validation passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
