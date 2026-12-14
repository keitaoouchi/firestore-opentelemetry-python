"""Summarises a mutmut run and compares it with mutation-baseline.json.

Run from python/ after ``mutmut run``:

    python scripts/mutation_report.py [--summary FILE] [--update]

A surviving mutant is a change to the code that no unit test notices. Their
number may go down but not up: the script exits non-zero when more mutants
survive than the baseline allows, and asks for the baseline to be lowered
when fewer do. ``--update`` writes the current count to the baseline.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

BASELINE = Path(__file__).resolve().parent.parent / "mutation-baseline.json"


def results() -> dict[str, str]:
    """Mutant name -> status ("killed", "survived", "no tests", ...)."""
    mutmut = Path(sys.executable).with_name("mutmut")
    cmd = [str(mutmut)] if mutmut.is_file() else [sys.executable, "-m", "mutmut"]
    out = subprocess.run([*cmd, "results", "--all", "true"], capture_output=True, text=True, check=True).stdout
    found = {}
    for line in out.splitlines():
        name, sep, status = line.strip().rpartition(": ")
        if sep:
            found[name] = status
    if not found:
        sys.exit("mutmut reported no mutants: did `mutmut run` complete?")
    return found


def function_of(mutant: str) -> str:
    """opentelemetry...._patches.x__rpc_wrapper__mutmut_12 -> _patches._rpc_wrapper"""
    name = re.sub(r"__mutmut_\d+$", "", mutant)
    module, _, func = name.rpartition(".")
    func = func[1:].replace("ǁ", ".").strip(".") if func.startswith("xǁ") else func.removeprefix("x_")
    return f"{module.rsplit('.', 1)[-1]}.{func}"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--summary", type=Path, help="append a Markdown report to this file")
    parser.add_argument("--update", action="store_true", help="write the current count to the baseline")
    args = parser.parse_args()

    found = results()
    statuses = Counter(found.values())
    survivors = sorted(m for m, s in found.items() if s != "killed")
    baseline = json.loads(BASELINE.read_text())["survived"]

    lines = [
        "## Mutation testing (python)",
        "",
        "| Status | Mutants |",
        "|---|---|",
        *(f"| {status} | {count} |" for status, count in statuses.most_common()),
        "",
        f"Surviving: {len(survivors)} (baseline {baseline}).",
        "",
        "| Function | Surviving mutants |",
        "|---|---|",
        *(f"| `{func}` | {count} |" for func, count in Counter(map(function_of, survivors)).most_common()),
        "",
        (
            "See a mutant with `mutmut show <name>`. Kill it with a test, or, if the change cannot be "
            "observed, leave it and say why in the pull request."
        ),
    ]
    report = "\n".join(lines)
    print(report)
    if args.summary:
        with args.summary.open("a") as f:
            f.write(report + "\n")

    if args.update:
        BASELINE.write_text(json.dumps({"survived": len(survivors)}, indent=2) + "\n")
        return 0
    if len(survivors) > baseline:
        print(f"\n{len(survivors) - baseline} more mutants survive than the baseline allows.", file=sys.stderr)
        return 1
    if len(survivors) < baseline:
        print(
            f"\nFewer mutants survive than the baseline: lower it to {len(survivors)} "
            "(python scripts/mutation_report.py --update).",
            file=sys.stderr,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
