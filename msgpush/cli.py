"""CLI: run the lifecycle demo, the scheduler comparison, or both; emit JSON."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from . import simulate


def _fmt_size(n: int) -> str:
    return f"{n} B"


def print_lifecycle(report: dict) -> None:
    print("=" * 78)
    print("LIFECYCLE: pause -> resume -> disconnect (all over the wire)")
    print("=" * 78)
    for s in report["steps"]:
        if "result" in s:
            print(f"{s['label']:<32} result={s['result']}")
            continue
        print(
            f"{s['label']:<32} retained={_fmt_size(s['retained_bytes']):>8} "
            f"pending={s['pending_messages']:>3}m/{s['pending_segments']:>3}seg "
            f"unsent={s['unsent_segments']:>3}sent "
            f"srv-sent={s['server_sent_segments']:>3} "
            f"srv-acked={s['server_acked_segments']:>3} "
            f"paused={str(s['paused']):<5} closed={str(s['closed']):<5} "
            f"c-inbox={s['client_inbox']}"
        )
        for key in (
            "sent_added_while_paused",
            "cap_held",
            "accepted",
            "over_cap",
            "pre",
            "dropped",
        ):
            if key in s:
                print(f"{'':32} {key}={s[key]}")
    print("\ncompletions:", [(c["note"], c["tick"]) for c in report["run"]["completions"]])
    print()


def print_comparison(report: dict) -> None:
    summary = report["summary"]
    cfg = report["config"]
    print("=" * 78)
    print("SCHEDULER COMPARISON: whole-message vs segment round-robin")
    print(
        f"segment={cfg['segment_size']}B window={cfg['window_segments']} "
        f"cap={cfg['max_buffer_bytes']}B drain={cfg['drain_per_tick']}/tick "
        f"ticks={cfg['ticks']}"
    )
    print("=" * 78)
    header = (
        f"{'scenario':<14}{'mode':<7}{'peak retained':>14}{'peak pending':>13}"
        f"{'big@tick':>9}{'first small@tick':>17}{'last small@tick':>16}"
    )
    print(header)
    print("-" * len(header))
    for key in ("tail/whole", "tail/rr", "stream/whole", "stream/rr"):
        r = summary[key]
        print(
            f"{key.split('/')[0]:<14}{r['mode']:<7}"
            f"{_fmt_size(r['peak_retained_bytes']):>14}"
            f"{r['peak_pending_messages']:>13}"
            f"{str(r['big_completed_at_tick']):>9}"
            f"{str(r['first_small_completed_at_tick']):>17}"
            f"{str(r['last_small_completed_at_tick']):>16}"
        )
    print()
    for key in ("tail/whole", "tail/rr", "stream/whole", "stream/rr"):
        r = summary[key]
        head = r["order_head"]
        print(f"{key}: completion order head = {head}")
    print()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, help="directory for JSON artifacts")
    parser.add_argument("--json", action="store_true", help="print JSON instead of tables")
    parser.add_argument(
        "--only", choices=("lifecycle", "comparison"), help="run only one part"
    )
    args = parser.parse_args(argv)

    if args.only == "lifecycle":
        report = simulate.lifecycle_scenario()
        if args.out:
            simulate.build_report(args.out)
        if args.json:
            print(json.dumps(report, indent=2))
        else:
            print_lifecycle(report)
        return 0
    if args.only == "comparison":
        runs = simulate.comparison_runs()
        report = {
            "config": simulate.COMPARISON,
            "summary": simulate.comparison_summary(runs),
            "wire": simulate.wire_sample(simulate.COMPARISON["segment_size"]),
        }
        if args.out:
            simulate.build_report(args.out)
        if args.json:
            print(json.dumps(report, indent=2))
        else:
            print_comparison(report)
        return 0

    full = simulate.build_report(args.out)
    if args.json:
        print(json.dumps(full, indent=2))
        return 0
    print_lifecycle(full["lifecycle"])
    print_comparison(full["comparison"])
    if args.out:
        print(f"JSON artifacts written to {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
