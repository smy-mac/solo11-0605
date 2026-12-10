#!/usr/bin/env python3
"""Offline acceptance for durable version undo (seed 20831 scenario).

Runs one warmup and three formal rounds of the prescribed mixed workload on
independent directories, measuring the data-directory logical-byte peak
against the 4 MiB cap, checking every oracle result and request deadline,
the v81/v82 overlap barrier, and both SIGKILL recovery branches.

The final stdout line is the complete JSON report; progress goes to stderr.
Exit status is 0 only when every check passes.
"""
import json
import sys
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tests.undo_scenario import run_acceptance  # noqa: E402


def main():
    root = sys.argv[1] if len(sys.argv) > 1 else None
    try:
        report = run_acceptance(root)
    except Exception:
        traceback.print_exc()
        report = dict(kind='rmp-undo-acceptance-v1', passed=False,
                      error=traceback.format_exc())
    print(json.dumps(report, ensure_ascii=True, allow_nan=False,
                     separators=(',', ':')), flush=True)
    if report.get('passed'):
        peaks = [r['peak_bytes'] for r in report.get('rounds', [])]
        print(f"undo acceptance passed; byte peaks={peaks} limit={report['byte_limit']}",
              file=sys.stderr, flush=True)
    else:
        print('undo acceptance FAILED', file=sys.stderr, flush=True)
    return 0 if report.get('passed') else 1


if __name__ == '__main__':
    sys.exit(main())
