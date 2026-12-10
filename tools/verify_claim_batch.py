#!/usr/bin/env python3
"""Offline regression and formal measurement for the claim/settle/return batch API.

Runs, in independent fresh directories:

* one warmup timeline and three formal timelines replaying the seed-20831
  mixed workload (2,050 preloaded keys to version 65; three connections;
  claim 105 elements -> v66; writer increments + compaction -> v67; handoff
  and return -> v68; next batch claim + settle); each formal round asserts
  the data-directory logical-size peak is at most 2,097,152 bytes and that
  every independent-oracle ordered/boundary check passes;
* the four real-service SIGKILL recovery branches (claim and return, each at
  the pre-root and post-durability barriers), each with restart verification,
  one ordinary write and a second restart.

The final stdout line is a single JSON report.  Exit status is 0 only when all
gates pass.  Usage from the repository root:

    python3 -B tools/verify_claim_batch.py
    python3 -B tools/verify_claim_batch.py --workdir /tmp/rmp-claim --formal 3
"""
import argparse
import json
import os
from pathlib import Path
import platform
import resource
import sys
import threading
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tests.claim_scenario import (  # noqa: E402
    PEAK_LIMIT,
    cgroup_limits,
    run_sigkill_regression,
    run_timeline,
)
from tests.workload import SEED, input_digest, plan  # noqa: E402

TARGET_CPU = 2
TARGET_MEMORY_BYTES = 2048 * 1024 * 1024
TARGET_PIDS = 128


def pin_cpus():
    """Best-effort affinity to two CPUs so the measurement is fixed to 2 CPU."""
    try:
        allowed = sorted(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        return dict(requested=TARGET_CPU, available=None, applied=False)
    chosen = allowed[:TARGET_CPU]
    try:
        if len(allowed) > TARGET_CPU:
            os.sched_setaffinity(0, set(chosen))
        return dict(requested=TARGET_CPU, available=len(allowed),
                    affinity=chosen, applied=os.sched_getaffinity(0) == set(chosen)
                    or len(allowed) == TARGET_CPU)
    except OSError as exc:
        return dict(requested=TARGET_CPU, available=len(allowed), applied=False, error=str(exc))


def limit_memory():
    """Best-effort 2 GiB virtual-memory ceiling for this process and children."""
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_AS)
        resource.setrlimit(resource.RLIMIT_AS, (TARGET_MEMORY_BYTES, hard))
        return dict(rlimit='RLIMIT_AS', bytes=TARGET_MEMORY_BYTES, previous_soft=soft)
    except (ValueError, OSError) as exc:
        return dict(rlmit='RLIMIT_AS', bytes=TARGET_MEMORY_BYTES, applied=False, error=str(exc))


class CgroupMonitor(threading.Thread):
    def __init__(self, interval=0.05):
        super().__init__(daemon=True)
        self.interval = interval
        self._stop_event = threading.Event()
        self.pids_peak = 0
        self.memory_peak = 0

    def run(self):
        while not self._stop_event.wait(self.interval):
            limits = cgroup_limits()
            try:
                if limits.get('pids_current'):
                    self.pids_peak = max(self.pids_peak, int(limits['pids_current']))
                if limits.get('memory_current'):
                    self.memory_peak = max(self.memory_peak, int(limits['memory_current']))
            except (TypeError, ValueError):
                pass

    def stop(self):
        self._stop_event.set()
        self.join(timeout=2)


def environment_report():
    limits = cgroup_limits()
    cpu_max = limits.get('cpu_max')
    memory_max = limits.get('memory_max')
    pids_max = limits.get('pids_max')
    quota_cpu = None
    if cpu_max and ' ' in cpu_max:
        quota, period = cpu_max.split()
        if int(period) > 0:
            quota_cpu = int(quota) / int(period)
    return dict(python=platform.python_version(), platform=sys.platform,
                machine=platform.machine(), kernel=platform.release(),
                cgroup=limits, cpu_quota_cores=quota_cpu,
                target=dict(cpu=TARGET_CPU, memory_bytes=TARGET_MEMORY_BYTES, pids=TARGET_PIDS),
                cpu_affinity=pin_cpus(), memory_rlimit=limit_memory(),
                loopback=probe_loopback())


def probe_loopback():
    import socket
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(('127.0.0.1', 0))
        return dict(passed=True)
    except OSError as exc:
        return dict(passed=False, errno=exc.errno, message=str(exc))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workdir', default=None)
    parser.add_argument('--formal', type=int, default=3)
    parser.add_argument('--warmup', type=int, default=1)
    parser.add_argument('--skip-kill', action='store_true')
    args = parser.parse_args()

    started = time.monotonic()
    workdir = Path(args.workdir) if args.workdir else Path(
        os.environ.get('TMPDIR', '/tmp')) / f'rmp-claim-{os.getpid()}'
    workdir.mkdir(parents=True, exist_ok=True)
    spec = plan()
    report = dict(kind='claim-batch-regression-v1', command='python3 -B tools/verify_claim_batch.py',
                  seed=SEED, input_sha256=input_digest(spec),
                  preloaded_keys=len(spec['initial']), peak_limit=PEAK_LIMIT,
                  environment=environment_report(), rounds=[], kill=None, checks=[],
                  elapsed_s=None)
    monitor = CgroupMonitor()
    monitor.start()

    def check(name, passed, detail=None):
        row = dict(name=name, passed=bool(passed))
        if detail is not None:
            row['detail'] = detail
        report['checks'].append(row)
        return passed

    try:
        check('IPv4 loopback available', report['environment']['loopback']['passed'])
        total_rounds = args.warmup + args.formal
        for index in range(total_rounds):
            warmup = index < args.warmup
            label = f"{'warmup' if warmup else 'formal-' + str(index - args.warmup + 1)}"
            round_home = workdir / f'round-{index:02d}-{label}'
            result = None
            error = None
            try:
                result = run_timeline(round_home, spec, round_label=label)
            except Exception as exc:  # noqa: BLE001 - report every round failure
                error = dict(type=type(exc).__name__, message=str(exc),
                             traceback=traceback.format_exc())
            row = dict(index=index, label=label, warmup=warmup, home=str(round_home),
                       ok=bool(result and result.get('ok')), error=error)
            if result:
                row.update(dict(peak_bytes=result['peak_bytes'],
                                peak_within_limit=result['peak_within_limit'],
                                peak_through_v68=result['phases'].get('peak_bytes_through_v68'),
                                size_at_v65=result['size_at_v65'],
                                final_dir_size=result['final_dir_size'],
                                checks=len(result['checks']),
                                service_exit=result.get('service_exit'),
                                phase_seconds={k: round(v['elapsed_s'], 3)
                                               for k, v in result['phases'].items()
                                               if isinstance(v, dict) and 'elapsed_s' in v}))
            report['rounds'].append(row)
            if not warmup:
                check(f'{label}: timeline all checks passed', row['ok'], error or row.get('checks'))
                check(f'{label}: peak <= 2 MiB ({row.get("peak_bytes")})',
                      bool(result and result['peak_within_limit']
                           and result['peak_bytes'] <= PEAK_LIMIT),
                      dict(peak=row.get('peak_bytes'), limit=PEAK_LIMIT, error=error))

        if not args.skip_kill:
            try:
                kill = run_sigkill_regression(workdir / 'sigkill')
                report['kill'] = dict(ok=kill['ok'], branches=[
                    dict(branch=b['branch'], ok=b['ok'], checks=len(b['checks']),
                         failed=[c for c in b['checks'] if not c['passed']])
                    for b in kill['branches']])
                check('four SIGKILL recovery branches pass', kill['ok'], report['kill'])
            except Exception as exc:  # noqa: BLE001
                report['kill'] = dict(ok=False, error=str(exc),
                                      traceback=traceback.format_exc())
                check('four SIGKILL recovery branches pass', False, report['kill'])

        monitor.stop()
        report['cgroup_peak'] = dict(pids_current=monitor.pids_peak,
                                     memory_current_bytes=monitor.memory_peak)
        check('PID peak within 128', monitor.pids_peak == 0 or monitor.pids_peak <= TARGET_PIDS,
              monitor.pids_peak)
        check('memory peak within 2048 MiB cgroup ceiling',
              monitor.memory_peak <= TARGET_MEMORY_BYTES, monitor.memory_peak)
        report['elapsed_s'] = round(time.monotonic() - started, 2)
        passed = all(row['passed'] for row in report['checks'])
        report['exit_status'] = 0 if passed else 1
        (workdir / 'claim-report.json').write_text(
            json.dumps(report, ensure_ascii=True, allow_nan=False, indent=2), encoding='utf-8')
        print(json.dumps(report, ensure_ascii=True, allow_nan=False, separators=(',', ':')),
              flush=True)
        return report['exit_status']
    finally:
        monitor.stop()


if __name__ == '__main__':
    sys.exit(main())
