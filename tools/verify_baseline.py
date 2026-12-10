#!/usr/bin/env python3
"""Offline correctness and mixed-workload baseline; final stdout line is JSON."""
import contextlib
import hashlib
import importlib
import io
import json
import math
import os
from pathlib import Path
import platform
import py_compile
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import traceback
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tests.workload import SEED, input_digest, mixed_round, plan


def text(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return 'unknown'


def environment():
    return dict(machine=platform.node() or 'unknown', architecture=platform.machine(),
                service_platform=sys.platform, kernel=platform.release(),
                host_platform=os.environ.get('BASELINE_HOST_PLATFORM', 'unknown'),
                image=os.environ.get('BASELINE_IMAGE', 'unknown'),
                image_digest=os.environ.get('BASELINE_IMAGE_DIGEST', 'unknown'),
                python=platform.python_version(), target_mac_measurement='unknown',
                limits=dict(cpu_max=text('/sys/fs/cgroup/cpu.max'),
                            memory_max=text('/sys/fs/cgroup/memory.max'),
                            pids_max=text('/sys/fs/cgroup/pids.max')))


def compile_and_import(home):
    modules = sorted(p for folder in ('ranked_multiset_pages', 'tests', 'tools')
                     for p in (ROOT/folder).glob('*.py'))
    source = hashlib.sha256()
    for index, path in enumerate(modules):
        source.update(str(path.relative_to(ROOT)).encode()+b'\0'+path.read_bytes()+b'\0')
        py_compile.compile(str(path), str(home/f'module-{index}.pyc'), doraise=True)
    imports = {}
    for path in (ROOT/'ranked_multiset_pages').glob('*.py'):
        mod = 'ranked_multiset_pages' + ('' if path.stem == '__init__' else '.'+path.stem)
        actual = Path(importlib.import_module(mod).__file__).resolve()
        assert actual == path.resolve() and actual.is_relative_to(ROOT), (mod, actual)
        imports[mod] = str(actual)
    return dict(sources_sha256=source.hexdigest(), imports=imports)


def correctness():
    suite = unittest.defaultTestLoader.discover(str(ROOT/'tests'), top_level_dir=str(ROOT))
    result = unittest.TextTestRunner(stream=sys.stderr, verbosity=2).run(suite)
    return dict(passed=result.wasSuccessful() and not result.skipped and result.testsRun > 0,
                tests=result.testsRun, failures=len(result.failures), errors=len(result.errors),
                skipped=len(result.skipped))


def capture(fn):
    stdout, stderr = io.StringIO(), io.StringIO()
    value = None
    interrupted = False
    with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        try:
            value = fn()
        except KeyboardInterrupt:
            interrupted = True
            traceback.print_exc()
        except Exception:
            traceback.print_exc()
    return value, dict(stdout=stdout.getvalue(), stderr=stderr.getvalue(), interrupted=interrupted)


def trials(home, spec, out, *, storage_only=False):
    home.mkdir()
    for number in range(4):
        result, logs = capture(lambda: mixed_round(home/f'r{number}', spec, storage_only=storage_only))
        out.append(dict(warmup=number == 0, result=result, **logs))
        if logs['interrupted']:
            raise KeyboardInterrupt('mixed trial interrupted')
        if result is None:
            break


def metrics(runs):
    if len(runs) != 4 or any(run['result'] is None for run in runs):
        return []
    formal = [run['result'] for run in runs[1:]]
    result = [dict(name='throughput', value=statistics.median(r['throughput'] for r in formal),
                   unit='batches/s'),
              dict(name='peak_rss', value=max(r['peak_rss_kib'] for r in formal), unit='KiB')]
    assert all(math.isfinite(m['value']) and m['value'] > 0 for m in result)
    return result


def loopback_probe():
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(('127.0.0.1', 0))
    except OSError as exc:
        return dict(passed=False, errno=exc.errno, message=str(exc))
    return dict(passed=True)


def undo_acceptance(home):
    """Run the seed-20831 undo acceptance tool as a real subprocess."""
    command = [sys.executable, '-B', str(ROOT / 'tools' / 'verify_undo.py'),
               str(Path(home) / 'undo')]
    try:
        finished = subprocess.run(command, cwd=str(ROOT), stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE, timeout=420)
    except subprocess.TimeoutExpired as exc:
        return dict(passed=False, error='undo verifier timeout',
                    stdout=(exc.stdout or b'').decode('utf-8', 'replace')[-4000:],
                    stderr=(exc.stderr or b'').decode('utf-8', 'replace')[-4000:])
    stdout = finished.stdout.decode('utf-8', 'replace')
    stderr = finished.stderr.decode('utf-8', 'replace')
    report = None
    for line in reversed(stdout.splitlines()):
        line = line.strip()
        if line.startswith('{'):
            try:
                report = json.loads(line)
                break
            except json.JSONDecodeError:
                continue
    summary = None
    if report is not None:
        summary = dict(passed=report.get('passed'), root=report.get('root'),
                       byte_limit=report.get('byte_limit'),
                       peaks=[r.get('peak_bytes') for r in report.get('rounds', [])],
                       round_passed=[r.get('passed') for r in report.get('rounds', [])],
                       overlap=report.get('overlap'), sigkill=report.get('sigkill'),
                       environment=report.get('environment'))
    return dict(returncode=finished.returncode, report=summary,
                passed=bool(report and report.get('passed') and finished.returncode == 0),
                stderr_tail=stderr[-4000:], stdout_tail=stdout[-2000:])


def suite_deadline(*_):
    raise KeyboardInterrupt('baseline wall-clock deadline exceeded')


def main():
    os.chdir(ROOT)
    spec = plan()
    report = dict(kind='systems-baseline-v1', command=['python3', '-B', 'tools/verify_baseline.py'],
                  workload=dict(records=32, concurrency=3, warmup=1, repetitions=3, seed=SEED,
                                preloaded_keys=len(spec['initial']), input_sha256=input_digest(spec),
                                queries_per_round=64, compactions_per_round=2),
                  checks=[], measurements=[], logs={}, environment=environment(),
                  rss_scope='direct wait4 of each complete formal service PID; max across measured rounds; '
                            'Linux KiB, Darwin bytes divided by 1024')
    checks = report['checks']

    def check(name, passed):
        checks.append(dict(name=name, passed=bool(passed)))

    signal.signal(signal.SIGALRM, suite_deadline)
    signal.alarm(600)
    try:
        assert __debug__, 'Python assertions must be enabled'
        with tempfile.TemporaryDirectory(prefix='rmp-') as directory:
            home = Path(directory)
            build, report['logs']['compile_import'] = capture(lambda: compile_and_import(home))
            report['build'] = build
            check('offline bytecode compilation and local production imports', build is not None)
            probe = loopback_probe()
            report['environment']['loopback'] = probe
            check('IPv4 loopback service transport available', probe['passed'])
            result, report['logs']['unittest'] = capture(correctness)
            if report['logs']['unittest']['interrupted']:
                raise KeyboardInterrupt('correctness suite interrupted')
            report['tests'] = result
            check('normal queries, concurrent writes, limits, corruption preservation, '
                  'SIGKILL recovery and undo regression suite',
                  result and result['passed'])
            report['rounds'] = []
            trials(home/'tcp', spec, report['rounds'])
            report['measurements'] = metrics(report['rounds'])
            check('mixed IPv4 oracle, reclamation and wait4 RSS', bool(report['measurements']))
            undo = undo_acceptance(home)
            report['undo_acceptance'] = undo
            check('seed-20831 durable undo acceptance: warmup+3 formal 4MiB-byte rounds, '
                  'oracle scans/boundaries, deadlines, v81 overlap and both SIGKILL branches',
                  undo['passed'])
            if not probe['passed']:
                runs = []
                report['supplemental'] = dict(transport='test-only file mailbox to real engine subprocess',
                                              rounds=runs, measurements=[])
                trials(home/'storage', spec, runs, storage_only=True)
                report['supplemental']['measurements'] = metrics(runs)
    except (Exception, KeyboardInterrupt):
        report['logs']['controller_error'] = traceback.format_exc()
        check('baseline controller completed', False)
    finally:
        signal.alarm(0)
    passed = bool(checks) and all(row['passed'] for row in checks)
    report['exit_status'] = 0 if passed else 1
    print(json.dumps(report, ensure_ascii=True, allow_nan=False, separators=(',', ':')), flush=True)
    return report['exit_status']


if __name__ == '__main__':
    sys.exit(main())
