"""File mailbox for supplemental engine process tests on socket-free sandboxes."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import signal
import sys
import threading
import uuid

from ranked_multiset_pages import Engine, Error
from tests.support import dump, wait_until


class StoragePeer:
    def __init__(self, endpoint):
        self.home = Path(endpoint.removeprefix('file:'))
        self.owner = uuid.uuid4().hex
        self.sequence = 0
        self.abandoned = False

    def raw(self, op, **params):
        self.sequence += 1
        base = self.home/f'{self.owner}-{self.sequence}'
        staging = base.with_suffix('.tmp')
        staging.write_text(dump(dict(op=op, **params)))
        staging.replace(base.with_suffix('.request'))
        response = base.with_suffix('.response')
        wait_until(response.exists, 17)
        out = json.loads(response.read_text())
        response.unlink()
        return out

    def call(self, op, **params):
        out = self.raw(op, **params)
        assert out.pop('ok'), (op, out)
        return out

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        if exc[0] is None and not self.abandoned:
            self.call('disconnect')

    def pending(self, request):
        self.abandoned = True
        self.sequence += 1
        base = self.home/f'{self.owner}-{self.sequence}'
        staged = base.with_suffix('.tmp')
        staged.write_text(dump(request))
        staged.replace(base.with_suffix('.request'))


def run(directory, home, hook):
    mail = home/'requests'
    mail.mkdir()
    owners = {}
    owner_lock = threading.Lock()
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    try:
        with Engine(directory, hook=hook) as engine, ThreadPoolExecutor(max_workers=4) as pool:
            def handle(path):
                req = json.loads(path.read_text())
                path.unlink()
                token, _ = path.stem.split('-')
                with owner_lock:
                    owner = owners.setdefault(token, object())
                try:
                    aliases = {'claim_batch': 'claim', 'pending': 'batch', 'batch_get': 'batch',
                               'settle_batch': 'settle', 'return_batch': 'return'}
                    op = aliases.get(req['op'], req['op'])
                    bid = req.get('batch') if req.get('batch') is not None else req.get(
                        'batch_id', req.get('id'))
                    if op == 'apply':
                        output = engine.apply(req.get('expected'), req.get('changes'))
                    elif op == 'compact':
                        output = engine.compact()
                    elif op == 'claim':
                        output = engine.claim(req.get('expected'), req.get('start'), req.get('count'))
                    elif op == 'settle':
                        output = engine.settle_batch(bid)
                    elif op == 'return':
                        output = engine.return_batch(bid)
                    elif op == 'batch':
                        output = engine.batch_view()
                    elif op == 'pin':
                        output = engine.pin(owner)
                    elif op == 'release':
                        output = engine.release(owner, req.get('handle'))
                    elif op == 'status':
                        output = engine.status()
                    elif op == 'disconnect':
                        engine.disconnect(owner)
                        with owner_lock:
                            owners.pop(token)
                        output = {}
                    else:
                        output = engine.read(owner, op, req)
                    response = dict(ok=True, **output)
                except Error as exc:
                    response = dict(ok=False, error=str(exc))
                staging = path.with_suffix('.out')
                staging.write_text(dump(response))
                staging.replace(path.with_suffix('.response'))

            print(dump(dict(ready=True, port=None, pid=os.getpid())), flush=True)
            jobs = {}
            while not stop.wait(.002):
                for path, future in list(jobs.items()):
                    if future.done():
                        future.result()
                        del jobs[path]
                for path in mail.glob('*.request'):
                    if path not in jobs:
                        jobs[path] = pool.submit(handle, path)
                engine.maintain()
    except Error as exc:
        print(dump(dict(ok=False, error=str(exc))), file=sys.stderr, flush=True)
        return 1
    return 0
