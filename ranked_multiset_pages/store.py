"""Durable generations, root publication and view lifetimes."""
from collections import Counter, OrderedDict
from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import hashlib
import os
from pathlib import Path
import re
import stat
import struct
import threading
import time
import uuid

from .tree import Corrupt, Edit, Error, LIMIT, MAX, MIN, Page, SIZE, deadline_check, decode, encode, integer, query
from .undo import UndoLog

ROOT = struct.Struct('<4s5Q')
FRAME = struct.Struct('<4s6Q32sB')
DELTA = struct.Struct('<qq')
MAX_FRAME = FRAME.size + 32 * DELTA.size + 32
NAME = re.compile(r'g([1-9][0-9]{0,18})\.(pages|wal)')


class Unknown(Error):
    pass


@dataclass(frozen=True)
class Root:
    generation: int
    version: int
    page: int
    end: int
    wal: int

    def encode(self):
        body = ROOT.pack(b'RMR1', self.generation, self.version, self.page, self.end, self.wal)
        return body + digest(body)


def digest(data):
    return hashlib.sha256(data).digest()


def frame(before, after, start, data, root, changes):
    size = FRAME.size + len(changes)*DELTA.size + 32
    body = FRAME.pack(b'RMW1', size, before, after, start, start+len(data)//SIZE,
                      root, digest(data), len(changes))
    body += b''.join(DELTA.pack(*row) for row in changes)
    return body + digest(body)


def append(file, data):
    if file.write(data) != len(data):
        raise OSError('short write')


class Engine:
    def __init__(self, directory, *, key_limit=8192, capacity=128 << 20, waterline=64 << 20,
                 view_seconds=120, hook=None):
        self.path = Path(directory)
        try:
            self.path.mkdir()
        except FileExistsError:
            pass
        else:
            parent = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(parent)
            finally:
                os.close(parent)
        self.capacity = integer(capacity, 1024, 128 << 20)
        self.waterline = min(integer(waterline, 1024, 128 << 20), self.capacity)
        self.key_limit = integer(key_limit, 1, 8192)
        if not 0 < view_seconds <= 120:
            raise Error('invalid_view_seconds')
        self.view_seconds = view_seconds
        self.hook = hook or (lambda phase: None)
        self.writer = threading.Lock()
        self.state = threading.Lock()
        self.cache_lock = threading.Lock()
        self.cache = OrderedDict()
        self.refs = Counter()
        self.views = {}
        self.token_prefix = uuid.uuid4().hex
        self.next_token = 0
        self.files = {}
        self.stats = Counter(dict(splits=0, merges=0, borrows=0, root_shrinks=0))
        self.reclaimed = 0
        self.undo_chain = []
        self.undo_log = None
        self.failed = False
        self.closed = False
        self.dirfd = os.open(self.path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            try:
                fcntl.flock(self.dirfd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise Error('busy') from exc
            self._recover()
            self._init_undo()
        except BaseException:
            for fd in self.files.values():
                os.close(fd)
            os.close(self.dirfd)
            raise

    def _init_undo(self):
        """Load the undo window and normalize the journal to a checkpoint."""
        log = UndoLog(self.path)
        chain = log.load_window(self.root.version)
        # A coherent suffix must end at the authoritative version unless the
        # window was explicitly reset at that version (empty chain).
        if chain and chain[-1][1] != self.root.version:
            chain = []
        self.undo_chain = chain
        self.undo_log = log
        # Rewrite stale/ahead/duplicate records left by crashed attempts so
        # the durable journal always matches the recovered authoritative root.
        log.write_checkpoint(self.root.version, self.undo_chain)

    def _inventory(self):
        entries = {}
        with os.scandir(self.path) as listing:
            for entry in listing:
                if len(entries) == 48:
                    raise Corrupt('file_limit')
                info = entry.stat(follow_symlinks=False)
                match = NAME.fullmatch(entry.name)
                if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or
                        (match and int(match[1]) > LIMIT) or
                        (entry.name not in ('ROOT', 'ROOT.tmp', 'UNDO', 'UNDO.tmp') and not match)):
                    raise Corrupt('unexpected_entry')
                entries[entry.name] = info.st_size
        if sum(entries.values()) > self.capacity:
            raise Corrupt('directory_size_limit')
        return entries

    def _recover(self):
        entries = self._inventory()
        if not entries:
            root = Root(1, 0, 0, 0, FRAME.size + 32)
            self._budget(root, b'', bytes(root.wal), True, self.capacity)
            self._commit(root, b'', frame(0, 0, 1, b'', 0, ()), True, False)
            self.root, self.total, self.keys, self.height = root, 0, 0, 0
            return
        if entries.get('ROOT') != ROOT.size+32:
            raise Corrupt('missing_or_short_root')
        raw = (self.path/'ROOT').read_bytes()
        if digest(raw[:-32]) != raw[-32:]:
            raise Corrupt('root_checksum')
        magic, *fields = ROOT.unpack(raw[:-32])
        root = Root(*fields)
        if (magic != b'RMR1' or not 1 <= root.generation <= LIMIT or root.version > LIMIT
                or root.page > root.end or root.wal < FRAME.size+32):
            raise Corrupt('root_format')
        for name in entries:
            match = NAME.fullmatch(name)
            if match and int(match[1]) > root.generation+1:
                raise Corrupt('unexpected_generation')
        pages, wal = self._paths(root.generation)
        if entries.get(pages.name, -1) < root.end * SIZE or entries.get(wal.name, -1) < root.wal:
            raise Corrupt('committed_truncation')
        fd = os.open(pages, os.O_RDONLY)
        self.files[root.generation] = fd

        def read(number):
            if not 0 < number <= root.end:
                raise Corrupt('page_range')
            return decode(os.pread(fd, SIZE, (number-1)*SIZE), number)

        with wal.open('rb') as log:
            version, end, page = None, 0, 0
            while log.tell() < root.wal:
                remaining = root.wal - log.tell()
                header = log.read(FRAME.size)
                if len(header) != FRAME.size:
                    raise Corrupt('wal_header')
                magic, size, before, after, start, stop, page, expected, count = FRAME.unpack(header)
                if (magic != b'RMW1' or count > 32 or size != FRAME.size+count*DELTA.size+32
                        or size > min(remaining, MAX_FRAME) or start != end+1 or not start <= stop <= root.end+1
                        or page >= stop or after > LIMIT or stop-start > 2048):
                    raise Corrupt('wal_range')
                payload = log.read(size-FRAME.size)
                if digest(header+payload[:-32]) != payload[-32:]:
                    raise Corrupt('wal_checksum')
                if version is None:
                    if count or before != after or page != stop-1:
                        raise Corrupt('checkpoint')
                elif (not count or before != version or after != before+1
                      or any(delta == 0 for _, delta in DELTA.iter_unpack(payload[:-32]))
                      or (stop > start and page != stop-1)):
                    raise Corrupt('wal_chain')
                checksum = hashlib.sha256()
                appended = {}
                for number in range(start, stop):
                    raw = os.pread(fd, SIZE, (number-1)*SIZE)
                    appended[number] = decode(raw, number)
                    checksum.update(raw)
                if checksum.digest() != expected:
                    raise Corrupt('wal_page_binding')
                if appended:
                    reached = set()
                    pending = [page]
                    while pending:
                        number = pending.pop()
                        if number < start:
                            continue
                        if number in reached or number not in appended:
                            raise Corrupt('wal_candidate_reference')
                        reached.add(number)
                        node = appended[number]
                        if node.level:
                            pending.extend(row[1] for row in node.items)
                    if len(reached) != len(appended):
                        raise Corrupt('wal_unreachable_candidate')
                version, end = after, stop-1
            if (version, end, page) != (root.version, root.end, root.page):
                raise Corrupt('root_wal_binding')

        seen = set()
        def walk(number, top=False):
            if number in seen or len(seen) >= 1024:
                raise Corrupt('tree_workspace_or_duplicate')
            seen.add(number)
            node = read(number)
            if len(node.items) < (2 if top and node.level else 1 if top else MIN):
                raise Corrupt('occupancy')
            if not node.level:
                return node.items[0][0], node.items[-1][0], sum(row[1] for row in node.items), len(node.items), 1
            first = last = None
            total = keys = 0
            for boundary, child, weight in node.items:
                lo, hi, amount, distinct, height = walk(child)
                if (last is not None and last >= lo) or hi != boundary or amount != weight or height != node.level:
                    raise Corrupt('subtree_metadata')
                if first is None:
                    first = lo
                last = hi
                total += amount
                keys += distinct
            return first, last, total, keys, node.level+1

        _, _, total, keys, height = walk(root.page, True) if root.page else (None, None, 0, 0, 0)
        if keys > self.key_limit:
            raise Corrupt('key_limit')
        # No mutations to existing files precede complete validation.
        for path, size in ((pages, root.end*SIZE), (wal, root.wal)):
            if entries[path.name] != size:
                with path.open('r+b', buffering=0) as file:
                    file.truncate(size)
                    os.fsync(file.fileno())
        keep = {'ROOT', pages.name, wal.name, 'UNDO'}
        for name in entries.keys() - keep:
            (self.path/name).unlink()
            self.reclaimed += entries[name]
        os.fsync(self.dirfd)
        self.root, self.total, self.keys, self.height = root, total, keys, height

    def _paths(self, generation):
        return self.path/f'g{generation}.pages', self.path/f'g{generation}.wal'

    def _budget(self, root, data, log, new, limit):
        entries = self._inventory()
        names = ['ROOT.tmp', *(p.name for p in self._paths(root.generation))]
        if not entries:
            names.append('ROOT')
        if len(set(entries).union(names)) > 48 or sum(entries.values())+len(data)+len(log)+len(root.encode()) > limit:
            raise Error('quota')
        if new and any(p.name in entries for p in self._paths(root.generation)):
            raise Error('generation_exists')

    def _commit(self, root, data, log, new, eligible, phase=None):
        pages, wal = self._paths(root.generation)
        phase = phase or ('compact' if new else 'apply')
        try:
            with wal.open('xb' if new else 'ab', buffering=0) as file:
                if eligible and not new:
                    midpoint = len(log)//2
                    append(file, log[:midpoint])
                    self.hook('apply_partial_wal')
                    append(file, log[midpoint:])
                else:
                    append(file, log)
                os.fsync(file.fileno())
            with pages.open('xb' if new else 'ab', buffering=0) as file:
                append(file, data)
                os.fsync(file.fileno())
            if new:
                os.fsync(self.dirfd)
                self.files[root.generation] = os.open(pages, os.O_RDONLY)
            temp = self.path/'ROOT.tmp'
            with temp.open('xb', buffering=0) as file:
                append(file, root.encode())
                os.fsync(file.fileno())
            if eligible:
                self.hook(phase+'_before_root')
            os.replace(temp, self.path/'ROOT')
            os.fsync(self.dirfd)
            if eligible:
                self.hook(phase+'_durable')
        except BaseException as exc:
            with self.state:
                self.failed = True
            raise Unknown('result_unknown') from exc

    def _read(self, generation, number, metrics=None):
        key = generation, number
        with self.cache_lock:
            cached = self.cache.get(key)
            if cached is not None:
                self.cache.move_to_end(key)
                if metrics is not None:
                    metrics['cache_hits'] += 1
                return cached
        if metrics is not None:
            metrics['page_reads'] += 1
        fd = self.files[generation]
        page = decode(os.pread(fd, SIZE, (number-1)*SIZE), number)
        with self.cache_lock:
            self.cache[key] = page
            if len(self.cache) > 512:
                self.cache.popitem(last=False)
        return page

    def clear_cache(self):
        with self.cache_lock:
            self.cache.clear()

    def _check(self):
        if self.failed or self.closed:
            raise Error('unavailable')

    def _publish(self, root, total, keys, height, changes=None):
        with self.state:
            self.root, self.total, self.keys, self.height = root, total, keys, height
            if changes:
                self.stats.update(changes)

    def apply(self, expected, changes, *, deadline=float('inf')):
        expected = integer(expected, 0)
        if not isinstance(changes, list) or not 1 <= len(changes) <= 32:
            raise Error('invalid_batch')
        rows = []
        for row in changes:
            if not isinstance(row, (list, tuple)) or len(row) != 2:
                raise Error('invalid_delta')
            key, delta = map(integer, row)
            if not delta:
                raise Error('zero_delta')
            rows.append((key, delta))
        with self.writer:
            self._check()
            deadline_check(deadline)
            old = self.root
            if expected != old.version:
                raise Error('version_conflict')
            if expected == LIMIT:
                raise Error('version_exhausted')
            edit = Edit(lambda num: self._read(old.generation, num))
            number, total, keys = old.page, self.total, self.keys
            for key, delta in rows:
                number, total, keys = edit.update(number, key, delta, total, keys)
            if keys > self.key_limit:
                raise Error('key_limit')
            height = edit.read(number).level+1 if number else 0
            page, data = edit.materialize(number, old.end+1)
            log = frame(expected, expected+1, old.end+1, data, page, rows)
            root = Root(old.generation, expected+1, page, old.end+len(data)//SIZE, old.wal+len(log))
            self._budget(root, data, log, False, self.waterline)
            deadline_check(deadline)
            # The window record is durable before ROOT publication; recovery
            # reconciles it against the authoritative version on restart.
            self.undo_log.append_commit(expected, expected+1, rows)
            self._commit(root, data, log, False, True)
            self._publish(root, total, keys, height, edit.changes)
            chain = [*self.undo_chain, (expected, expected+1, tuple(rows))]
            if len(chain) > 8:
                chain = chain[-8:]
            self.undo_chain = chain
            self.undo_log.maybe_checkpoint(chain, root.version)
            return dict(version=root.version, total=total)

    def compact(self, *, deadline=float('inf')):
        with self.writer:
            self._check()
            deadline_check(deadline)
            old = self.root
            if old.generation == LIMIT:
                raise Error('generation_exhausted')
            output = []

            def copy(number):
                if len(output) >= 1024:
                    raise Error('compact_workspace')
                deadline_check(deadline)
                node = self._read(old.generation, number)
                if node.level:
                    node = Page(node.level, tuple((key, copy(child), weight)
                                                  for key, child, weight in node.items))
                new = len(output)+1
                output.append(encode(new, node))
                return new

            page = copy(old.page) if old.page else 0
            data = b''.join(output)
            log = frame(old.version, old.version, 1, data, page, ())
            root = Root(old.generation+1, old.version, page, len(output), len(log))
            self._budget(root, data, log, True, self.capacity)
            deadline_check(deadline)
            self._commit(root, data, log, True, True)
            self._publish(root, self.total, self.keys, self.height)
            self._collect()
            return dict(version=root.version, generation=root.generation)

    def undo(self, expected, target, *, deadline=float('inf')):
        """Restore the multiset to the content of ``target``.

        ``expected`` must equal the current logical version.  ``target`` must
        be an older version reachable through the sliding window of at most
        eight ordinary commits.  The restored tree is published as a new
        generation through the same durable sequence as compaction; the new
        logical version is ``expected + 1`` and the undo window resets.
        """
        expected = integer(expected, 0)
        if type(target) is not int or not 0 <= target <= LIMIT:
            raise Error('invalid_version')
        with self.writer:
            self._check()
            deadline_check(deadline)
            old = self.root
            if expected != old.version:
                raise Error('version_conflict')
            if target >= old.version:
                raise Error('invalid_target')
            chain = self.undo_chain
            # Reachable targets are every version from the oldest retained
            # commit's before-version up to current-1.  Eight retained commits
            # therefore make exactly eight ordinary commits reversible.
            if not chain or target < chain[0][0]:
                raise Error('undo_expired')
            chosen = [entry for entry in chain if entry[0] >= target]
            if not chosen or chosen[0][0] != target:
                raise Error('undo_expired')

            # Aggregate the net inverse delta per key.  One row per key keeps
            # every intermediate count at the non-negative target count.
            inverse = {}
            for _before, _after, rows in chosen:
                for key, delta in rows:
                    inverse[key] = inverse.get(key, 0) - delta
            inv_rows = sorted((key, delta) for key, delta in inverse.items() if delta)

            edit = Edit(lambda number: self._read(old.generation, number))
            number, total, keys = old.page, self.total, self.keys
            for key, delta in inv_rows:
                deadline_check(deadline)
                number, total, keys = edit.update(number, key, delta, total, keys)
            if keys > self.key_limit:
                raise Error('key_limit')
            height = edit.read(number).level + 1 if number else 0

            # Publish the restored content as a complete reachable snapshot in
            # a fresh generation (same boundary/validation story as compact).
            output = []

            def copy_ref(ref):
                if len(output) >= 1024:
                    raise Error('compact_workspace')
                deadline_check(deadline)
                node = edit.read(ref) if ref < 0 else self._read(old.generation, ref)
                if node.level:
                    node = Page(node.level, tuple((key, copy_ref(child), weight)
                                                  for key, child, weight in node.items))
                new = len(output) + 1
                output.append(encode(new, node))
                return new

            page = copy_ref(number) if number else 0
            data = b''.join(output)
            new_version = old.version + 1
            if new_version > LIMIT or old.generation == LIMIT:
                raise Error('version_exhausted')
            log = frame(new_version, new_version, 1, data, page, ())
            root = Root(old.generation + 1, new_version, page, len(output), len(log))
            self._budget(root, data, log, True, self.capacity)
            deadline_check(deadline)
            # The reset marker is durable before ROOT switches; recovery honours
            # it only once the authoritative root reaches new_version.
            self.undo_log.append_reset(new_version)
            self._commit(root, data, log, True, True, phase='undo')
            self._publish(root, total, keys, height, edit.changes)
            self.undo_chain = []
            self.undo_log.write_checkpoint(root.version, [])
            self._collect()
            return dict(version=root.version, total=total, target=target,
                        commits=len(chosen), changed=len(inv_rows))

    def _expire(self):
        now = time.monotonic()
        for token, (_, root, _, expiry) in list(self.views.items()):
            if expiry <= now:
                del self.views[token]
                self._unref(root.generation)

    def _unref(self, generation):
        self.refs[generation] -= 1
        if self.refs[generation] == 0:
            del self.refs[generation]

    def pin(self, owner):
        with self.state:
            self._check()
            self._expire()
            if len(self.views) == 6:
                raise Error('view_limit')
            self.next_token += 1
            token = f'{self.token_prefix}.{self.next_token}'
            self.views[token] = (owner, self.root, self.total, time.monotonic()+self.view_seconds)
            self.refs[self.root.generation] += 1
            return dict(handle=token, version=self.root.version, total=self.total)

    def release(self, owner, token):
        with self.state:
            _, root, _, _ = self._view(owner, token)
            del self.views[token]
            self._unref(root.generation)
        return {}

    def disconnect(self, owner):
        with self.state:
            for token, (current, root, _, _) in list(self.views.items()):
                if owner is current:
                    del self.views[token]
                    self._unref(root.generation)

    def _view(self, owner, token):
        self._expire()
        if type(token) is not str or token not in self.views or self.views[token][0] is not owner:
            raise Error('invalid_view')
        return self.views[token]

    @contextmanager
    def _reading(self, owner, token):
        with self.state:
            self._check()
            _, root, total, _ = self._view(owner, token)
            self.refs[root.generation] += 1
        try:
            yield root, total
        finally:
            with self.state:
                self._unref(root.generation)

    def read(self, owner, op, request, *, deadline=float('inf')):
        with self._reading(owner, request.get('handle')) as (root, total):
            metrics = dict(page_reads=0, cache_hits=0)

            def read_page(number):
                deadline_check(deadline)
                return self._read(root.generation, number, metrics)

            out = query(read_page, root.page, op, request, total)
            deadline_check(deadline)
            return dict(out, version=root.version, **metrics)

    def _collect(self):
        with self.state:
            self._expire()
            dead = self.files.keys() - self.refs.keys() - {self.root.generation}
        reclaimed = 0
        try:
            for generation in dead:
                for path in self._paths(generation):
                    size = path.stat().st_size
                    path.unlink()
                    reclaimed += size
                os.close(self.files.pop(generation))
            if dead:
                os.fsync(self.dirfd)
                with self.cache_lock:
                    for key in list(self.cache):
                        if key[0] in dead:
                            del self.cache[key]
        except OSError as exc:
            with self.state:
                self.failed = True
            raise Unknown('result_unknown') from exc
        with self.state:
            self.reclaimed += reclaimed

    def maintain(self):
        if self.writer.acquire(blocking=False):
            try:
                if not self.failed and not self.closed:
                    self._collect()
            finally:
                self.writer.release()

    def status(self):
        with self.state:
            self._check()
            self._expire()
            root = self.root
            chain = self.undo_chain
            out = dict(version=root.version, generation=root.generation, height=self.height,
                       total=self.total, keys=self.keys, pinned=len(self.views),
                       reclaimed_bytes=self.reclaimed, page_end=root.end*SIZE, wal_end=root.wal,
                       undo_commits=len(chain),
                       undo_oldest=chain[0][0] if chain else root.version,
                       undo_limit=8,
                       **self.stats)
        sizes = {}
        for index, path in enumerate(self.path.iterdir()):
            if index == 48:
                raise Error('file_limit')
            try:
                sizes[path.name] = path.stat().st_size
            except FileNotFoundError:
                continue
        out['bytes'] = sum(sizes.values())
        current = {'ROOT', 'UNDO', *(p.name for p in self._paths(root.generation))}
        out['pending_bytes'] = sum(size for name, size in sizes.items() if name not in current)
        return out

    def close(self):
        with self.writer, self.state:
            if self.closed:
                return
            if sum(self.refs.values()) != len(self.views):
                raise Error('active_readers')
            self.closed = True
            self.views.clear()
            self.refs.clear()
            for fd in self.files.values():
                os.close(fd)
            self.files.clear()
            os.close(self.dirfd)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
