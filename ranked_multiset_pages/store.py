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

from .tree import (Corrupt, Edit, Error, LIMIT, MAX, MIN, Page, SIZE, claim_range,
                   deadline_check, decode, encode, integer, query)

ROOT = struct.Struct('<4s5Q')
FRAME = struct.Struct('<4s6Q32sB')
DELTA = struct.Struct('<qq')
BATCH_MAGIC = b'RMB1'
BATCH_LEN = struct.Struct('<Q')
BATCH_HEAD = struct.Struct('<QH')
BATCH_COUNT = struct.Struct('<H')
BATCH_ITEM = struct.Struct('<qQ')
MAX_FRAME = FRAME.size + 32 * DELTA.size + 32
MAX_BATCH_KEYS = 32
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

    def encode(self, tail=b''):
        body = ROOT.pack(b'RMR1', self.generation, self.version, self.page, self.end, self.wal)
        return body + digest(body) + tail


@dataclass(frozen=True)
class Batch:
    """A directory-global claimed batch.  Items are ascending ``(key, taken)``."""
    bid: str
    version: int
    items: tuple

    def encode(self):
        bid = self.bid.encode('ascii')
        if not bid or len(bid) > 65535 or not 1 <= len(self.items) <= MAX_BATCH_KEYS:
            raise Error('invalid_batch_record')
        payload = BATCH_HEAD.pack(self.version, len(bid)) + bid
        payload += BATCH_COUNT.pack(len(self.items))
        payload += b''.join(BATCH_ITEM.pack(key, count) for key, count in self.items)
        return BATCH_MAGIC + BATCH_LEN.pack(len(payload)) + payload + digest(payload)


def parse_batch_tail(tail):
    """Validate and decode the optional batch trailer appended to an authoritative ROOT."""
    if len(tail) < len(BATCH_MAGIC) + BATCH_LEN.size + 32:
        raise Corrupt('batch_record')
    if tail[:len(BATCH_MAGIC)] != BATCH_MAGIC:
        raise Corrupt('batch_magic')
    (length,) = BATCH_LEN.unpack_from(tail, len(BATCH_MAGIC))
    body_start = len(BATCH_MAGIC) + BATCH_LEN.size
    if body_start + length + 32 != len(tail):
        raise Corrupt('batch_length')
    payload = tail[body_start:body_start + length]
    checksum = tail[body_start + length:]
    if digest(payload) != checksum:
        raise Corrupt('batch_checksum')
    try:
        version, id_len = BATCH_HEAD.unpack_from(payload, 0)
        pos = BATCH_HEAD.size
        bid = payload[pos:pos + id_len].decode('ascii')
        pos += id_len
        (count,) = BATCH_COUNT.unpack_from(payload, pos)
        pos += BATCH_COUNT.size
        items = tuple(BATCH_ITEM.unpack_from(payload, pos + BATCH_ITEM.size * i)
                      for i in range(count))
    except (UnicodeDecodeError, struct.error) as exc:
        raise Corrupt('batch_record') from exc
    if (not bid or not 1 <= version <= LIMIT or not 1 <= count <= MAX_BATCH_KEYS
            or pos + BATCH_ITEM.size * count != len(payload)):
        raise Corrupt('batch_record')
    previous = None
    for key, taken in items:
        if not 1 <= taken <= LIMIT or (previous is not None and key <= previous):
            raise Corrupt('batch_items')
        previous = key
    return Batch(bid, version, items)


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
        self.batch = None
        self.stats = Counter(dict(splits=0, merges=0, borrows=0, root_shrinks=0))
        self.reclaimed = 0
        self.failed = False
        self.closed = False
        self.dirfd = os.open(self.path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            try:
                fcntl.flock(self.dirfd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise Error('busy') from exc
            self._recover()
        except BaseException:
            for fd in self.files.values():
                os.close(fd)
            os.close(self.dirfd)
            raise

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
                        (entry.name not in ('ROOT', 'ROOT.tmp') and not match)):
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
        root_record_size = ROOT.size + 32
        root_size = entries.get('ROOT')
        if root_size is None or root_size < root_record_size:
            raise Corrupt('missing_or_short_root')
        raw = (self.path/'ROOT').read_bytes()
        if len(raw) != root_size or digest(raw[:ROOT.size]) != raw[ROOT.size:root_record_size]:
            raise Corrupt('root_checksum')
        magic, *fields = ROOT.unpack(raw[:ROOT.size])
        root = Root(*fields)
        if (magic != b'RMR1' or not 1 <= root.generation <= LIMIT or root.version > LIMIT
                or root.page > root.end or root.wal < FRAME.size+32):
            raise Corrupt('root_format')
        batch = parse_batch_tail(raw[root_record_size:]) if root_size > root_record_size else None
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
        keep = {'ROOT', pages.name, wal.name}
        for name in entries.keys() - keep:
            (self.path/name).unlink()
            self.reclaimed += entries[name]
        os.fsync(self.dirfd)
        self.root, self.total, self.keys, self.height = root, total, keys, height
        self.batch = batch

    def _paths(self, generation):
        return self.path/f'g{generation}.pages', self.path/f'g{generation}.wal'

    def _budget(self, root, data, log, new, limit, tail=b''):
        entries = self._inventory()
        names = ['ROOT.tmp', *(p.name for p in self._paths(root.generation))]
        if not entries:
            names.append('ROOT')
        if len(set(entries).union(names)) > 48 or sum(entries.values())+len(data)+len(log)+len(root.encode(tail)) > limit:
            raise Error('quota')
        if new and any(p.name in entries for p in self._paths(root.generation)):
            raise Error('generation_exists')

    def _root_tail(self, tail):
        if tail is not None:
            return tail
        return self.batch.encode() if self.batch is not None else b''

    def _write_root(self, root, tail, phase, eligible):
        temp = self.path/'ROOT.tmp'
        with temp.open('xb', buffering=0) as file:
            append(file, root.encode(tail))
            os.fsync(file.fileno())
        if eligible:
            self.hook(phase+'_before_root')
        os.replace(temp, self.path/'ROOT')
        os.fsync(self.dirfd)
        if eligible:
            self.hook(phase+'_durable')

    def _commit(self, root, data, log, new, eligible, phase=None, tail=None):
        pages, wal = self._paths(root.generation)
        if phase is None:
            phase = 'compact' if new else 'apply'
        tail = self._root_tail(tail)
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
            self._write_root(root, tail, phase, eligible)
        except BaseException as exc:
            with self.state:
                self.failed = True
            raise Unknown('result_unknown') from exc

    def _commit_root_only(self, root, tail, phase, *, deadline=float('inf')):
        """Atomically replace ROOT without touching the tree WAL/pages (settle)."""
        deadline_check(deadline)
        try:
            self._write_root(root, tail, phase, True)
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

    _UNSET = object()

    def _publish(self, root, total, keys, height, changes=None, batch=_UNSET):
        with self.state:
            self.root, self.total, self.keys, self.height = root, total, keys, height
            if batch is not self._UNSET:
                self.batch = batch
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
            tail = self.batch.encode() if self.batch is not None else b''
            self._budget(root, data, log, False, self.waterline, tail)
            deadline_check(deadline)
            self._commit(root, data, log, False, True, tail=tail)
            self._publish(root, total, keys, height, edit.changes)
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
            tail = self.batch.encode() if self.batch is not None else b''
            self._budget(root, data, log, True, self.capacity, tail)
            deadline_check(deadline)
            self._commit(root, data, log, True, True, tail=tail)
            self._publish(root, self.total, self.keys, self.height)
            self._collect()
            return dict(version=root.version, generation=root.generation)

    def claim(self, expected, start, count, *, deadline=float('inf')):
        """Claim the contiguous expanded ordinal range ``[start, start+count)``.

        Decrements the claimed multiplicities in one durable version and records
        the batch inside the authoritative ROOT record so decrement and batch
        become visible together and survive restart.  At most 32 distinct keys.
        """
        expected = integer(expected, 0)
        start = integer(start, 0)
        count = integer(count, 1)
        with self.writer:
            self._check()
            deadline_check(deadline)
            if self.batch is not None:
                raise Error('batch_pending')
            old = self.root
            if expected != old.version:
                raise Error('version_conflict')
            if expected == LIMIT:
                raise Error('version_exhausted')
            claimed = claim_range(lambda number: self._read(old.generation, number),
                                  old.page, start, count, self.total, MAX_BATCH_KEYS)
            rows = [(key, -taken) for key, taken in claimed]
            edit = Edit(lambda number: self._read(old.generation, number))
            number, total, keys = old.page, self.total, self.keys
            for key, delta in rows:
                number, total, keys = edit.update(number, key, delta, total, keys)
            if keys > self.key_limit:
                raise Error('key_limit')
            height = edit.read(number).level+1 if number else 0
            page, data = edit.materialize(number, old.end+1)
            after = expected+1
            log = frame(expected, after, old.end+1, data, page, rows)
            root = Root(old.generation, after, page, old.end+len(data)//SIZE, old.wal+len(log))
            batch = Batch(uuid.uuid4().hex, after, claimed)
            tail = batch.encode()
            self._budget(root, data, log, False, self.waterline, tail)
            deadline_check(deadline)
            self._commit(root, data, log, False, True, phase='claim', tail=tail)
            self._publish(root, total, keys, height, edit.changes, batch=batch)
            return dict(version=after, batch=batch.bid,
                        items=[[key, taken] for key, taken in claimed])

    def batch_view(self):
        """Return the directory's current pending batch, independent of connection."""
        with self.state:
            self._check()
            self._expire()
            batch = self.batch
            if batch is None:
                return dict(batch=None)
            return dict(batch=dict(id=batch.bid, version=batch.version,
                                  items=[[key, count] for key, count in batch.items]))

    def pending(self):
        """Directory-global pending batch view (alias for :meth:`batch_view`)."""
        return self.batch_view()

    def settle_batch(self, bid, *, deadline=float('inf')):
        """Clear the pending batch by id without changing the set or version."""
        if type(bid) is not str:
            raise Error('unknown_batch')
        with self.writer:
            self._check()
            deadline_check(deadline)
            batch = self.batch
            if batch is None or batch.bid != bid:
                raise Error('unknown_batch')
            root = self.root
            self._commit_root_only(root, b'', 'settle', deadline=deadline)
            self._publish(root, self.total, self.keys, self.height, batch=None)
            return dict(settled=bid, version=root.version)

    def settle(self, bid, *, deadline=float('inf')):
        """Settle a batch by id (alias for :meth:`settle_batch`)."""
        return self.settle_batch(bid, deadline=deadline)

    def return_batch(self, bid, *, deadline=float('inf')):
        """Add the claimed multiplicities back to the current set and clear the batch.

        Runs on top of the current logical version (ordinary writes and
        compactions may have advanced it).  Any overflow, key-limit or quota
        rejection leaves the whole batch pending for a retry with the same id.
        """
        if type(bid) is not str:
            raise Error('unknown_batch')
        with self.writer:
            self._check()
            deadline_check(deadline)
            batch = self.batch
            if batch is None or batch.bid != bid:
                raise Error('unknown_batch')
            old = self.root
            rows = [(key, taken) for key, taken in batch.items]
            edit = Edit(lambda number: self._read(old.generation, number))
            number, total, keys = old.page, self.total, self.keys
            try:
                for key, delta in rows:
                    number, total, keys = edit.update(number, key, delta, total, keys)
            except Error as exc:
                if str(exc) == 'invalid_integer':
                    raise Error('multiplicity_overflow') from exc
                raise
            if keys > self.key_limit:
                raise Error('key_limit')
            if old.version == LIMIT:
                raise Error('version_exhausted')
            height = edit.read(number).level+1 if number else 0
            page, data = edit.materialize(number, old.end+1)
            after = old.version+1
            log = frame(old.version, after, old.end+1, data, page, rows)
            root = Root(old.generation, after, page, old.end+len(data)//SIZE, old.wal+len(log))
            self._budget(root, data, log, False, self.waterline, b'')
            deadline_check(deadline)
            self._commit(root, data, log, False, True, phase='return', tail=b'')
            self._publish(root, total, keys, height, edit.changes, batch=None)
            return dict(version=after, returned=bid,
                        items=[[key, taken] for key, taken in batch.items])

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
            out = dict(version=root.version, generation=root.generation, height=self.height,
                       total=self.total, keys=self.keys, pinned=len(self.views),
                       reclaimed_bytes=self.reclaimed, page_end=root.end*SIZE, wal_end=root.wal,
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
        current = {'ROOT', *(p.name for p in self._paths(root.generation))}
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
