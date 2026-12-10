"""Durable generations, root publication and view lifetimes."""
from collections import Counter, OrderedDict, deque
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

ROOT = struct.Struct('<4s5Q')
FRAME = struct.Struct('<4s6Q32sB')
DELTA = struct.Struct('<qq')
JHEAD = struct.Struct('<4s')
JREC = struct.Struct('<QI')
JOURNAL_KEEP = 8
MAX_FRAME = FRAME.size + 32 * DELTA.size + 32
NAME = re.compile(r'g([1-9][0-9]{0,18})\.(pages|wal)')
BATCH_NAME = 'BATCH'
BATCH_TMP = 'BATCH.tmp'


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


def journal_record(version, changes):
    return JREC.pack(version, len(changes)) + b''.join(DELTA.pack(*row) for row in changes)


def journal_encode(records):
    body = JHEAD.pack(b'RMJ1') + b''.join(journal_record(version, changes)
                                          for version, changes in records)
    return body + digest(body)


def journal_decode(raw):
    if len(raw) < JHEAD.size + 32 or digest(raw[:-32]) != raw[-32:]:
        raise Corrupt('journal_checksum')
    if JHEAD.unpack(raw[:JHEAD.size]) != (b'RMJ1',):
        raise Corrupt('journal_header')
    records, pos = [], JHEAD.size
    while pos < len(raw)-32:
        if pos + JREC.size > len(raw)-32:
            raise Corrupt('journal_record')
        version, count = JREC.unpack_from(raw, pos)
        end = pos + JREC.size + count*DELTA.size
        if not 1 <= count <= 32 or end > len(raw)-32 or version < 1:
            raise Corrupt('journal_record')
        changes = list(DELTA.iter_unpack(raw[pos+JREC.size:end]))
        records.append((version, changes))
        pos = end
    if pos != len(raw)-32:
        raise Corrupt('journal_record')
    if len(records) > JOURNAL_KEEP:
        raise Corrupt('journal_window')
    if records and any(b[0] != a[0]+1 for a, b in zip(records, records[1:])):
        raise Corrupt('journal_chain')
    return records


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
        self.batch_ring = deque(maxlen=JOURNAL_KEEP)
        self.bytes_peak = 0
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
                        (entry.name not in ('ROOT', 'ROOT.tmp', BATCH_NAME, BATCH_TMP)
                         and not match)):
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
            self.batch_ring = deque(maxlen=JOURNAL_KEEP)
            self._write_journal()
            self.root, self.total, self.keys, self.height = root, 0, 0, 0
            self.bytes_peak = self._directory_bytes()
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
            wal_batches = []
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
                if count:
                    wal_batches.append((after, list(DELTA.iter_unpack(payload[:-32]))))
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
        if BATCH_TMP in entries:
            (self.path/BATCH_TMP).unlink()
            entries.pop(BATCH_TMP)
        stored = None
        if BATCH_NAME in entries:
            stored = journal_decode((self.path/BATCH_NAME).read_bytes())
        self.batch_ring = self._reconcile_journal(stored, wal_batches, root.version)
        self._write_journal()
        keep = {'ROOT', BATCH_NAME, pages.name, wal.name}
        for name in entries.keys() - keep:
            (self.path/name).unlink()
            self.reclaimed += entries[name]
        os.fsync(self.dirfd)
        self.root, self.total, self.keys, self.height = root, total, keys, height
        self.bytes_peak = self._directory_bytes()

    def _reconcile_journal(self, stored, wal_batches, current_version):
        """Rebuild the eight-batch window, cross-checking durable journal and WAL records."""
        wal = dict(wal_batches[-JOURNAL_KEEP:])
        if stored is None:
            return deque(wal_batches[-JOURNAL_KEEP:], maxlen=JOURNAL_KEEP)
        ring = deque(maxlen=JOURNAL_KEEP)
        stale = False
        for version, changes in stored:
            if version in wal and wal[version] != changes:
                raise Corrupt('journal_binding')
            if ring and version != ring[-1][0]+1:
                stale = True
                break
            ring.append((version, changes))
        if not ring or ring[-1][0] != current_version:
            stale = True
        if stale:
            # Stale or ahead-of-ROOT journal (a crash between journal and ROOT
            # publication, or a pre-journal directory): rebuild from the WAL.
            expected = wal_batches[-JOURNAL_KEEP:]
            if expected and expected[-1][0] != current_version:
                raise Corrupt('journal_gap')
            ring = deque(expected, maxlen=JOURNAL_KEEP)
        for version, changes in ring:
            if wal.get(version, changes) != changes:
                raise Corrupt('journal_binding')
        return ring

    def _write_journal(self):
        temp = self.path/BATCH_TMP
        try:
            with temp.open('xb', buffering=0) as file:
                append(file, journal_encode(list(self.batch_ring)))
                os.fsync(file.fileno())
            self._sample_bytes()
            os.replace(temp, self.path/BATCH_NAME)
            os.fsync(self.dirfd)
            self._sample_bytes()
        except BaseException as exc:
            with self.state:
                self.failed = True
            raise Unknown('result_unknown') from exc

    def _directory_bytes(self):
        total = 0
        with os.scandir(self.path) as listing:
            for entry in listing:
                total += entry.stat(follow_symlinks=False).st_size
        return total

    def _sample_bytes(self):
        total = self._directory_bytes()
        if total > self.bytes_peak:
            self.bytes_peak = total
        return total

    def _paths(self, generation):
        return self.path/f'g{generation}.pages', self.path/f'g{generation}.wal'

    def _budget(self, root, data, log, new, limit, journal_bytes=0):
        entries = self._inventory()
        names = ['ROOT.tmp', BATCH_NAME, BATCH_TMP,
                 *(p.name for p in self._paths(root.generation))]
        if not entries:
            names.append('ROOT')
        # The existing BATCH stays until BATCH.tmp replaces it, so charge the
        # replacement size as an additional coexistence cost.
        overhead = len(root.encode()) + (journal_bytes if BATCH_NAME in entries else 0)
        if (len(set(entries).union(names)) > 48
                or sum(entries.values())+len(data)+len(log)+overhead > limit):
            raise Error('quota')
        if new and any(p.name in entries for p in self._paths(root.generation)):
            raise Error('generation_exists')

    def _commit(self, root, data, log, new, eligible, journal_records=None):
        pages, wal = self._paths(root.generation)
        phase = 'compact' if new else 'apply'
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
            # New pages and any retained old generation coexist here.
            self._sample_bytes()
            if new:
                os.fsync(self.dirfd)
                self.files[root.generation] = os.open(pages, os.O_RDONLY)
            if eligible:
                self.hook(phase+'_before_root')
            # The durable batch window lands before ROOT so an increment can
            # never outlive, or lag, the committed set it describes.
            if journal_records is not None:
                batch_tmp = self.path/BATCH_TMP
                with batch_tmp.open('xb', buffering=0) as file:
                    append(file, journal_encode(journal_records))
                    os.fsync(file.fileno())
                # The stale BATCH and its replacement briefly coexist.
                self._sample_bytes()
                os.replace(batch_tmp, self.path/BATCH_NAME)
                os.fsync(self.dirfd)
                self._sample_bytes()
            temp = self.path/'ROOT.tmp'
            with temp.open('xb', buffering=0) as file:
                append(file, root.encode())
                os.fsync(file.fileno())
            # ROOT.tmp coexists with every managed data file until the rename.
            self._sample_bytes()
            os.replace(temp, self.path/'ROOT')
            os.fsync(self.dirfd)
            self._sample_bytes()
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
            with self.state:
                self.batch_ring.append((root.version, rows))
                journal_records = list(self.batch_ring)
            journal_bytes = len(journal_encode(journal_records))
            self._budget(root, data, log, False, self.waterline, journal_bytes)
            deadline_check(deadline)
            self._commit(root, data, log, False, True, journal_records)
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
            self._budget(root, data, log, True, self.capacity)
            deadline_check(deadline)
            self._commit(root, data, log, True, True)
            self._publish(root, self.total, self.keys, self.height)
            self._collect()
            return dict(version=root.version, generation=root.generation)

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

    def journal(self, request, *, deadline=float('inf')):
        cursor = integer(request.get('after'), 0)
        page_size = integer(request.get('limit'), 1, JOURNAL_KEEP)
        with self.state:
            self._check()
            deadline_check(deadline)
            root = self.root
            ring = list(self.batch_ring)
            latest = root.version
            # A cursor at the oldest window version is still servable: every
            # later batch is present. Only strictly older cursors need resync.
            resume_from = ring[0][0]-1 if ring else latest
        if cursor > latest:
            raise Error('future_version')
        if cursor < resume_from:
            # The durable window cannot rebuild this history; demand a full resync.
            return dict(resync=True, resume_from=resume_from, latest_version=latest,
                        batches=[], has_more=False)
        batches = [dict(version=version, changes=[list(row) for row in changes])
                   for version, changes in ring if cursor < version <= latest]
        page = batches[:page_size]
        return dict(resync=False, resume_from=resume_from, latest_version=latest,
                    batches=page, has_more=len(batches) > len(page))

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
            self._sample_bytes()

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
            resume_from = self.batch_ring[0][0]-1 if self.batch_ring else root.version
            out = dict(version=root.version, generation=root.generation, height=self.height,
                       total=self.total, keys=self.keys, pinned=len(self.views),
                       reclaimed_bytes=self.reclaimed, page_end=root.end*SIZE, wal_end=root.wal,
                       resume_from=resume_from, bytes_peak=self.bytes_peak,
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
        current = {'ROOT', BATCH_NAME, BATCH_TMP, *(p.name for p in self._paths(root.generation))}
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
