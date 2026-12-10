"""Immutable count pages and path-copy editing."""
from bisect import bisect_left, bisect_right
from dataclasses import dataclass
import hashlib
import struct
import time

SIZE = 4096
MIN, MAX = 16, 32
LIMIT = (1 << 63) - 1
LOW = -(1 << 63)
HEAD = struct.Struct('<4sBBQH')
LEAF = struct.Struct('<qQ')
BRANCH = struct.Struct('<qQQ')


class Error(Exception):
    pass


class Corrupt(Error):
    pass


def integer(value, lo=LOW, hi=LIMIT):
    if type(value) is not int or not lo <= value <= hi:
        raise Error('invalid_integer')
    return value


@dataclass(frozen=True)
class Page:
    level: int
    items: tuple

    def ref(self, number):
        return self.items[-1][0], number, sum(item[-1] for item in self.items)


def encode(number, page):
    row = BRANCH if page.level else LEAF
    body = HEAD.pack(b'RMP1', 1, page.level, number, len(page.items))
    body += b''.join(row.pack(*item) for item in page.items)
    body = body.ljust(SIZE - 32, b'\0')
    return body + hashlib.sha256(body).digest()


def decode(raw, number):
    if len(raw) != SIZE or hashlib.sha256(raw[:-32]).digest() != raw[-32:]:
        raise Corrupt('page_checksum')
    magic, fmt, level, stored, count = HEAD.unpack_from(raw)
    if magic != b'RMP1' or fmt != 1 or stored != number or level > 3 or not 1 <= count <= MAX:
        raise Corrupt('page_header')
    row = BRANCH if level else LEAF
    end = HEAD.size + count * row.size
    items = tuple(row.iter_unpack(raw[HEAD.size:end]))
    if (any(raw[end:-32]) or any(item[-1] == 0 for item in items)
            or sum(item[-1] for item in items) > LIMIT
            or any(a[0] >= b[0] for a, b in zip(items, items[1:]))
            or (level and any(not 0 < item[1] < number for item in items))):
        raise Corrupt('page_items')
    return Page(level, items)


class Edit:
    def __init__(self, read):
        self.read_old = read
        self.pages = []
        self.changes = dict(splits=0, borrows=0, merges=0, root_shrinks=0)

    def read(self, number):
        return self.pages[-number-1] if number < 0 else self.read_old(number)

    def save(self, level, items):
        if len(self.pages) >= 2048:
            raise Error('candidate_limit')
        page = Page(level, tuple(items))
        self.pages.append(page)
        return page.ref(-len(self.pages))

    def pack(self, level, items):
        if len(items) <= MAX:
            return [self.save(level, items)] if items else []
        self.changes['splits'] += 1
        return [self.save(level, items[:MIN]), self.save(level, items[MIN:])]

    def update(self, number, key, delta, total, keys):
        def descend(page):
            nonlocal total, keys
            items = list(page.items)
            pos = bisect_left(items, (key,))
            if not page.level:
                old = items[pos][1] if pos < len(items) and items[pos][0] == key else 0
                new = integer(old + delta, 0)
                total = integer(total + delta, 0)
                keys += bool(new) - bool(old)
                if old:
                    items.pop(pos)
                if new:
                    items.insert(pos, (key, new))
            else:
                pos = min(pos, len(items) - 1)
                replacement = descend(self.read(items[pos][1]))
                items[pos:pos+1] = replacement
                if len(replacement) == 1 and len(items) > 1:
                    child = self.read(items[pos][1])
                    if len(child.items) < MIN:
                        left = max(0, pos - 1)
                        a, b = (self.read(ref[1]) for ref in items[left:left+2])
                        combined = a.items + b.items
                        if len(combined) >= 2 * MIN:
                            self.changes['borrows'] += 1
                            split = len(combined) // 2
                            fixed = [self.save(child.level, combined[:split]),
                                     self.save(child.level, combined[split:])]
                        else:
                            self.changes['merges'] += 1
                            fixed = [self.save(child.level, combined)]
                        items[left:left+2] = fixed
            return self.pack(page.level, items)

        page = self.read(number) if number else Page(0, ())
        roots = descend(page)
        if not roots:
            return 0, total, keys
        if len(roots) == 2:
            return self.save(page.level + 1, roots)[1], total, keys
        root = self.read(roots[0][1])
        if root.level and len(root.items) == 1:
            self.changes['root_shrinks'] += 1
            return root.items[0][1], total, keys
        return roots[0][1], total, keys

    def materialize(self, root, start):
        data = []
        translated = {}

        def visit(number):
            if number >= 0:
                return number
            if number in translated:
                return translated[number]
            page = self.read(number)
            if page.level:
                page = Page(page.level, tuple((key, visit(child), count)
                                              for key, child, count in page.items))
            new = start + len(data)
            data.append(encode(new, page))
            translated[number] = new
            return new

        return visit(root), b''.join(data)


def query(read, root, op, request, total):
    def bound(items, key, right=False):
        return (bisect_right if right else bisect_left)(items, (key, LIMIT + 1) if right else (key,))

    def rank(key):
        number, offset = root, 0
        while number:
            page = read(number)
            pos = bisect_left(page.items, (key,))
            offset += sum(item[-1] for item in page.items[:pos])
            if not page.level or pos == len(page.items):
                break
            number = page.items[pos][1]
        return offset

    def seek(key, reverse=False, exclusive=False):
        number, path = root, []
        if not number:
            return
        page = read(number)
        while page.level:
            pos = 0 if key is None else min(bisect_left(page.items, (key,)), len(page.items)-1)
            path.append((page, pos))
            page = read(page.items[pos][1])
        items = page.items
        index = (len(items)-1 if reverse else 0) if key is None else (
            bound(items, key, not exclusive)-1 if reverse else bound(items, key, exclusive))
        step = -1 if reverse else 1
        while True:
            while 0 <= index < len(items):
                yield items[index]
                index += step
            while path:
                parent, pos = path.pop()
                pos += step
                if 0 <= pos < len(parent.items):
                    path.append((parent, pos))
                    page = read(parent.items[pos][1])
                    while page.level:
                        pos = len(page.items)-1 if reverse else 0
                        path.append((page, pos))
                        page = read(page.items[pos][1])
                    items = page.items
                    index = len(items)-1 if reverse else 0
                    break
            else:
                return

    if op == 'rank':
        return {'rank': rank(integer(request.get('x')))}
    if op == 'select':
        index = integer(request.get('i'), 0)
        if index >= total:
            raise Error('select_bounds')
        number, offset = root, 0
        while number:
            page = read(number)
            for item in page.items:
                if index < offset + item[-1]:
                    break
                offset += item[-1]
            if not page.level:
                return dict(key=item[0], count=item[1], first=offset)
            number = item[1]
    if op == 'neighbors':
        key = integer(request.get('x'))
        return dict(predecessor=next(seek(key, True, True), None),
                    successor=next(seek(key, False, True), None))
    if op == 'scan':
        lo, hi, after = (integer(request[k]) if k in request else None for k in ('lo', 'hi', 'after'))
        limit = integer(request.get('limit', 128), 1, 128)
        if lo is not None and hi is not None and lo > hi:
            raise Error('reversed_interval')
        exclusive = after is not None and (lo is None or after >= lo)
        rows = []
        for item in seek(after if exclusive else lo, exclusive=exclusive):
            if hi is not None and item[0] > hi:
                break
            rows.append(item)
            if len(rows) > limit:
                break
        more = len(rows) > limit
        rows = rows[:limit]
        return dict(items=rows, has_more=more, after=rows[-1][0] if rows else None)
    raise Error('invalid_operation')


def blocks(read, root):
    """Yield ``(key, multiplicity, first_ordinal)`` for every leaf block in key order."""
    if not root:
        return
    number, path = root, []
    page = read(number)
    while page.level:
        path.append((page, 0))
        page = read(page.items[0][1])
    offset = 0
    items = page.items
    index = 0
    while True:
        while 0 <= index < len(items):
            key, count = items[index]
            yield key, count, offset
            offset += count
            index += 1
        while path:
            parent, pos = path.pop()
            pos += 1
            if 0 <= pos < len(parent.items):
                path.append((parent, pos))
                page = read(parent.items[pos][1])
                while page.level:
                    path.append((page, 0))
                    page = read(page.items[0][1])
                items = page.items
                index = 0
                break
        else:
            return


def claim_range(read, root, start, count, total, max_keys=32):
    """Return ``((key, taken), ...)`` covering ordinals ``[start, start+count)``.

    Ordinals expand each key's multiplicity in ascending key order; a requested
    endpoint may fall inside one key's block.  Raises ``claim_bounds`` when the
    range is not fully inside the expanded multiset and ``claim_keys_limit``
    when more than ``max_keys`` distinct keys intersect the range.
    """
    if type(start) is not int or type(count) is not int or start < 0 or count <= 0:
        raise Error('claim_bounds')
    end = start + count
    if end > total:
        raise Error('claim_bounds')
    rows = []
    taken_total = 0
    for key, block_count, first in blocks(read, root):
        block_end = first + block_count
        if block_end <= start:
            continue
        if first >= end:
            break
        take = min(end, block_end) - max(start, first)
        if take > 0:
            rows.append((key, take))
            taken_total += take
            if len(rows) > max_keys:
                raise Error('claim_keys_limit')
    if taken_total != count:
        raise Error('claim_bounds')
    return tuple(rows)


def deadline_check(deadline):
    if time.monotonic() >= deadline:
        raise Error('timeout')
