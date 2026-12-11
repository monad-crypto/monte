"""Expire only closed, finalized Avro event segments in an explicitly owned root."""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import stat
import time

from .avro_header import read_avro_metadata_stream

FINALIZED = re.compile(r'^(\d{19})_(\d{19})\.avro$')
VENUES = frozenset('binance bitget bybit cdc coinbase gate hellotrade hyperliquid kraken kucoin lighter okx upbit kuru2'.split())
PROTECTED = frozenset(('fixtures', 'fixture', 'snapshots', 'snapshot'))


def open_file_inodes(proc: Path = Path('/proc'), max_processes=8192, max_fds=200000):
    """No file contents are read. Incomplete visibility fails closed."""
    result = set()
    processes = descriptors = 0
    for process in proc.iterdir():
        if not process.name.isdigit():
            continue
        processes += 1
        if processes > max_processes:
            raise RuntimeError('open-file process scan limit reached')
        try:
            with os.scandir(process/'fd') as entries:
                for entry in entries:
                    descriptors += 1
                    if descriptors > max_fds:
                        raise RuntimeError('open-file descriptor scan limit reached')
                    try:
                        info = os.stat(entry.path)
                        result.add((info.st_dev, info.st_ino))
                    except FileNotFoundError:
                        pass  # A process closed the descriptor during the scan.
        except FileNotFoundError:
            pass  # A process exited.
    return result


class HeaderBudget:
    def __init__(self, stream, limit=1024**2):
        self.stream, self.remaining = stream, limit

    def read(self, length):
        if length < 0 or length > self.remaining:
            raise ValueError('Avro header exceeds bounded read budget')
        data = self.stream.read(length)
        self.remaining -= len(data)
        return data


@contextmanager
def directory_fd(root_fd, parts):
    descriptor = os.dup(root_fd)
    try:
        for part in parts:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=descriptor)
            os.close(descriptor)
            descriptor = child
        yield descriptor
    finally:
        os.close(descriptor)


def sweep(root: Path, *, now_ns=None, hours=6, apply=False, open_inodes=None,
          max_entries=100000, max_delete=5000, max_seconds=20):
    """Plan/apply expiry under one root lock; never truncate history to meet size."""
    now_ns = time.time_ns() if now_ns is None else now_ns
    root = Path(root).absolute()
    if root.resolve(strict=True) != root or root.is_symlink():
        raise ValueError('owned root must be a real absolute directory, without symlink ancestors')
    if not 0 < hours <= 168:
        raise ValueError('retention hours must be in (0,168]')
    cutoff = now_ns-int(hours*3600*10**9)
    result = dict(root=str(root), at_ns=now_ns, cutoff_ns=cutoff, retention_hours=hours,
                  apply=apply, scanned=0, planned_count=0, planned_bytes=0,
                  deleted_count=0, deleted_bytes=0, skipped={}, error_count=0, errors=[])
    def record_error(message):
        result['error_count'] += 1
        if len(result['errors']) < 100:
            result['errors'].append(message)
    skipped = Counter()
    plans, retained = [], []
    started = time.monotonic()
    root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    lock_fd = os.open('.retention.lock', os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600, dir_fd=root_fd)
    try:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            result['status'] = 'busy'
            return result
        opened = open_file_inodes() if open_inodes is None else open_inodes
        for folder, dirs, files, parent_fd in os.fwalk('.', dir_fd=root_fd, follow_symlinks=False):
            dirs[:] = [d for d in dirs if d not in PROTECTED and not d.startswith('.')
                       and stat.S_ISDIR(os.stat(d, dir_fd=parent_fd, follow_symlinks=False).st_mode)]
            parts = Path(folder).parts
            for name in files:
                result['scanned'] += 1
                if result['scanned'] > max_entries or time.monotonic()-started > max_seconds:
                    raise RuntimeError('retention scan budget reached; no deletions applied')
                match = FINALIZED.fullmatch(name)
                if not match or not parts or parts[0] not in VENUES or 'events' not in parts or len(parts) < 6:
                    skipped['not_owned_finalized_event'] += 1
                    continue
                start, end = map(int, match.groups())
                if not 0 < start < end <= now_ns:
                    skipped['invalid_window'] += 1
                    continue
                try:
                    date = datetime.fromtimestamp(start/1e9, timezone.utc)
                    if tuple(parts[-3:]) != (f'{date.year:04}', f'{date.month:02}', f'{date.day:02}'):
                        skipped['date_mismatch'] += 1
                        continue
                    info = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
                    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                        skipped['symlink_or_linked_or_nonregular'] += 1
                        continue
                    retained.append((end, info.st_size, info.st_dev, info.st_ino))
                    if end > cutoff:
                        continue
                    if (info.st_dev, info.st_ino) in opened:
                        skipped['open_file'] += 1
                        continue
                    descriptor = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=parent_fd)
                    with os.fdopen(descriptor, 'rb') as stream:
                        metadata = read_avro_metadata_stream(HeaderBudget(stream))
                    if int(metadata.get('window_start_ns', b'0')) != start or int(metadata.get('window_end_ns', b'0')) < end or metadata.get('dataset_kind') != b'events':
                        skipped['header_mismatch'] += 1
                        continue
                    plans.append((parts, name, info, end))
                except FileNotFoundError:
                    skipped['changed_during_scan'] += 1
                except (OSError, ValueError) as error:
                    record_error(f'{Path(folder)/name}: {error}')
        result['planned_count'] = len(plans)
        result['planned_bytes'] = sum(info.st_size for _, _, info, _ in plans)
        deleted_ends = []
        deleted_inodes = set()
        if apply:
            # Recheck open handles after planning, immediately before unlinking.
            opened = open_file_inodes() if open_inodes is None else open_inodes
            for parts, name, before, end in plans[:max_delete]:
                if time.monotonic()-started > max_seconds:
                    skipped['delete_time_budget'] += 1
                    break
                try:
                    with directory_fd(root_fd, parts) as parent_fd:
                        current = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
                        if (current.st_dev, current.st_ino, current.st_size, current.st_mtime_ns, current.st_nlink) != (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, 1):
                            skipped['changed_before_delete'] += 1
                            continue
                        if (current.st_dev, current.st_ino) in opened:
                            skipped['open_file'] += 1
                            continue
                        os.unlink(name, dir_fd=parent_fd)
                        result['deleted_count'] += 1
                        result['deleted_bytes'] += current.st_size
                        deleted_ends.append(end)
                        deleted_inodes.add((current.st_dev,current.st_ino))
                except FileNotFoundError:
                    skipped['changed_before_delete'] += 1
                except OSError as error:
                    record_error(f'{Path(*parts)/name}: {error}')
        result.update(status='ok' if not result['errors'] else 'attention',
                      oldest_end_ns=min((x[0] for x in retained if (x[2],x[3]) not in deleted_inodes), default=None),
                      newest_end_ns=max((x[0] for x in retained if (x[2],x[3]) not in deleted_inodes), default=None),
                      oldest_deleted_end_ns=min(deleted_ends, default=None),
                      newest_deleted_end_ns=max(deleted_ends, default=None), skipped=dict(skipped))
        return result
    except (OSError, RuntimeError) as error:
        result.update(status='error', skipped=dict(skipped))
        record_error(str(error))
        return result
    finally:
        os.close(lock_fd)
        os.close(root_fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--hours', type=float, default=6)
    parser.add_argument('--apply', action='store_true', help='Delete eligible expired segments; default is dry-run')
    args = parser.parse_args()
    result = sweep(args.root, hours=args.hours, apply=args.apply)
    print(json.dumps(result, sort_keys=True))
    return 0 if result['status'] in ('ok', 'busy') else 1


if __name__ == '__main__':
    raise SystemExit(main())
