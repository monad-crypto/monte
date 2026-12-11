import fcntl
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from monte.market_data.retention import sweep

NOW = 1796954400*10**9  # 2026-12-11 02:00 UTC
HOUR = 3600*10**9


def long(value):
    value = value << 1
    result = bytearray()
    while value > 127:
        result.append((value & 127) | 128)
        value >>= 7
    return bytes(result)+bytes([value])


def segment(root, end, *, start=None, venue='binance'):
    from datetime import datetime, timezone
    start = end-300*10**9 if start is None else start
    date = datetime.fromtimestamp(start/1e9, timezone.utc)
    folder = root/venue/'spot/events/BTCUSDT'/date.strftime('%Y/%m/%d')
    folder.mkdir(parents=True, exist_ok=True)
    path = folder/f'{start}_{end}.avro'
    metadata = {'window_start_ns':str(start),'window_end_ns':str(end),'dataset_kind':'events'}
    data = b'Obj\x01'+long(len(metadata))
    for key,value in metadata.items():
        key,value=key.encode(),value.encode()
        data += long(len(key))+key+long(len(value))+value
    path.write_bytes(data+b'\0'+b'0'*16)
    return path


class MarketDataRetentionTests(unittest.TestCase):
    def test_exact_boundary_and_dry_run_preserve_recent_data(self):
        with TemporaryDirectory() as directory:
            root=Path(directory);old=segment(root,NOW-6*HOUR);new=segment(root,NOW-6*HOUR+1)
            result=sweep(root,now_ns=NOW,open_inodes=set())
            self.assertEqual(result['planned_count'],1);self.assertEqual(result['deleted_count'],0)
            self.assertTrue(old.exists())
            result=sweep(root,now_ns=NOW,apply=True,open_inodes=set())
            self.assertEqual(result['deleted_count'],1);self.assertFalse(old.exists());self.assertTrue(new.exists())
            self.assertEqual(result['deleted_bytes'],result['planned_bytes'])

    def test_open_unfinished_symlink_hardlink_and_foreign_paths_are_not_deleted(self):
        with TemporaryDirectory() as directory:
            root=Path(directory)/'owned';root.mkdir();outside=Path(directory)/'fixture';outside.write_bytes(b'protected')
            opened=segment(root,NOW-7*HOUR);info=opened.stat()
            unfinished=opened.with_name(str(NOW-8*HOUR)+'.avro');unfinished.write_bytes(b'open')
            link=segment(root,NOW-8*HOUR);link.unlink();link.symlink_to(outside)
            hard=segment(root,NOW-9*HOUR);os.link(hard,root/'fixture-hardlink')
            foreign=segment(root,NOW-10*HOUR,venue='fixtures')
            (root/'escape').symlink_to(Path(directory),target_is_directory=True)
            result=sweep(root,now_ns=NOW,apply=True,open_inodes={(info.st_dev,info.st_ino)})
            self.assertEqual(result['deleted_count'],0)
            for path in (opened,unfinished,link,hard,foreign,outside):self.assertTrue(path.exists())
            self.assertEqual(result['skipped']['open_file'],1)

    def test_lock_and_failed_open_file_scan_fail_closed(self):
        with TemporaryDirectory() as directory:
            root=Path(directory);old=segment(root,NOW-7*HOUR)
            with (root/'.retention.lock').open('w') as lock:
                fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
                self.assertEqual(sweep(root,now_ns=NOW,apply=True,open_inodes=set())['status'],'busy')
            with patch('monte.market_data.retention.open_file_inodes',side_effect=PermissionError('cannot inspect process')):
                result=sweep(root,now_ns=NOW,apply=True)
            self.assertEqual(result['status'],'error');self.assertTrue(old.exists())

    def test_bad_header_scan_limit_and_root_symlink_fail_closed(self):
        with TemporaryDirectory() as directory:
            root=Path(directory)/'owned';root.mkdir();old=segment(root,NOW-7*HOUR);old.write_bytes(b'bad')
            result=sweep(root,now_ns=NOW,apply=True,open_inodes=set())
            self.assertEqual(result['status'],'attention');self.assertTrue(old.exists())
            result=sweep(root,now_ns=NOW,apply=True,open_inodes=set(),max_entries=0)
            self.assertEqual(result['status'],'error');self.assertTrue(old.exists())
            link=Path(directory)/'alias';link.symlink_to(root,target_is_directory=True)
            with self.assertRaises(ValueError):sweep(link,now_ns=NOW,apply=True,open_inodes=set())

    def test_file_opened_after_planning_is_skipped(self):
        with TemporaryDirectory() as directory:
            root=Path(directory);old=segment(root,NOW-7*HOUR);info=old.stat()
            with patch('monte.market_data.retention.open_file_inodes',side_effect=[set(),{(info.st_dev,info.st_ino)}]):
                result=sweep(root,now_ns=NOW,apply=True)
            self.assertTrue(old.exists());self.assertEqual(result['deleted_count'],0)
