#!/usr/bin/env python

import gzip
import os
import subprocess
import sys
import tempfile
import unittest
import yaml
from datetime import datetime
import gppylib.logfilter as lf

class GppylibLogFilterTestCase(unittest.TestCase):
    def test_parse_log_name(self):
        testData = [
            ('gp_era', lf.LogNameInfo('gp_era', None, True)),
            ('startup.log', lf.LogNameInfo('startup.log', None, True)),
            ('gpdb-2023-10-05_090100.csv', lf.LogNameInfo('gpdb-2023-10-05_090100.csv', datetime(2023, 10, 5, 9, 1), True)),
            ('gpdb-2023-10-05_09050.csv', lf.LogNameInfo('gpdb-2023-10-05_09050.csv', datetime(2023, 10, 5, 9, 5), True)),
            ('gpdb-2023-10-05.csv', lf.LogNameInfo('gpdb-2023-10-05.csv', datetime(2023, 10, 5, 0, 0), True)),
            ('gpdb-2023-10-05_09010.csv', lf.LogNameInfo('gpdb-2023-10-05_09010.csv', datetime(2023, 10, 5, 9, 1), True)),
            ('gpdb-23-10-05_09011.csv', lf.LogNameInfo('gpdb-23-10-05_09011.csv', None, True)), # invalid format %Y should have 4 digits
            ('gpdb-2023-1-05_2000.csv', lf.LogNameInfo('gpdb-2023-1-05_2000.csv', datetime(2023, 1, 5, 20, 0), True)),
            ('gpdb-2023-1-5_0000.csv', lf.LogNameInfo('gpdb-2023-1-5_0000.csv', datetime(2023, 1, 5, 0, 0), True)),
        ]

        for testTuple in testData:
            got = lf._parseLogFileName(testTuple[0])
            expected = testTuple[1]
            self.assertEqual(got, expected, '\nEXPECTED:\n%s\nGOT:\n%s' % (yaml.dump(got), yaml.dump(expected)))

    def test_getOrderedLogNameInfoArrByNameTS(self):
        # only file names without timestamp
        fNamesWithoutTS = ['b', 'c', 'a']
        expectedOrderWithoutTS = [
            lf.LogNameInfo('a'), lf.LogNameInfo('b'), lf.LogNameInfo('c'),
        ]
        self.assertEqual(lf._getOrderedLogNameInfoArrByNameTS(fNamesWithoutTS), expectedOrderWithoutTS)

        # only file names with timestamp
        fNamesWithTS = ['gpdb-2023-10-05_090100.csv', 'gpdb-2023-01-05_090100.csv', 'gpdb-2023-2-05_080000.csv']
        expectedOrderWithTS = [
            lf.LogNameInfo('gpdb-2023-01-05_090100.csv', datetime(2023, 1, 5, 9, 1), True),
            lf.LogNameInfo('gpdb-2023-2-05_080000.csv', datetime(2023, 2, 5, 8, 0), True),
            lf.LogNameInfo('gpdb-2023-10-05_090100.csv', datetime(2023, 10, 5, 9, 1), True),
        ]
        self.assertEqual(lf._getOrderedLogNameInfoArrByNameTS(fNamesWithTS), expectedOrderWithTS)

        # combination of file names with and w/o timestamps
        self.assertEqual(
            lf._getOrderedLogNameInfoArrByNameTS(fNamesWithoutTS + fNamesWithTS),
            expectedOrderWithTS + expectedOrderWithoutTS
        )

    def test_getLogInfoArrayByNamesOrderedAndMarkedInTSRange_corner(self):
        fnToTest = lf.getLogInfoArrayByNamesOrderedAndMarkedInTSRange

        ########################
        # empty input
        self.assertEqual([], fnToTest([], None, None))

        ########################
        # test `begin` date: there would be always one file which is not skipped even begin date is
        # greater than it's time stamp
        testArr = ['gpdb-2023-10-05_000000.csv']
        expectedArr = [lf.LogNameInfo('gpdb-2023-10-05_000000.csv', datetime(2023, 10, 5), True)]
        self.assertEqual(expectedArr, fnToTest(testArr, None, None))
        self.assertEqual(expectedArr, fnToTest(testArr, datetime(2023, 10, 5), None))
        self.assertEqual(expectedArr, fnToTest(testArr, datetime(2023, 10, 6), None))

        ########################
        # test `end` date
        self.assertEqual(expectedArr, fnToTest(testArr, None, datetime(2023, 10, 6)))

        expectedArr[0].belongsToTimeRangeFilter = False
        self.assertEqual(expectedArr, fnToTest(testArr, None, datetime(2023, 10, 5)))
        self.assertEqual(expectedArr, fnToTest(testArr, None, datetime(2023, 10, 4)))

        ########################
        # test file that doesn't match time stamp pattern it would be always not skipped
        testArr = ['status.log']
        expectedArr = [lf.LogNameInfo('status.log', None, True)]
        self.assertEqual(expectedArr, fnToTest(testArr, None, None))
        self.assertEqual(expectedArr, fnToTest(testArr, datetime(2023, 10, 5), None))
        self.assertEqual(expectedArr, fnToTest(testArr, None, datetime(2023, 10, 5)))

        ########################
        # test complex queries
        testArr = [
            'gp_era',
            'startup.log',
            'gpdb-2023-10-05_090100.csv',
            'gpdb-2023-10-05_09050.csv',
            'gpdb-2023-10-05.csv',
            'gpdb-2023-10-5.csv',
            'gpdb-2023-10-05_09010.csv',
            'gpdb-23-10-05_09011.csv',
            'gpdb-2023-1-05_2000.csv',
            'gpdb-2023-1-5_0000.csv',
            'gpdb-9999-12-31_235959.csv'
        ]

        # ordered by the time stamp and after by name (file names without timestamp are considered as
        # datetime.max)
        expectedArr = [
            lf.LogNameInfo('gpdb-2023-1-5_0000.csv', datetime(2023, 1, 5, 0, 0), True), # format changed - first number of day is skipped and time doesn't contain seconds
            lf.LogNameInfo('gpdb-2023-1-05_2000.csv', datetime(2023, 1, 5, 20, 0), True), # format changed - time doesn't contain seconds
            lf.LogNameInfo('gpdb-2023-10-05.csv', datetime(2023, 10, 5, 0, 0), True), # format changed - no time prefix
            lf.LogNameInfo('gpdb-2023-10-5.csv', datetime(2023, 10, 5, 0, 0), True), # format changed - first number of day is skipped
            lf.LogNameInfo('gpdb-2023-10-05_09010.csv', datetime(2023, 10, 5, 9, 1), True), # format changed - last second is skipped
            lf.LogNameInfo('gpdb-2023-10-05_090100.csv', datetime(2023, 10, 5, 9, 1), True),
            lf.LogNameInfo('gpdb-2023-10-05_09050.csv', datetime(2023, 10, 5, 9, 5), True), # format changed - last second is skipped
            lf.LogNameInfo('gpdb-9999-12-31_235959.csv', datetime(9999, 12, 31, 23, 59, 59), True), # timestamp is around datetime.max
            # files without timestamps
            lf.LogNameInfo('gp_era', None, True),
            lf.LogNameInfo('gpdb-23-10-05_09011.csv', None, True),
            lf.LogNameInfo('startup.log', None, True),
        ]

        # all matches
        self.assertEqual(expectedArr, fnToTest(testArr, datetime.min, datetime.max))
        self.assertEqual(expectedArr, fnToTest(testArr, datetime.min, datetime.max))
        self.assertEqual(expectedArr, fnToTest(testArr, datetime(2023, 1, 5, 10), datetime.max))

        # first element doesn't match the `begin` date
        expectedArr[0].belongsToTimeRangeFilter = False
        self.assertEqual(expectedArr, fnToTest(testArr, datetime(2023, 1, 5, 20), datetime.max))
        self.assertEqual(expectedArr, fnToTest(testArr, datetime(2023, 1, 5, 21), datetime.max))

        # `end` date is added
        expectedArr[-4].belongsToTimeRangeFilter = False
        expectedArr[-5].belongsToTimeRangeFilter = False
        expectedArr[-6].belongsToTimeRangeFilter = False
        expectedArr[-7].belongsToTimeRangeFilter = False
        self.assertEqual(expectedArr,
            fnToTest(testArr, datetime(2023, 1, 5, 20), datetime(2023, 10, 5, 9, 1))
        )

    def test_match_columns(self):
        csv_row = '2026-08-03 14:45:36 UTC|gpadmin|"db|name"|"line1\nline2"|LOG: ok\r\n'
        groups = [[csv_row]]

        self.assertEqual(
            list(lf.MatchColumns(groups, '3')),
            [['db|name\n']]
        )
        self.assertEqual(
            list(lf.MatchColumns(groups, '1,3,4')),
            [['2026-08-03 14:45:36 UTC|db|name|line1\nline2\n']]
        )
        self.assertEqual(
            list(lf.MatchColumns(groups, [2, 5])),
            [['gpadmin|LOG: ok\n']]
        )
        self.assertEqual(
            list(lf.MatchColumns(groups, '99')),
            [[]]
        )

    def test_slice_first_and_skip_n_items(self):
        # Verify FirstNItems stops lazily and handles n > len(iterable) (PEP 479)
        pulled = []

        def tracked_iter():
            for i in range(4):
                pulled.append(i)
                yield i

        self.assertEqual(list(lf.FirstNItems(tracked_iter(), 2)), [0, 1])
        self.assertEqual(pulled, [0, 1])
        self.assertEqual(list(lf.FirstNItems([0, 1, 2], 10)), [0, 1, 2])

        # Verify SkipNItems handles EOF and n > len(iterable) (PEP 479)
        self.assertEqual(list(lf.SkipNItems([0, 1, 2], 1)), [1, 2])
        self.assertEqual(list(lf.SkipNItems([0, 1, 2], 10)), [])

        # Verify Slice combinations
        self.assertEqual(list(lf.Slice([0, 1, 2, 3], 1, None)), [1, 2, 3])
        self.assertEqual(list(lf.Slice([0, 1, 2, 3], 0, 10)), [0, 1, 2, 3])
        self.assertEqual(list(lf.Slice([0, 1, 2, 3], 1, 3)), [1, 2])
        self.assertEqual(list(lf.Slice([0, 1, 2, 3], 10, 12)), [])


class GplogfilterCliTestCase(unittest.TestCase):
    BIN_PATH = os.path.abspath(
        os.path.join(os.path.dirname(__file__), '..', '..', '..', 'gplogfilter')
    )

    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.csv_path = os.path.join(self.tmpdir.name, 'gpdb-2026-08-03_144536.csv')
        self.log_path = os.path.join(self.tmpdir.name, 'startup.log')

        with open(self.csv_path, 'w', newline='') as f:
            f.write(self._make_csv_row('2026-08-03 14:45:36.100 UTC', 'gpadmin', 'postgres', 'LOG', 'starting'))
            f.write(self._make_csv_row('2026-08-03 14:46:00.200 UTC', 'gpadmin', 'postgres', 'ERROR', 'boom, here'))
            f.write(self._make_csv_row('2026-08-03 14:47:00.300 UTC', 'gpadmin', 'postgres', 'FATAL', 'lost'))

        with open(self.log_path, 'w', newline='') as f:
            f.write('2026-08-03 14:45:36.100 UTC|gpadmin|postgres|LOG: starting\n')
            f.write('2026-08-03 14:46:00.200 UTC|gpadmin|postgres|ERROR: boom\n')

        self.csv_gz_path = self.csv_path + '.gz'
        with open(self.csv_path, 'rb') as fin, gzip.open(self.csv_gz_path, 'wb') as fout:
            fout.write(fin.read())

        self.log_gz_path = self.log_path + '.gz'
        with open(self.log_path, 'rb') as fin, gzip.open(self.log_gz_path, 'wb') as fout:
            fout.write(fin.read())

    def tearDown(self):
        self.tmpdir.cleanup()

    @staticmethod
    def _make_csv_row(ts, user, db, severity, msg):
        cols = [''] * 30
        cols[0] = ts
        cols[1] = user
        cols[2] = db
        cols[16] = severity
        cols[18] = msg
        formatted = [
            '"%s"' % c.replace('"', '""') if (',' in c or '"' in c or '\n' in c) else c
            for c in cols
        ]
        return ','.join(formatted) + '\n'

    def _run(self, args, stdin_bytes=None):
        bin_dir = os.path.dirname(self.BIN_PATH)
        env = os.environ.copy()
        pythonpath = env.get('PYTHONPATH', '')
        if bin_dir not in pythonpath.split(os.pathsep):
            env['PYTHONPATH'] = bin_dir + (os.pathsep + pythonpath if pythonpath else '')
        return subprocess.run(
            [sys.executable, self.BIN_PATH] + args,
            input=stdin_bytes,
            env=env,
            capture_output=True
        )

    def test_no_extra_newlines_on_log_and_csv(self):
        res_log = self._run(['-q', self.log_path])
        self.assertEqual(res_log.returncode, 0, res_log.stderr.decode('utf-8', 'replace'))
        self.assertEqual(
            res_log.stdout,
            b'2026-08-03 14:45:36.100 UTC|gpadmin|postgres|LOG: starting\n'
            b'2026-08-03 14:46:00.200 UTC|gpadmin|postgres|ERROR: boom\n'
        )

        res_csv = self._run(['-q', self.csv_path])
        self.assertEqual(res_csv.returncode, 0, res_csv.stderr.decode('utf-8', 'replace'))
        self.assertNotIn(b'\r\n\n', res_csv.stdout)
        # Preserve CRLF from CsvFlatten for callers such as GpLogFilter.local()
        self.assertEqual(len(res_csv.stdout.decode('utf-8').split('\r\n')), 4)

    def test_output_plain_and_append(self):
        out_path = os.path.join(self.tmpdir.name, 'out.log')
        res = self._run(['-q', '-o', out_path, self.log_path])
        self.assertEqual(res.returncode, 0, res.stderr.decode('utf-8', 'replace'))
        with open(out_path, 'rb') as f:
            first = f.read()
        self.assertEqual(
            first,
            b'2026-08-03 14:45:36.100 UTC|gpadmin|postgres|LOG: starting\n'
            b'2026-08-03 14:46:00.200 UTC|gpadmin|postgres|ERROR: boom\n'
        )

        # Append mode (-a)
        res_app = self._run(['-q', '-a', '-o', out_path, self.log_path])
        self.assertEqual(res_app.returncode, 0, res_app.stderr.decode('utf-8', 'replace'))
        with open(out_path, 'rb') as f:
            self.assertEqual(f.read(), first + first)

        # Uncompressed explicit -z 0 -o
        out_z0 = os.path.join(self.tmpdir.name, 'out_z0.log')
        res_z0 = self._run(['-q', '-z', '0', '-o', out_z0, self.log_path])
        self.assertEqual(res_z0.returncode, 0, res_z0.stderr.decode('utf-8', 'replace'))
        with open(out_z0, 'rb') as f:
            self.assertEqual(f.read(), first)

    def test_output_gzip_file_directory_and_stdout(self):
        # Auto-gzip via .gz suffix
        out_gz = os.path.join(self.tmpdir.name, 'out.gz')
        res = self._run(['-q', '-o', out_gz, self.log_path])
        self.assertEqual(res.returncode, 0, res.stderr.decode('utf-8', 'replace'))
        with gzip.open(out_gz, 'rb') as f:
            self.assertIn(b'ERROR: boom\n', f.read())

        # Explicit -z 9 -o appends .gz
        out_base = os.path.join(self.tmpdir.name, 'compressed.log')
        res_z = self._run(['-q', '-z', '9', '-o', out_base, self.log_path])
        self.assertEqual(res_z.returncode, 0, res_z.stderr.decode('utf-8', 'replace'))
        with gzip.open(out_base + '.gz', 'rb') as f:
            self.assertIn(b'LOG: starting\n', f.read())

        # Directory output with -z 9
        out_dir = os.path.join(self.tmpdir.name, 'out_dir')
        os.mkdir(out_dir)
        res_dir = self._run(['-q', '-z', '9', '-o', out_dir, self.log_path])
        self.assertEqual(res_dir.returncode, 0, res_dir.stderr.decode('utf-8', 'replace'))
        with gzip.open(os.path.join(out_dir, 'startup.log.out.gz'), 'rb') as f:
            self.assertIn(b'ERROR: boom\n', f.read())

        # Gzip to stdout (-z 9 without -o)
        res_stdout = self._run(['-q', '-z', '9', self.log_path])
        self.assertEqual(res_stdout.returncode, 0, res_stdout.stderr.decode('utf-8', 'replace'))
        self.assertIn(b'ERROR: boom\n', gzip.decompress(res_stdout.stdout))

    def test_gzip_input_csv_log_and_stdin(self):
        res_csv_gz = self._run(['-q', self.csv_gz_path])
        self.assertEqual(res_csv_gz.returncode, 0, res_csv_gz.stderr.decode('utf-8', 'replace'))
        self.assertIn(b'ERROR: ||boom, here', res_csv_gz.stdout)

        # Default verbose mode + trouble filter on .log.gz
        res_log_gz = self._run(['-t', self.log_gz_path])
        self.assertEqual(res_log_gz.returncode, 0, res_log_gz.stderr.decode('utf-8', 'replace'))
        self.assertEqual(
            res_log_gz.stdout,
            b'2026-08-03 14:46:00.200 UTC|gpadmin|postgres|ERROR: boom\n'
        )

        # Gzip via stdin (-u -)
        with open(self.log_gz_path, 'rb') as f:
            gz_bytes = f.read()
        res_stdin = self._run(['-q', '-u', '-'], stdin_bytes=gz_bytes)
        self.assertEqual(res_stdin.returncode, 0, res_stdin.stderr.decode('utf-8', 'replace'))
        self.assertIn(b'LOG: starting\n', res_stdin.stdout)

    def test_columns_and_slice_cli(self):
        res_col = self._run(['-q', '-C', '3', self.csv_path])
        self.assertEqual(res_col.returncode, 0, res_col.stderr.decode('utf-8', 'replace'))
        self.assertEqual(res_col.stdout, b'postgres\npostgres\npostgres\n')

        res_cols = self._run(['-q', '-C', '2,3,17', self.csv_path])
        self.assertEqual(res_cols.returncode, 0, res_cols.stderr.decode('utf-8', 'replace'))
        self.assertEqual(
            res_cols.stdout,
            b'gpadmin|postgres|LOG: \ngpadmin|postgres|ERROR: \ngpadmin|postgres|FATAL: \n'
        )

        res_slice1 = self._run(['-q', '-s', '1', self.csv_path])
        self.assertEqual(res_slice1.returncode, 0, res_slice1.stderr.decode('utf-8', 'replace'))
        self.assertNotIn(b'starting', res_slice1.stdout)
        self.assertIn(b'boom, here', res_slice1.stdout)
        self.assertIn(b'lost', res_slice1.stdout)

        res_slice_eof = self._run(['-q', '-s', '0', '10', self.csv_path])
        self.assertEqual(res_slice_eof.returncode, 0, res_slice_eof.stderr.decode('utf-8', 'replace'))
        self.assertIn(b'starting', res_slice_eof.stdout)
        self.assertIn(b'lost', res_slice_eof.stdout)
