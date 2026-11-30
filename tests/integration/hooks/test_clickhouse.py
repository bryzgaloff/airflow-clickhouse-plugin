import unittest
import uuid
from unittest import mock

from airflow_clickhouse_plugin.hooks.clickhouse import ClickHouseHook


class ClickHouseHookTestCase(unittest.TestCase):
    def test_execute(self):
        return_value = ClickHouseHook().execute(
            'SELECT sum(value) * %(multiplier)s AS output FROM ext',
            params={'multiplier': 2},
            with_column_types=True,
            external_tables=[{
                'name': 'ext',
                'structure': [('value', 'Int32')],
                'data': [{'value': 1}, {'value': 2}],
            }],
            query_id='airflow-clickhouse-plugin-test',
            types_check=True,
            columnar=True,
        )
        self.assertTupleEqual(([(6,)], [('output', 'Int64')]), return_value)

    def test_generated_query_id(self):
        with mock.patch.object(ClickHouseHook, 'log') as log_mock:
            return_value = ClickHouseHook().execute('SELECT queryID()')
        query_id = return_value[0][0]
        with self.subTest('query_id'):
            self.assertEqual(str(uuid.UUID(query_id)), query_id)
        with self.subTest('log'):
            query_log, summary_log = _get_logged_messages(log_mock)
            self.assertEqual('SELECT queryID()', query_log)
            self.assertRegex(
                summary_log,
                rf'^query_id={query_id} elapsed=\d+\.\d{{3}}s '
                r'read_rows=1 written_rows=0$',
            )

    def test_query_summary(self):
        with mock.patch.object(ClickHouseHook, 'log') as log_mock:
            ClickHouseHook().execute(
                (
                    'CREATE TEMPORARY TABLE test_summary (value UInt64)',
                    'INSERT INTO test_summary SELECT number FROM numbers(3)',
                    'SELECT value FROM test_summary',
                ),
                query_id='airflow-clickhouse-plugin-test',
            )
        summary_logs = _get_logged_messages(log_mock)[1::2]
        subtests = (
            ('CREATE', 'read_rows=0 written_rows=0'),
            ('INSERT … SELECT', 'read_rows=3 written_rows=3'),
            ('SELECT', 'read_rows=3 written_rows=0'),
        )
        for (query, expected), summary_log in zip(subtests, summary_logs):
            with self.subTest(query):
                self.assertRegex(
                    summary_log,
                    r'^query_id=airflow-clickhouse-plugin-test '
                    rf'elapsed=\d+\.\d{{3}}s {expected}$',
                )

    def test_query_summary_insert_params(self):
        hook = ClickHouseHook()
        hook.execute(
            'CREATE TABLE IF NOT EXISTS test_summary_insert_params '
            '(value UInt64) ENGINE = Null',
        )
        try:
            with mock.patch.object(ClickHouseHook, 'log') as log_mock:
                return_value = hook.execute(
                    'INSERT INTO test_summary_insert_params VALUES',
                    params=[(1,), (2,), (3,)],
                    query_id='airflow-clickhouse-plugin-test',
                )
        finally:
            hook.execute('DROP TABLE test_summary_insert_params')
        with self.subTest('return value'):
            self.assertEqual(3, return_value)
        with self.subTest('log'):
            _, summary_log = _get_logged_messages(log_mock)
            self.assertRegex(
                summary_log,
                r'^query_id=airflow-clickhouse-plugin-test '
                r'elapsed=\d+\.\d{3}s read_rows=0 written_rows=3$',
            )


class ClickHouseHookLogParametersTestCase(unittest.TestCase):
    def test_enabled(self):
        with mock.patch.object(ClickHouseHook, 'log') as log_mock:
            ClickHouseHook().execute(
                'INSERT INTO test_log_parameters VALUES',
                params=[(1,), (2,), (3,)],
            )
        self.assertEqual(
            'INSERT INTO test_log_parameters VALUES with [(1,), (2,), (3,)]',
            _get_logged_messages(log_mock)[0],
        )

    def test_disabled(self):
        with mock.patch.object(ClickHouseHook, 'log') as log_mock:
            ClickHouseHook(log_parameters=False).execute(
                'INSERT INTO test_log_parameters VALUES',
                params=[(1,), (2,), (3,)],
            )
        self.assertEqual(
            'INSERT INTO test_log_parameters VALUES with 3 parameters',
            _get_logged_messages(log_mock)[0],
        )

    def setUp(self):
        ClickHouseHook().execute(
            'CREATE TABLE IF NOT EXISTS test_log_parameters '
            '(value UInt64) ENGINE = Null',
        )

    def tearDown(self):
        ClickHouseHook().execute('DROP TABLE test_log_parameters')


def _get_logged_messages(log_mock: mock.Mock) -> list:
    return [mock_call.args[0] for mock_call in log_mock.info.mock_calls]


if __name__ == '__main__':
    unittest.main()
