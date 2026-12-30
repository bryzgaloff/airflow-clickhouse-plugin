import time
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

import clickhouse_driver

from airflow_clickhouse_plugin.hooks.clickhouse import ClickHouseHook, \
    conn_to_kwargs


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


class ClickHouseHookKillRunningQueryTestCase(unittest.TestCase):
    def test_running_query(self):
        query = 'SELECT max(sipHash64(number)) FROM system.numbers'
        hook = ClickHouseHook()

        def kill_running_query():
            _wait_for_running_query(query)
            hook.kill_running_query()

        with ThreadPoolExecutor(max_workers=1) as executor:
            kill_future = executor.submit(kill_running_query)
            with self.assertRaises(clickhouse_driver.errors.ServerException) \
                    as error_context:
                hook.execute(
                    query,
                    # stops the query if it is not killed by the test
                    settings={'max_execution_time': 30},
                )
            kill_future.result()
        self.assertEqual(
            clickhouse_driver.errors.ErrorCodes.QUERY_WAS_CANCELLED,
            error_context.exception.code,
        )

    def test_finished_query(self):
        hook = ClickHouseHook()
        hook.execute('SELECT 1')
        with mock.patch.object(hook, 'get_conn') as get_conn_mock:
            hook.kill_running_query()
        get_conn_mock.assert_not_called()

    def test_failed_query(self):
        hook = ClickHouseHook()
        with self.assertRaises(clickhouse_driver.errors.ServerException):
            hook.execute('SELECT * FROM test_kill_running_query_no_table')
        with mock.patch.object(hook, 'get_conn') as get_conn_mock:
            hook.kill_running_query()
        get_conn_mock.assert_not_called()

    def test_no_query_to_kill(self):
        hook = ClickHouseHook(cancel_on_connection_error=False)
        with mock.patch.object(
            clickhouse_driver.Client,
            'execute',
            side_effect=TimeoutError,
        ):
            with self.assertRaises(TimeoutError):
                hook.execute('SELECT 1')
        # server responds with "No query to kill" error
        hook.kill_running_query()


class ClickHouseHookCancelOnConnectionErrorTestCase(unittest.TestCase):
    def test_enabled(self):
        hook = ClickHouseHook()
        with self.assertRaises(TimeoutError):
            self._execute_until_read_timeout(hook)
        # fails if the query is stopped only by max_execution_time
        _wait_for_stopped_query(self._query_id)

    def test_disabled(self):
        hook = ClickHouseHook(cancel_on_connection_error=False)
        with self.assertRaises(TimeoutError):
            self._execute_until_read_timeout(hook)
        try:
            self.assertTrue(_is_query_running(self._query_id))
        finally:
            hook.kill_running_query()
            _wait_for_stopped_query(self._query_id)

    def _execute_until_read_timeout(self, hook: ClickHouseHook) -> None:
        def conn_to_kwargs_with_read_timeout(*args) -> dict:
            return {**conn_to_kwargs(*args), 'send_receive_timeout': 1}

        with mock.patch(
            '.'.join((
                'airflow_clickhouse_plugin.hooks',
                'clickhouse.conn_to_kwargs',
            )),
            side_effect=conn_to_kwargs_with_read_timeout,
        ):
            hook.execute(
                'SELECT max(sipHash64(number)) FROM system.numbers',
                query_id=self._query_id,
                settings={
                    # server sends no packets (progress) to the client:
                    #   the client fails with a read timeout, the server
                    #   does not notice it and keeps the query running
                    'interactive_delay': 60 * 1000 * 1000,
                    # stops the query if it is not killed by the test
                    'max_execution_time': 30,
                },
            )

    def setUp(self):
        self._query_id = str(uuid.uuid4())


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


def _wait_for_running_query(query: str, timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while not ClickHouseHook().execute(
        'SELECT 1 FROM system.processes WHERE query = %(query)s',
        params={'query': query},
    ):
        if time.monotonic() > deadline:
            raise TimeoutError(f'query is not running: {query}')
        time.sleep(0.1)


def _is_query_running(query_id: str) -> bool:
    return bool(ClickHouseHook().execute(
        'SELECT 1 FROM system.processes WHERE query_id = %(query_id)s',
        params={'query_id': query_id},
    ))


def _wait_for_stopped_query(query_id: str, timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while _is_query_running(query_id):
        if time.monotonic() > deadline:
            raise TimeoutError(f'query is still running: {query_id}')
        time.sleep(0.1)


if __name__ == '__main__':
    unittest.main()
