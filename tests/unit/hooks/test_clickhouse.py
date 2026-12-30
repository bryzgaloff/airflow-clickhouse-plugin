import unittest
from unittest import mock

import clickhouse_driver
try:
    from airflow.sdk.exceptions import AirflowTaskTimeout
except ImportError:
    from airflow.exceptions import AirflowTaskTimeout
from airflow.models import Connection

from airflow_clickhouse_plugin.hooks.clickhouse import ClickHouseHook, \
    _format_query_log, _format_query_summary


class ClickHouseHookTestCase(unittest.TestCase):
    def test_arguments(self):
        queries = ['SELECT 1', 'SELECT 2']
        client_instance_mock = self._client_cls_mock.return_value
        client_instance_mock.execute.side_effect = [1, 2]
        self._get_connection_mock.return_value = Connection(
            conn_id='test-conn-id',
            host='test-host',
            port=1234,
            login='test-login',
            password='test-pass',
            schema='test-schema',
            extra='{"test_extra": "test-extra-value"}',
        )

        return_value = ClickHouseHook(
            clickhouse_conn_id='test-conn-id',
            database='test-database',
            log_parameters=False,
            cancel_on_connection_error=False,
        ).execute(
            sql=queries,
            params=[('test-param', 1)],
            with_column_types=True,
            external_tables=[{'name': 'ext'}],  # type: ignore
            query_id='test-query-id',
            settings={'test-setting': 1},
            types_check=True,
            columnar=True,
        )

        with self.subTest('connection id'):
            self._get_connection_mock.assert_called_once_with('test-conn-id')

        with self.subTest('Client.__init__'):
            self._client_cls_mock.assert_called_once_with(
                host='test-host',
                port=1234,
                user='test-login',
                password='test-pass',
                database='test-database',
                test_extra='test-extra-value',
            )

        for query, mock_call \
                in zip(queries, client_instance_mock.execute.mock_calls):
            with self.subTest(f'Client.execute {query}'):
                self.assertEqual(
                    mock.call(
                        query,
                        params=[('test-param', 1)],
                        with_column_types=True,
                        external_tables=[{'name': 'ext'}],
                        query_id='test-query-id',
                        settings={'test-setting': 1},
                        types_check=True,
                        columnar=True,
                    ),
                    mock_call,
                )

        with self.subTest('Client.disconnect'):
            client_instance_mock.disconnect.assert_called_once_with()

        with self.subTest('log'):
            self.assertListEqual(
                [
                    mock.call('SELECT 1 with 1 parameters'),
                    mock.call(
                        'query_id=test-query-id elapsed=0.000s '
                        'read_rows=0 written_rows=1',
                    ),
                    mock.call('SELECT 2 with 1 parameters'),
                    mock.call(
                        'query_id=test-query-id elapsed=0.000s '
                        'read_rows=0 written_rows=2',
                    ),
                ],
                self._log_mock.info.mock_calls,
            )

        with self.subTest('return value'):
            self.assertEqual(2, return_value)

    def test_defaults(self):
        client_instance_mock = self._client_cls_mock.return_value
        client_instance_mock.execute.return_value = 'test-return-value'
        self._get_connection_mock.return_value = Connection()
        self._uuid4_mock.return_value = 'test-uuid'

        return_value = ClickHouseHook().execute('SELECT 1')

        with self.subTest('connection id'):
            self._get_connection_mock \
                .assert_called_once_with('clickhouse_default')

        with self.subTest('Client.__init__'):
            self._client_cls_mock.assert_called_once_with(host='localhost')

        with self.subTest('Client.execute'):
            client_instance_mock.execute.assert_called_once_with(
                'SELECT 1',
                params=None,
                with_column_types=False,
                external_tables=None,
                query_id='test-uuid',
                settings=None,
                types_check=False,
                columnar=False,
            )

        with self.subTest('Client.disconnect'):
            client_instance_mock.disconnect.assert_called_once_with()

        with self.subTest('log'):
            self.assertListEqual(
                [
                    mock.call('SELECT 1'),
                    mock.call(
                        'query_id=test-uuid elapsed=0.000s '
                        'read_rows=0 written_rows=0',
                    ),
                ],
                self._log_mock.info.mock_calls,
            )

        with self.subTest('return value'):
            self.assertEqual('test-return-value', return_value)

    def test_generated_query_ids(self):
        queries = ['SELECT 1', 'SELECT 2']
        query_ids = ['test-uuid-1', 'test-uuid-2']
        client_instance_mock = self._client_cls_mock.return_value
        self._get_connection_mock.return_value = Connection()
        self._uuid4_mock.side_effect = query_ids

        ClickHouseHook().execute(queries)

        execute_calls = client_instance_mock.execute.mock_calls
        for query, query_id, mock_call \
                in zip(queries, query_ids, execute_calls):
            with self.subTest(f'Client.execute {query}'):
                self.assertEqual(query_id, mock_call.kwargs['query_id'])

        with self.subTest('log'):
            self.assertListEqual(
                [
                    mock.call('SELECT 1'),
                    mock.call(
                        'query_id=test-uuid-1 elapsed=0.000s '
                        'read_rows=0 written_rows=0',
                    ),
                    mock.call('SELECT 2'),
                    mock.call(
                        'query_id=test-uuid-2 elapsed=0.000s '
                        'read_rows=0 written_rows=0',
                    ),
                ],
                self._log_mock.info.mock_calls,
            )

    def test_kill_running_query(self):
        client_instance_mock = self._client_cls_mock.return_value
        self._get_connection_mock.return_value = Connection()
        hook = ClickHouseHook()

        def execute(query: str, **_):
            if query == 'SELECT 1':
                # as if on_kill is called while the query is running
                hook.kill_running_query()

        client_instance_mock.execute.side_effect = execute

        hook.execute('SELECT 1', query_id='test-query-id')

        with self.subTest('Client.__init__'):
            self.assertEqual(2, self._client_cls_mock.call_count)

        with self.subTest('Client.execute'):
            self.assertEqual(2, client_instance_mock.execute.call_count)
            client_instance_mock.execute.assert_called_with(
                'KILL QUERY WHERE query_id = %(query_id)s',
                params={'query_id': 'test-query-id'},
            )

        with self.subTest('Client.disconnect'):
            self.assertEqual(2, client_instance_mock.disconnect.call_count)

        with self.subTest('log'):
            self.assertIn(
                mock.call('Killing query_id=test-query-id'),
                self._log_mock.info.mock_calls,
            )

    def test_kill_running_query_generated_query_ids(self):
        client_instance_mock = self._client_cls_mock.return_value
        self._get_connection_mock.return_value = Connection()
        self._uuid4_mock.side_effect = ['test-uuid-1', 'test-uuid-2']
        hook = ClickHouseHook()

        def execute(query: str, **_):
            if query == 'SELECT 2':
                # as if on_kill is called while the query is running
                hook.kill_running_query()

        client_instance_mock.execute.side_effect = execute

        hook.execute(['SELECT 1', 'SELECT 2'])

        client_instance_mock.execute.assert_called_with(
            'KILL QUERY WHERE query_id = %(query_id)s',
            params={'query_id': 'test-uuid-2'},
        )

    def test_kill_running_query_client_error(self):
        client_instance_mock = self._client_cls_mock.return_value
        client_instance_mock.execute.side_effect = [AirflowTaskTimeout, None]
        self._get_connection_mock.return_value = Connection()
        hook = ClickHouseHook()

        # the query may be still running on server
        with self.assertRaises(AirflowTaskTimeout):
            hook.execute('SELECT 1', query_id='test-query-id')

        with self.subTest('is not killed by execute'):
            # it is up to on_kill, which Airflow calls after the timeout
            client_instance_mock.execute.assert_called_once()
            self._log_mock.warning.assert_not_called()

        with self.subTest('kill_running_query'):
            hook.kill_running_query()
            client_instance_mock.execute.assert_called_with(
                'KILL QUERY WHERE query_id = %(query_id)s',
                params={'query_id': 'test-query-id'},
            )

    def test_kill_running_query_no_running_query(self):
        client_instance_mock = self._client_cls_mock.return_value
        self._get_connection_mock.return_value = Connection()
        hook = ClickHouseHook()
        with self.subTest('before execute'):
            hook.kill_running_query()
            self._client_cls_mock.assert_not_called()
        with self.subTest('after execute'):
            hook.execute('SELECT 1')
            hook.kill_running_query()
            self._client_cls_mock.assert_called_once()
        with self.subTest('after server error'):
            self._client_cls_mock.reset_mock()
            client_instance_mock.execute.side_effect = \
                clickhouse_driver.errors.ServerException('test', code=62)
            with self.assertRaises(clickhouse_driver.errors.ServerException):
                hook.execute('SELECT 2')
            hook.kill_running_query()
            self._client_cls_mock.assert_called_once()

    def test_kill_running_query_errors(self):
        client_instance_mock = self._client_cls_mock.return_value
        self._get_connection_mock.return_value = Connection()
        hook = ClickHouseHook()
        client_instance_mock.execute.side_effect = AirflowTaskTimeout
        with self.assertRaises(AirflowTaskTimeout):
            hook.execute('SELECT 1')
        with self.subTest('No query to kill'):
            client_instance_mock.execute.side_effect = \
                clickhouse_driver.errors.ServerException('test', code=785)
            hook.kill_running_query()
        with self.subTest('other error'):
            client_instance_mock.execute.side_effect = \
                clickhouse_driver.errors.ServerException('test', code=497)
            with self.assertRaises(clickhouse_driver.errors.ServerException):
                hook.kill_running_query()

    def test_cancel_on_connection_error(self):
        client_instance_mock = self._client_cls_mock.return_value
        self._get_connection_mock.return_value = Connection()
        subtests = (
            TimeoutError('timed out'),
            ConnectionResetError('Connection reset by peer'),
            EOFError('Unexpected EOF while reading bytes'),
        )
        for error in subtests:
            with self.subTest(type(error).__name__):
                self._client_cls_mock.reset_mock()
                self._log_mock.reset_mock()
                client_instance_mock.execute.side_effect = [error, None]
                hook = ClickHouseHook()

                with self.assertRaises(type(error)) as error_context:
                    hook.execute('SELECT 1', query_id='test-query-id')

                self.assertIs(error, error_context.exception)
                self.assertEqual(2, self._client_cls_mock.call_count)
                self.assertEqual(2, client_instance_mock.execute.call_count)
                client_instance_mock.execute.assert_called_with(
                    'KILL QUERY WHERE query_id = %(query_id)s',
                    params={'query_id': 'test-query-id'},
                )
                self.assertEqual(
                    2,
                    client_instance_mock.disconnect.call_count,
                )
                self._log_mock.warning.assert_called_once_with(
                    f'query_id=test-query-id connection error: {error!r}. '
                    'The query may be still running on server',
                )
                # the query is killed already
                hook.kill_running_query()
                self.assertEqual(2, self._client_cls_mock.call_count)

    def test_cancel_on_connection_error_disabled(self):
        client_instance_mock = self._client_cls_mock.return_value
        client_instance_mock.execute.side_effect = [TimeoutError, None]
        self._get_connection_mock.return_value = Connection()
        hook = ClickHouseHook(cancel_on_connection_error=False)

        with self.assertRaises(TimeoutError):
            hook.execute('SELECT 1', query_id='test-query-id')

        with self.subTest('is not killed by execute'):
            client_instance_mock.execute.assert_called_once()

        with self.subTest('log'):
            self._log_mock.warning.assert_called_once_with(
                'query_id=test-query-id connection error: TimeoutError(). '
                'The query may be still running on server',
            )

        with self.subTest('kill_running_query'):
            hook.kill_running_query()
            client_instance_mock.execute.assert_called_with(
                'KILL QUERY WHERE query_id = %(query_id)s',
                params={'query_id': 'test-query-id'},
            )

    def test_cancel_on_connection_error_kill_errors(self):
        client_instance_mock = self._client_cls_mock.return_value
        self._get_connection_mock.return_value = Connection()
        query_error = TimeoutError('timed out')
        subtests = (
            # cannot connect to kill
            clickhouse_driver.errors.NetworkError('test'),
            clickhouse_driver.errors.SocketTimeoutError('test'),
            # connection is lost again
            TimeoutError('test'),
            EOFError('test'),
            # server refuses to kill
            clickhouse_driver.errors.ServerException('test', code=497),
        )
        for kill_error in subtests:
            with self.subTest(type(kill_error).__name__):
                self._log_mock.reset_mock()
                client_instance_mock.execute.side_effect = \
                    [query_error, kill_error, None]
                hook = ClickHouseHook()

                with self.assertRaises(TimeoutError) as error_context:
                    hook.execute('SELECT 1', query_id='test-query-id')

                self.assertIs(query_error, error_context.exception)
                self._log_mock.warning.assert_called_with(
                    f'Failed to kill query_id=test-query-id: {kill_error!r}',
                )
                # the query may be still running on server
                hook.kill_running_query()
                client_instance_mock.execute.assert_called_with(
                    'KILL QUERY WHERE query_id = %(query_id)s',
                    params={'query_id': 'test-query-id'},
                )

    def test_cancel_on_connection_error_no_query_to_kill(self):
        client_instance_mock = self._client_cls_mock.return_value
        client_instance_mock.execute.side_effect = [
            TimeoutError,
            clickhouse_driver.errors.ServerException('test', code=785),
        ]
        self._get_connection_mock.return_value = Connection()
        hook = ClickHouseHook()

        with self.assertRaises(TimeoutError):
            hook.execute('SELECT 1')

        self._log_mock.warning.assert_called_once()
        hook.kill_running_query()
        self.assertEqual(2, self._client_cls_mock.call_count)

    def test_cancel_on_connection_error_other_errors(self):
        client_instance_mock = self._client_cls_mock.return_value
        self._get_connection_mock.return_value = Connection()
        subtests = (
            # failed on server: the query is not running
            clickhouse_driver.errors.ServerException('test', code=62),
            # failed to connect: the query has not started
            clickhouse_driver.errors.NetworkError('test'),
            clickhouse_driver.errors.SocketTimeoutError('test'),
            # stopped by Airflow: it is up to on_kill and cancel_on_kill
            AirflowTaskTimeout('test'),
            KeyboardInterrupt('test'),
        )
        for error in subtests:
            with self.subTest(type(error).__name__):
                client_instance_mock.execute.reset_mock()
                client_instance_mock.execute.side_effect = error

                with self.assertRaises(type(error)):
                    ClickHouseHook().execute('SELECT 1')

                client_instance_mock.execute.assert_called_once()
                self._log_mock.warning.assert_not_called()

    def setUp(self):
        self._client_cls_patcher = mock.patch('clickhouse_driver.Client')
        self._client_cls_mock = self._client_cls_patcher.start()
        self._client_cls_mock.return_value.last_query = \
            clickhouse_driver.client.QueryInfo()
        self._get_connection_patcher = \
            mock.patch.object(ClickHouseHook, 'get_connection')
        self._get_connection_mock = self._get_connection_patcher.start()
        self._uuid4_patcher = mock.patch('.'.join((
            'airflow_clickhouse_plugin.hooks',
            'clickhouse.uuid4',
        )))
        self._uuid4_mock = self._uuid4_patcher.start()
        self._log_patcher = mock.patch.object(ClickHouseHook, 'log')
        self._log_mock = self._log_patcher.start()

    def tearDown(self):
        self._client_cls_patcher.stop()
        self._get_connection_patcher.stop()
        self._uuid4_patcher.stop()
        self._log_patcher.stop()


class ClickHouseHookLoggingTestCase(unittest.TestCase):
    def test(self):
        test_generator = (_ for _ in range(1))
        subtests = (
            # params=None
            (
                'SELECT 1', None,
                'SELECT 1',
            ),
            # params: list
            (
                'INSERT INTO test2 VALUES', [],
                'INSERT INTO test2 VALUES',
            ),
            (
                'INSERT INTO test3 VALUES', [3],
                'INSERT INTO test3 VALUES with [3]',
            ),
            (
                'INSERT INTO test4 VALUES', [val for val in range(11)],
                ''.join((
                    'INSERT INTO test4 VALUES with [',
                    ', '.join(map(str, range(10))),
                    ' … and 1 more parameters]',
                )),
            ),
            # params: tuple
            (
                'INSERT INTO test5 VALUES', (),
                'INSERT INTO test5 VALUES',
            ),
            (
                'INSERT INTO test6 VALUES', (6,),
                'INSERT INTO test6 VALUES with (6,)',
            ),
            (
                'INSERT INTO test7 VALUES', tuple(val for val in range(11)),
                ''.join((
                    'INSERT INTO test7 VALUES with (',
                    ', '.join(map(str, range(10))),
                    ' … and 1 more parameters)',
                )),
            ),
            # params: dict
            (
                'SELECT 8', {},
                'SELECT 8',
            ),
            (
                'SELECT %(param)s', {'param': 9},
                "SELECT %(param)s with {'param': 9}",
            ),
            (
                'SELECT 10', {k: k for k in range(11)},
                ''.join((
                    'SELECT 10 with {',
                    ', '.join(f'{key}: {key}' for key in range(10)),
                    ' … and 1 more parameters}',
                )),
            ),
            # params: Generator
            (
                'INSERT INTO test11 VALUES', test_generator,
                f'INSERT INTO test11 VALUES with {test_generator}',
            ),
        )
        for query, params, expected in subtests:
            with self.subTest((query, params)):
                self.assertEqual(expected, _format_query_log(query, params))

    def test_log_parameters_disabled(self):
        test_generator = (_ for _ in range(1))
        subtests = (
            # params=None
            (
                'SELECT 1', None,
                'SELECT 1',
            ),
            # params: list
            (
                'INSERT INTO test2 VALUES', [],
                'INSERT INTO test2 VALUES',
            ),
            (
                'INSERT INTO test3 VALUES', [3],
                'INSERT INTO test3 VALUES with 1 parameters',
            ),
            # params: tuple
            (
                'INSERT INTO test4 VALUES', (4, 4),
                'INSERT INTO test4 VALUES with 2 parameters',
            ),
            # params: dict
            (
                'SELECT %(param)s', {'param': 5},
                'SELECT %(param)s with 1 parameters',
            ),
            # params: Generator
            (
                'INSERT INTO test6 VALUES', test_generator,
                f'INSERT INTO test6 VALUES with {test_generator}',
            ),
        )
        for query, params, expected in subtests:
            with self.subTest((query, params)):
                self.assertEqual(
                    expected,
                    _format_query_log(query, params, log_parameters=False),
                )

    def test_query_summary(self):
        query_info = clickhouse_driver.client.QueryInfo()
        query_info.elapsed = 1.5
        query_info.progress.rows = 3
        query_info.progress.written_rows = 2
        subtests = (
            # SELECT, INSERT … SELECT, DDL: rows are reported by the server
            (
                [(1,)],
                'query_id=test-query-id elapsed=1.500s '
                'read_rows=3 written_rows=2',
            ),
            (
                [],
                'query_id=test-query-id elapsed=1.500s '
                'read_rows=3 written_rows=2',
            ),
            # INSERT with params: number of inserted rows is returned
            (
                5,
                'query_id=test-query-id elapsed=1.500s '
                'read_rows=3 written_rows=5',
            ),
        )
        for result, expected in subtests:
            with self.subTest(result):
                self.assertEqual(
                    expected,
                    _format_query_summary('test-query-id', query_info, result),
                )


if __name__ == '__main__':
    unittest.main()
