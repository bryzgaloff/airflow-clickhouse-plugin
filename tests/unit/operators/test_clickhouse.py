import unittest
from unittest import mock

from airflow_clickhouse_plugin.operators.clickhouse import \
    ClickHouseOperator


class ClickHouseOperatorTestCase(unittest.TestCase):
    def test_arguments(self):
        return_value = ClickHouseOperator(
            task_id='test1',  # required by Airflow
            sql='SELECT 1',
            parameters=[('test-param', 1)],
            with_column_types=True,
            external_tables=[{'name': 'ext'}],
            query_id='test-query-id',
            settings={'test-setting': 1},
            types_check=True,
            columnar=True,
            clickhouse_conn_id='test-conn-id',
            database='test-database',
            log_parameters=False,
            cancel_on_connection_error=False,
        ).execute(context={})
        with self.subTest('ClickHouseHook.__init__'):
            self._hook_cls_mock.assert_called_once_with(
                clickhouse_conn_id='test-conn-id',
                database='test-database',
                log_parameters=False,
                cancel_on_connection_error=False,
            )
        with self.subTest('ClickHouseHook.execute'):
            self._hook_cls_mock.return_value.execute.assert_called_once_with(
                'SELECT 1',
                [('test-param', 1)],
                True,
                [{'name': 'ext'}],
                'test-query-id',
                {'test-setting': 1},
                True,
                True,
            )
        with self.subTest('return value'):
            self.assertIs(
                return_value,
                self._hook_cls_mock.return_value.execute.return_value,
            )

    def test_defaults(self):
        ClickHouseOperator(
            task_id='test2',  # required by Airflow
            sql='SELECT 2',
        ).execute(context={})
        with self.subTest('ClickHouseHook.__init__'):
            self._hook_cls_mock.assert_called_once_with(
                clickhouse_conn_id='clickhouse_default',
                database=None,
                log_parameters=True,
                cancel_on_connection_error=True,
            )
        with self.subTest('ClickHouseHook.execute'):
            self._hook_cls_mock.return_value.execute.assert_called_once_with(
                'SELECT 2',
                None,
                False,
                None,
                None,
                None,
                False,
                False,
            )

    def test_on_kill(self):
        operator = ClickHouseOperator(
            task_id='test3',  # required by Airflow
            sql='SELECT 3',
        )
        kill_mock = self._hook_cls_mock.return_value.kill_running_query
        with self.subTest('before execute'):
            operator.on_kill()
            self._hook_cls_mock.assert_not_called()
        with self.subTest('after execute'):
            operator.execute(context={})
            operator.on_kill()
            kill_mock.assert_called_once_with()

    def test_on_kill_disabled(self):
        operator = ClickHouseOperator(
            task_id='test4',  # required by Airflow
            sql='SELECT 4',
            cancel_on_kill=False,
        )
        operator.execute(context={})
        operator.on_kill()
        self._hook_cls_mock.return_value.kill_running_query \
            .assert_not_called()

    def setUp(self):
        self._hook_cls_patcher = mock.patch('.'.join((
            'airflow_clickhouse_plugin.operators',
            'clickhouse.ClickHouseHook',
        )))
        self._hook_cls_mock = self._hook_cls_patcher.start()

    def tearDown(self):
        self._hook_cls_patcher.stop()


class ClickHouseOperatorClassTestCase(unittest.TestCase):
    def test_template_fields(self):
        self.assertSetEqual(
            {
                '_sql',
                '_parameters',
                '_external_tables',
                '_query_id',
                '_settings',
                '_database',
            },
            frozenset(ClickHouseOperator.template_fields),
        )


if __name__ == '__main__':
    unittest.main()
