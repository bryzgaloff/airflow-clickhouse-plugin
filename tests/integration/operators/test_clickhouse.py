import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import clickhouse_driver
from airflow import DAG

from airflow_clickhouse_plugin.hooks.clickhouse import ClickHouseHook
from airflow_clickhouse_plugin.operators.clickhouse import (
    ClickHouseOperator,
)


class ClickHouseOperatorTestCase(unittest.TestCase):
    def test_execute(self):
        with DAG('test_clickhouse', start_date=datetime(2021, 1, 1)):
            task = ClickHouseOperator(
                task_id='test1',
                sql='SELECT 1',
            )
            result = task.execute(context={})
            self.assertEqual(result, [(1, )])

    def test_on_kill(self):
        query = 'SELECT min(sipHash64(number)) FROM system.numbers'
        with DAG('test_clickhouse', start_date=datetime(2021, 1, 1)):
            task = ClickHouseOperator(
                task_id='test2',
                sql=query,
                # stops the query if it is not killed by the test
                settings={'max_execution_time': 30},
            )

        def on_kill():
            _wait_for_running_query(query)
            task.on_kill()

        with ThreadPoolExecutor(max_workers=1) as executor:
            on_kill_future = executor.submit(on_kill)
            with self.assertRaises(clickhouse_driver.errors.ServerException) \
                    as error_context:
                task.execute(context={})
            on_kill_future.result()
        self.assertEqual(
            clickhouse_driver.errors.ErrorCodes.QUERY_WAS_CANCELLED,
            error_context.exception.code,
        )


def _wait_for_running_query(query: str, timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while not ClickHouseHook().execute(
        'SELECT 1 FROM system.processes WHERE query = %(query)s',
        params={'query': query},
    ):
        if time.monotonic() > deadline:
            raise TimeoutError(f'query is not running: {query}')
        time.sleep(0.1)


if __name__ == '__main__':
    unittest.main()
