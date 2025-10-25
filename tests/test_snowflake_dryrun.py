import os
import pytest

from script import load_to_snowflake


def test_dry_run_generates_sql_and_rows():
    # Prepare sample rows and fieldnames similar to example_ticker
    rows = [
        {
            'ticker': 'ABC',
            'name': 'ABC Corp',
            'market': 'stocks',
            'locale': 'us',
            'primary_exchange': 'XNYS',
            'type': 'CS',
            'active': True,
            'currency_name': 'usd',
            'cik': '0000000001',
            'composite_figi': 'BBG0000000001',
            'share_class_figi': 'BBG0000000002',
            'last_updated_utc': '2025-10-19T00:00:00Z',
            'ds': '2025-10-19'
        }
    ]

    fieldnames = list(rows[0].keys())

    result = load_to_snowflake(rows, fieldnames, dry_run=True)
    assert isinstance(result, tuple) and len(result) == 4

    table_name, create_sql, insert_sql, transformed = result

    # Basic assertions
    assert 'CREATE TABLE' in create_sql
    assert table_name is not None and table_name != ''
    assert 'INSERT INTO' in insert_sql
    assert len(transformed) == 1
    assert transformed[0]['ticker'] == 'ABC'
    # last_updated_utc should be converted to a datetime object in dry-run mode
    from datetime import datetime as _dt
    assert isinstance(transformed[0]['last_updated_utc'], _dt)
