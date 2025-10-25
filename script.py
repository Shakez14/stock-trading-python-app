import requests
from dotenv import load_dotenv
import os

from datetime import datetime
import snowflake.connector

load_dotenv()

POLYGON_API_KEY = os.getenv("POLYGON_API_KEY")

LIMIT = 1000  # max is 1000

def run_stock_job(dry_run: bool = False):
    DS = datetime.now().strftime('%Y-%m-%d')
    url = f"https://api.polygon.io/v3/reference/tickers?market=stocks&active=true&order=asc&limit={LIMIT}&sort=ticker&apiKey={POLYGON_API_KEY}"
    response = requests.get(url)
    tickers = []

    data = response.json()
    for ticker in data['results']:
        ticker['ds'] = DS
        tickers.append(ticker)


    # Limit 'next_url' requests to 4
    next_url_requests = 0
    while 'next_url' in data and next_url_requests < 4:
      print('requesting next page', data['next_url'])
      response = requests.get(data['next_url'] + f'&apiKey={POLYGON_API_KEY}')
      data = response.json()
      print(data)
      for ticker in data.get('results', []):
        tickers.append(ticker)
      next_url_requests += 1

    example_ticker =  {'ticker': 'ZWS', 
        'name': 'Zurn Elkay Water Solutions Corporation', 
        'market': 'stocks', 
        'locale': 'us', 
        'primary_exchange': 'XNYS', 
        'type': 'CS', 
        'active': True, 
        'currency_name': 'usd', 
        'cik': '0001439288', 
        'composite_figi': 'BBG000H8R0N8', 	'share_class_figi': 'BBG001T36GB5', 	
        'last_updated_utc': '2025-09-11T06:11:10.586204443Z',
        'ds': '2025-09-25'
        }
    
    fieldnames = list(example_ticker.keys())

    #Load to Snowflake instead of CSV (supports dry-run)
    result = load_to_snowflake(tickers, fieldnames, dry_run=dry_run)
    if dry_run:
        table_name, create_sql, insert_sql, transformed = result
        print('DRY_RUN enabled — not executing against Snowflake')
        print('Table:', table_name)
        print('CREATE:', create_sql)
        print('INSERT:', insert_sql)
        print('Prepared rows:', len(transformed))
    else:
        print(f'Loaded {len(tickers)} rows to Snowflake')

def load_to_snowflake(rows, fieldnames, dry_run: bool = False):
    # Build connection kwargs from environment variables
    connect_kwargs = {
       'user': os.getenv('SNOWFLAKE_USER_NAME'),
       'password': os.getenv('SNOWFLAKE_USER_PASSWORD'),
       "account": os.getenv('SNOWFLAKE_ACCOUNT')
    }
    
    account_name = os.getenv('SNOWFLAKE_ACCOUNT_NAME')
    # Allow explicit host override (user requested CUCTJUA-HO45988.snowflakecomputing.com)
    #host = os.getenv('SNOWFLAKE_HOST')

    warehouse = os.getenv('SNOWFLAKE_WAREHOUSE')
    database = os.getenv('SNOWFLAKE_DATABASE')
    schema = os.getenv('SNOWFLAKE_SCHEMA')
    role = os.getenv('SNOWFLAKE_ROLE')

    '''if account:
       connect_kwargs['account'] = account'''
    
    if account_name:
       connect_kwargs['account_name'] = account_name
    
    #if host:
    #   connect_kwargs['host'] = host

    if warehouse:
       connect_kwargs['warehouse'] = warehouse
    if database:
       connect_kwargs['database'] = database
    if schema:
       connect_kwargs['schema'] = schema
    if role:
       connect_kwargs['role'] = role
    
    # Prepare SQL statements and transformed rows (with timestamp parsing)
    def _parse_ts(value):
        if value is None:
            return None
        if isinstance(value, datetime):
            return value
        s = str(value)
        # Normalize trailing Z to +00:00
        tz = ''
        if s.endswith('Z'):
            s = s[:-1]
            tz = '+00:00'
        # If there is a timezone offset already, split it off
        tz_index = max(s.rfind('+'), s.rfind('-'))
        time_part = s
        offset = ''
        if tz_index > 0:
            time_part = s[:tz_index]
            offset = s[tz_index:]
        # Handle fractional seconds that may exceed microseconds (truncate)
        if '.' in time_part:
            prefix, frac = time_part.split('.', 1)
            # remove any non-digit at end just in case
            frac_digits = ''.join(ch for ch in frac if ch.isdigit())
            frac6 = (frac_digits + '000000')[:6]
            time_part = f"{prefix}.{frac6}"
        iso = time_part + (offset or tz)
        try:
            return datetime.fromisoformat(iso)
        except Exception:
            # Fall back to original string if parsing fails
            return value

    table_name = os.getenv('SNOWFLAKE_TABLE', 'tickers')

    type_overrides = {
        'ticker': 'VARCHAR',
        'name': 'VARCHAR',
        'market': 'VARCHAR',
        'locale': 'VARCHAR',
        'primary_exchange': 'VARCHAR',
        'type': 'VARCHAR',
        'active': 'BOOLEAN',
        'currency_name': 'VARCHAR',
        'cik': 'VARCHAR',
        'composite_figi': 'VARCHAR',
        'share_class_figi': 'VARCHAR',
        'last_updated_utc': 'TIMESTAMP_NTZ',
        'ds': 'VARCHAR'
    }

    column_sql_parts = []
    for col in fieldnames:
        col_type = type_overrides.get(col, 'VARCHAR')
        column_sql_parts.append(f'"{col.upper()}" {col_type}')

    create_table_sql = f'CREATE TABLE IF NOT EXISTS {table_name} (' + ', '.join(column_sql_parts) + ')'
    column_list = ','.join([f'"{c.upper()}"' for c in fieldnames])
    placeholders = ','.join([f'%({c})s' for c in fieldnames])
    insert_sql = f'INSERT INTO {table_name} ({column_list}) VALUES ({placeholders})'

    transformed = []
    for t in rows:
        row = {}
        for k in fieldnames:
            v = t.get(k, None)
            if k == 'last_updated_utc' and v is not None:
                row[k] = _parse_ts(v)
            else:
                row[k] = v
        transformed.append(row)

    if dry_run:
        return (table_name, create_table_sql, insert_sql, transformed)

    # Connect and execute when not dry-run
    print(connect_kwargs)
    conn = snowflake.connector.connect(
        user = connect_kwargs['user'],
        password = connect_kwargs['password'],
        account = connect_kwargs['account'],
        account_name = connect_kwargs['account_name'],
        #host = connect_kwargs['host'],
        database = connect_kwargs['database'],
        schema = connect_kwargs['schema'],
        role = connect_kwargs['role'],
    )
    try:
        cs = conn.cursor()
        # Ensure database/schema are set for session
        db = connect_kwargs['database']
        schema = connect_kwargs['schema']
        # If database not set, allow fully-qualified SNOWFLAKE_TABLE to set session
        if not db and table_name.count('.') == 2:
            db, schema, short_table = table_name.split('.')
            cs.execute(f'USE DATABASE "{db}"')
            cs.execute(f'USE SCHEMA "{db}"."{schema}"')
            table_name = short_table
        else:
            if db:
                cs.execute(f'USE DATABASE "{db}"')
            if schema:
                cs.execute(f'USE SCHEMA "{db}"."{schema}"')

        try:
            cs.execute(create_table_sql)
            if transformed:
                cs.executemany(insert_sql, transformed)
        finally:
            cs.close()
    finally:
        conn.close()




if __name__ == "__main__":
    dry_run_flag = os.getenv('DRY_RUN', '0') in ('1', 'true', 'True')
    run_stock_job(dry_run=dry_run_flag)