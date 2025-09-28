import requests
from dotenv import load_dotenv
import os
import csv

load_dotenv()

POLYGON_API_KEY = os.getenv("POLYGON_API_KEY")

LIMIT = 1000  # max is 1000

url = f"https://api.polygon.io/v3/reference/tickers?market=stocks&active=true&order=asc&limit={LIMIT}&sort=ticker&apiKey={POLYGON_API_KEY}"
response = requests.get(url)
tickers = []

data = response.json()
for ticker in data['results']:
    tickers.append(ticker)


# Limit 'next_url' requests to 4
next_url_requests = 0
while 'next_url' in data and next_url_requests < 4:
    print('requesting next page', data['next_url'])
    response = requests.get(data['next_url'] + f'&apiKey={POLYGON_API_KEY}')
    data = response.json()
    for ticker in data.get('results', []):
        tickers.append(ticker)
    next_url_requests += 1




# Define the CSV schema based on example_ticker
csv_columns = [
    'ticker', 
    'name', 
    'market', 
    'locale', 
    'primary_exchange', 
    'type', 
    'active',
    'currency_name', 
    'cik', 
    'composite_figi', 
    'share_class_figi', 
    'last_updated_utc'
]

output_file = 'tickers.csv'
# Write tickers to CSV
with open(output_file, 'w', newline='', encoding='utf-8') as csvfile:
    writer = csv.DictWriter(csvfile, fieldnames=csv_columns)
    writer.writeheader()
    for ticker in tickers:
        # Only write keys that match the schema
        row = {key: ticker.get(key, '') for key in csv_columns}
        writer.writerow(row)

print(f"Wrote {len(tickers)} rows to {output_file}")