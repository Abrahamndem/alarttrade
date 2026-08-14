import psycopg2
from config import settings

conn = psycopg2.connect(settings.database_url)
conn.autocommit = True
cur = conn.cursor()

try:
    cur.execute("UPDATE watchlist_coins SET invalidation_ids = '[]'::json;")
    print('Successfully reset all existing invalidation rules to empty []')
except Exception as e:
    print(f'Error updating invalidation_ids: {e}')

cur.close()
conn.close()
