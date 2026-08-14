import psycopg2
from config import settings

conn = psycopg2.connect(settings.database_url)
conn.autocommit = True
cur = conn.cursor()

try:
    cur.execute("ALTER TABLE watchlist_coins ADD COLUMN criteria_ids JSON DEFAULT '[\"gcdw_middle_line_break\"]';")
    print('Added criteria_ids')
except Exception as e:
    print(f'Error adding criteria_ids: {e}')

try:
    cur.execute("ALTER TABLE watchlist_coins ADD COLUMN invalidation_ids JSON DEFAULT '[\"price_break_high\", \"new_gcdw_cycle\"]';")
    print('Added invalidation_ids')
except Exception as e:
    print(f'Error adding invalidation_ids: {e}')

cur.close()
conn.close()
