#!/usr/bin/env python3
import psycopg2, os
conn = psycopg2.connect(dbname='ordersdb', user='debezium', password='dbz', host=os.getenv('PGHOST','localhost'), port=5432)
cur = conn.cursor()
cur.execute("INSERT INTO users (id,name,region) VALUES (gen_random_uuid(), 'Charlie', 'us-east-1') RETURNING id")
uid = cur.fetchone()[0]
conn.commit()
cur.execute("INSERT INTO orders (id, user_id, amount, currency, status) VALUES (gen_random_uuid(), %s, 99.99, 'USD', 'PAID')", (uid,))
conn.commit()
print('Inserted sample user and order', uid)
cur.close()
conn.close()
