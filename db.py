import os

import psycopg2
from psycopg2.extras import RealDictCursor

DB_URL = os.getenv("DB_URL")
if not DB_URL:
  raise RuntimeError("DB_URL environment variable is required")

def get_conn():
  return psycopg2.connect(DB_URL, cursor_factory=RealDictCursor)

def setup_tables():
  with get_conn() as conn, conn.cursor() as cur:
    cur.execute("""
            CREATE TABLE IF NOT EXISTS trade_signals (
                id SERIAL PRIMARY KEY,
                created_at TIMESTAMP,
                closed_at TIMESTAMP,
                symbol VARCHAR(20),
                strike INT,
                opt_type VARCHAR(5),
                expiry DATE,
                entry_ltp NUMERIC(10,2),
                target_ltp NUMERIC(10,2),
                sl_ltp NUMERIC(10,2),
                exit_ltp NUMERIC(10,2),
                qty INT,
                status VARCHAR(15) DEFAULT 'OPEN',
                net_pnl NUMERIC(10,2) DEFAULT 0,
                trail_count INT DEFAULT 0,
                reason TEXT
            );
        """)
    # जुन्या टेबलमध्ये trail_count कॉलम नसल्यास सुरक्षितपणे जोडणे
    cur.execute("""
            ALTER TABLE trade_signals
            ADD COLUMN IF NOT EXISTS trail_count INT DEFAULT 0;
        """)
