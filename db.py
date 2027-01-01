import os
import psycopg2
from psycopg2.extras import RealDictCursor
from psycopg2.pool import ThreadedConnectionPool

DB_URL = os.getenv("DB_URL")
if not DB_URL:
  raise RuntimeError("DB_URL environment variable is required")

_pool = ThreadedConnectionPool(
    minconn=1, maxconn=25, dsn=DB_URL, cursor_factory=RealDictCursor
)

class _PooledConn:

  def __init__(self):
    self._conn = _pool.getconn()
    try:
      if self._conn.closed:
        raise psycopg2.InterfaceError("closed")
      with self._conn.cursor() as cur:
        cur.execute("SELECT 1")
    except Exception:
      _pool.putconn(self._conn, close=True)
      self._conn = _pool.getconn()

  def __enter__(self):
    return self._conn

  def __exit__(self, exc_type, exc_val, exc_tb):
    try:
      if self._conn.closed:
        _pool.putconn(self._conn, close=True)
        return
      if exc_type:
        self._conn.rollback()
      else:
        self._conn.commit()
      _pool.putconn(self._conn)
    except Exception:
      _pool.putconn(self._conn, close=True)

def get_conn():
  return _PooledConn()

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
                setup_tag VARCHAR(50),
                reason TEXT
            );
        """)
    cur.execute("""
            ALTER TABLE trade_signals
            ADD COLUMN IF NOT EXISTS trail_count INT DEFAULT 0;
        """)
    cur.execute("""
            ALTER TABLE trade_signals
            ADD COLUMN IF NOT EXISTS setup_tag VARCHAR(50);
        """)
