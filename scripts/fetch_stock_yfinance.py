# scripts/fetch_stock_yfinance.py
import os
import time
import traceback
import yfinance as yf
import psycopg2
from psycopg2.extras import RealDictCursor

def get_postgres_conn():
    return psycopg2.connect(
        dbname=os.getenv("POSTGRES_DB", "stocks"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", "postgres"),
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", 5432))
    )

def parse_and_upsert(symbol, info, conn):
    # Basic table creation + insertion (idempotent)
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS stock_data (
                id SERIAL PRIMARY KEY,
                symbol VARCHAR(16),
                price FLOAT,
                previous_close FLOAT,
                open_price FLOAT,
                day_high FLOAT,
                day_low FLOAT,
                volume BIGINT,
                ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        # Defensive extraction (some fields may be missing)
        price = info.get("regularMarketPrice")
        prev_close = info.get("previousClose")
        open_price = info.get("open")
        day_high = info.get("dayHigh")
        day_low = info.get("dayLow")
        volume = info.get("volume")

        # Insert row only if we have at least price
        if price is None:
            raise ValueError(f"No regularMarketPrice for {symbol}")

        cur.execute("""
            INSERT INTO stock_data (symbol, price, previous_close, open_price, day_high, day_low, volume)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, (symbol, price, prev_close, open_price, day_high, day_low, volume))

    conn.commit()

def fetch_and_store(symbol="AAPL"):
    try:
        ticker = yf.Ticker(symbol)

        # Try .info (fast) but fallback to history if necessary
        info = {}
        try:
            info = ticker.info or {}
        except Exception:
            # yfinance sometimes fails .info; fall back
            info = {}

        if not info:
            # fallback: use history snapshot and synthesize
            hist = ticker.history(period="2d", interval="1m")
            if hist.empty:
                raise RuntimeError("Empty history data")
            latest = hist.iloc[-1]
            info = {
                "regularMarketPrice": float(latest["Close"]),
                "open": float(latest["Open"]),
                "dayHigh": float(latest["High"]),
                "dayLow": float(latest["Low"]),
                "volume": int(latest["Volume"]),
                "previousClose": float(hist.iloc[-2]["Close"]) if len(hist) > 1 else None
            }

        # Connect DB and insert
        conn = get_postgres_conn()
        parse_and_upsert(symbol, info, conn)
        conn.close()
        print(f"[OK] Inserted {symbol} at {info.get('regularMarketPrice')}")

    except Exception as e:
        # robust error handling — log stack trace
        print(f"[ERROR] while fetching {symbol}: {e}")
        traceback.print_exc()

if __name__ == "__main__":
    # allow calling with symbol env var
    symbol = os.getenv("SYMBOL", "AAPL")
    fetch_and_store(symbol)
