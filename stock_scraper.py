#!/usr/bin/env python3
"""
Download OHLCV from Yahoo Finance (via yfinance) and store into a SQLite DB.

Schema:
  prices(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ticker TEXT NOT NULL,
    ts TIMESTAMP NOT NULL,       -- UTC ISO-8601
    open REAL,
    high REAL,
    low REAL,
    close REAL,
    volume REAL,
    source TEXT NOT NULL,
    UNIQUE(ticker, ts, source) ON CONFLICT IGNORE
  )
"""

import sqlite3
from datetime import datetime, timedelta, timezone
from typing import Optional, Iterable, Tuple

import pandas as pd
import yfinance as yf

# ----------------------
# Config
# ----------------------
DB_FILE = "stocks.sqlite"
TICKER = "TSLA"  # Example ticker
YEARS_TO_SCRAPE = 3
EARLIEST_DATE = "2022-09-28"  # Optional (YYYY-MM-DD). If set, overrides YEARS_TO_SCRAPE.
SOURCE = "Yahoo Finance"

# ----------------------
# Helpers
# ----------------------
def parse_earliest_date(s: Optional[str]) -> Optional[datetime]:
    if not s:
        return None
    return datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=timezone.utc)

def compute_start_date() -> datetime:
    if EARLIEST_DATE:
        return parse_earliest_date(EARLIEST_DATE)  # type: ignore
    # Otherwise, go back by YEARS_TO_SCRAPE
    today_utc = datetime.now(timezone.utc)
    return today_utc - timedelta(days=int(365.25 * YEARS_TO_SCRAPE))

def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS prices (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ticker TEXT NOT NULL,
            ts TIMESTAMP NOT NULL,
            open REAL,
            high REAL,
            low REAL,
            close REAL,
            volume REAL,
            source TEXT NOT NULL,
            UNIQUE(ticker, ts, source) ON CONFLICT IGNORE
        );
    """)
    # Optional: helpful indexes for queries
    conn.execute("CREATE INDEX IF NOT EXISTS idx_prices_ticker_ts ON prices(ticker, ts);")
    conn.commit()

def get_last_ts(conn: sqlite3.Connection, ticker: str, source: str) -> Optional[datetime]:
    cur = conn.execute(
        "SELECT MAX(ts) FROM prices WHERE ticker = ? AND source = ?;",
        (ticker, source),
    )
    row = cur.fetchone()
    if row and row[0]:
        # SQLite returns string timestamps; parse as UTC
        return datetime.fromisoformat(row[0]).replace(tzinfo=timezone.utc)
    return None

def fetch_ohlcv(ticker: str, start_dt_utc: datetime) -> pd.DataFrame:
    """
    Fetch daily OHLCV from Yahoo Finance. Returns DataFrame with UTC index and
    columns: open, high, low, close, volume.
    """
    start_str = start_dt_utc.date().isoformat()
    df = yf.download(
        ticker,
        start=start_str,
        interval="1d",
        progress=False,
        auto_adjust=False,
        actions=False,
        group_by="column",   # <-- critical: avoid MultiIndex by ticker
        threads=True,
    )

    if df is None or df.empty:
        return pd.DataFrame(columns=["open", "high", "low", "close", "volume"])

    # If yfinance still returns a MultiIndex (rare), collapse/select for this ticker.
    if isinstance(df.columns, pd.MultiIndex):
        # Try to select the subframe for the ticker
        try:
            df = df.xs(ticker, axis=1, level=1)
        except Exception:
            # Fallback: flatten columns like ('Open','TSLA') -> 'open'
            df.columns = [str(c[0]).lower() for c in df.columns]

    # Normalize column names (handles 'Open', 'High', etc.)
    df.columns = [str(c).lower().strip().replace(" ", "_") for c in df.columns]

    # Map/keep what we need
    col_map = {
        "open": "open",
        "high": "high",
        "low": "low",
        "close": "close",
        "volume": "volume",
        # 'adj close' sometimes appears; we don't store it
        "adj_close": "adj_close",
        "adj close": "adj_close",
    }
    # Keep only columns we know about, then rename
    df = df[[c for c in df.columns if c in col_map]].rename(columns=col_map)

    # Ensure required columns exist
    required = ["open", "high", "low", "close", "volume"]
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise KeyError(
            f"Missing required columns {missing}. Got columns: {list(df.columns)}. "
            "Try upgrading yfinance: pip install -U yfinance"
        )

    # Drop rows where all OHLC are NaN (occasional holidays/partials)
    df = df.dropna(subset=["open", "high", "low", "close"], how="all")

    # Make index timezone-aware UTC
    if df.index.tz is None:
        df.index = df.index.tz_localize(timezone.utc)
    else:
        df.index = df.index.tz_convert(timezone.utc)

    # Keep canonical order
    df = df[["open", "high", "low", "close", "volume"]].sort_index()
    return df


def rows_from_df(df: pd.DataFrame, ticker: str, source: str) -> Iterable[Tuple]:
    for ts, row in df.iterrows():
        # Ensure ISO8601 with Z-style UTC (SQLite stores as TEXT fine)
        ts_iso = ts.astimezone(timezone.utc).replace(tzinfo=timezone.utc).isoformat()
        yield (
            ticker,
            ts_iso,
            float(row["open"]) if pd.notna(row["open"]) else None,
            float(row["high"]) if pd.notna(row["high"]) else None,
            float(row["low"]) if pd.notna(row["low"]) else None,
            float(row["close"]) if pd.notna(row["close"]) else None,
            float(row["volume"]) if pd.notna(row["volume"]) else None,
            source,
        )

def upsert_prices(conn: sqlite3.Connection, rows: Iterable[Tuple]) -> int:
    sql = """
        INSERT INTO prices (ticker, ts, open, high, low, close, volume, source)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(ticker, ts, source) DO NOTHING;
    """
    cur = conn.cursor()
    cur.executemany(sql, rows)
    conn.commit()
    return cur.rowcount  # number of rows actually inserted (ignores conflicts)

# ----------------------
# Main
# ----------------------
def main():
    start_dt = compute_start_date()

    with sqlite3.connect(DB_FILE) as conn:
        ensure_schema(conn)

        # Incremental: if data exists, continue from the day after the last timestamp
        last = get_last_ts(conn, TICKER, SOURCE)
        if last and (EARLIEST_DATE is None or last > start_dt):
            start_dt = (last + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=timezone.utc)

        print(f"[INFO] Fetching {TICKER} from {start_dt.date().isoformat()} (UTC) via {SOURCE}…")
        df = fetch_ohlcv(TICKER, start_dt)
        if df.empty:
            print("[INFO] No new data returned.")
            return

        inserted = upsert_prices(conn, rows_from_df(df, TICKER, SOURCE))
        print(f"[INFO] Downloaded {len(df)} rows; inserted {inserted} new rows into {DB_FILE}.")

if __name__ == "__main__":
    main()
