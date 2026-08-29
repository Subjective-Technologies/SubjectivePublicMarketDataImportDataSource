import sqlite3
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from subjective_abstract_data_source_package import SubjectiveDataSource

from trading_contracts.market import iso_from_millis
from trading_contracts.plugin_support import BinancePublicClient, icon_for, symbols_from

INTERVAL_MS = {"1m": 60_000, "5m": 300_000}


class SubjectivePublicMarketDataImportDataSource(SubjectiveDataSource):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        default_db = Path(__file__).resolve().parents[2] / "storage" / "klines.sqlite"
        self.db_path = Path(self._connection.get("db_path") or default_db).expanduser()
        self.base_url = self._connection.get("base_url", "https://api.binance.com")
        self.client = BinancePublicClient(self.base_url, float(self._connection.get("timeout_sec", 10)))

    @classmethod
    def connection_schema(cls):
        return {
            "base_url": {"type": "url", "label": "Binance Base URL", "default": "https://api.binance.com"},
            "db_path": {"type": "file_path", "label": "SQLite Cache"},
            "watch_symbols": {"type": "textarea", "label": "Watch Symbols"},
            "intervals": {"type": "textarea", "label": "Intervals", "default": "1m"},
            "lookback_bars": {"type": "int", "label": "Lookback Bars", "default": 500, "min": 1},
            "watchlist": {"type": "textarea", "label": "Legacy Watchlist"},
            "interval": {"type": "select", "label": "Interval", "options": ["1m", "5m"], "default": "1m"},
            "timeout_sec": {"type": "number", "label": "Timeout Seconds", "default": 10},
        }

    @classmethod
    def request_schema(cls):
        return {
            "symbols": {"type": "array", "label": "Symbols"},
            "symbol": {"type": "text", "label": "Symbol"},
            "interval": {"type": "text", "label": "Interval"},
            "intervals": {"type": "array", "label": "Intervals"},
            "start_time": {"type": "int", "label": "Start Milliseconds"},
            "end_time": {"type": "int", "label": "End Milliseconds"},
            "start_ts": {"type": "text", "label": "Start Timestamp"},
            "end_ts": {"type": "text", "label": "End Timestamp"},
            "lookback_bars": {"type": "int", "label": "Lookback Bars"},
        }

    @classmethod
    def output_schema(cls):
        return {"events": {"type": "array", "label": "Kline Events"}, "cache_path": {"type": "text", "label": "Cache Path"}, "rest_calls": {"type": "int", "label": "REST Calls"}, "error": {"type": "text", "label": "Error"}}

    @classmethod
    def icon(cls):
        return icon_for(__file__)

    def _connect(self):
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.db_path)
        connection.execute(
            "CREATE TABLE IF NOT EXISTS klines (symbol TEXT NOT NULL, interval TEXT NOT NULL, open_time INTEGER NOT NULL, open TEXT NOT NULL, high TEXT NOT NULL, low TEXT NOT NULL, close TEXT NOT NULL, volume TEXT NOT NULL, close_time INTEGER NOT NULL, PRIMARY KEY(symbol, interval, open_time))"
        )
        return connection

    @staticmethod
    def _ranges(missing, step):
        if not missing:
            return []
        ranges = []
        start = previous = missing[0]
        for value in missing[1:]:
            if value != previous + step:
                ranges.append((start, previous))
                start = value
            previous = value
        ranges.append((start, previous))
        return ranges

    @staticmethod
    def _row(raw):
        if isinstance(raw, dict):
            return (
                int(raw["open_time"]), str(raw["open"]), str(raw["high"]), str(raw["low"]),
                str(raw["close"]), str(raw["volume"]), int(raw.get("close_time", raw["open_time"])),
            )
        return (int(raw[0]), str(raw[1]), str(raw[2]), str(raw[3]), str(raw[4]), str(raw[5]), int(raw[6]))

    @staticmethod
    def _millis(value):
        if value in (None, ""):
            return None
        if isinstance(value, (int, float)) or str(value).strip().isdigit():
            return int(float(value))
        return int(datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp() * 1000)

    @staticmethod
    def _intervals(value):
        if isinstance(value, str):
            value = value.replace(",", " ").split()
        if not isinstance(value, (list, tuple, set)):
            value = [value] if value else []
        return list(dict.fromkeys(str(item).strip() for item in value if str(item).strip()))

    def _range(self, request, step):
        start_time = self._millis(request.get("start_time", request.get("start_ts")))
        end_time = self._millis(request.get("end_time", request.get("end_ts")))
        lookback = max(1, int(request.get("lookback_bars", self._connection.get("lookback_bars", 500))))
        if end_time is None:
            end_time = (int(time.time() * 1000) // step) * step - step
        else:
            end_time = (end_time // step) * step
        if start_time is None:
            start_time = end_time - (lookback - 1) * step
        else:
            start_time = (start_time // step) * step
        return start_time, end_time

    def _fetch_gap(self, symbol, interval, range_start, range_end, step):
        rows = []
        calls = 0
        cursor = range_start
        while cursor <= range_end:
            chunk_end = min(range_end, cursor + (999 * step))
            rows.extend(self.client.klines(symbol, interval, cursor, chunk_end, limit=1000))
            calls += 1
            cursor = chunk_end + step
        return rows, calls

    def run(self, request):
        request = request or {}
        intervals = self._intervals(
            request.get("intervals")
            or request.get("interval")
            or self._connection.get("intervals")
            or self._connection.get("interval")
            or "1m"
        )
        if not intervals or any(interval not in INTERVAL_MS for interval in intervals):
            return {"events": [], "cache_path": str(self.db_path), "rest_calls": 0, "error": "intervals must contain only 1m or 5m"}
        symbols = symbols_from(
            request.get("symbols")
            or request.get("symbol")
            or self._connection.get("watch_symbols")
            or self._connection.get("watchlist")
        )
        if not symbols:
            return {"events": [], "cache_path": str(self.db_path), "rest_calls": 0, "error": "symbols are required"}
        try:
            with self._connect() as connection:
                rest_calls = 0
                ranges = {}
                for interval in intervals:
                    step = INTERVAL_MS[interval]
                    start_time, end_time = self._range(request, step)
                    if end_time < start_time:
                        raise ValueError("range must be valid")
                    ranges[interval] = (start_time, end_time)
                    expected = list(range(start_time, end_time + 1, step))
                    expected_set = set(expected)
                    for symbol in symbols:
                        rows = connection.execute(
                            "SELECT open_time FROM klines WHERE symbol=? AND interval=? AND open_time BETWEEN ? AND ?",
                            (symbol, interval, start_time, end_time),
                        ).fetchall()
                        present = {row[0] for row in rows}
                        missing = [value for value in expected if value not in present]
                        for range_start, range_end in self._ranges(missing, step):
                            raw_rows, calls = self._fetch_gap(symbol, interval, range_start, range_end, step)
                            rest_calls += calls
                            normalized = [self._row(raw) for raw in raw_rows]
                            connection.executemany(
                                "INSERT OR REPLACE INTO klines(symbol, interval, open_time, open, high, low, close, volume, close_time) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                                [(symbol, interval, *row) for row in normalized if row[0] in expected_set],
                            )
                events = []
                for interval, (start_time, end_time) in ranges.items():
                    for symbol in symbols:
                        rows = connection.execute(
                            "SELECT open_time, open, high, low, close, volume, close_time FROM klines WHERE symbol=? AND interval=? AND open_time BETWEEN ? AND ? ORDER BY open_time",
                            (symbol, interval, start_time, end_time),
                        ).fetchall()
                        events.extend(
                            {
                                "kind": "kline", "exchange": "binance", "symbol": symbol,
                                "ts": iso_from_millis(row[6]), "source": "sqlite_kline_cache", "interval": interval,
                                "open_time": row[0], "open": row[1], "high": row[2], "low": row[3],
                                "close": row[4], "last": row[4], "volume": row[5], "close_time": row[6],
                            }
                            for row in rows
                        )
            return {"events": events, "cache_path": str(self.db_path), "rest_calls": rest_calls, "error": ""}
        except Exception as exc:
            return {"events": [], "cache_path": str(self.db_path), "rest_calls": locals().get("rest_calls", 0), "error": str(exc)}
