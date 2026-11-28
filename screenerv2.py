#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MTF Confluence Dashboard  -  ICT / SMC checklist scanner + signal generator
                          + manual position analyser
                          + all-pairs rally screener

Pydroid 3 ready. Open the file, press ▶, tap the printed URL in Chrome.
Stops via the on-page "Stop server" button or the ■ button in Pydroid.

Chart TFs: 5m · 15m · 30m · 1h · 4h · 12h · 1d
Output per scan: a PREMIUM / STANDARD / ARMED / WATCHLIST / NO-SETUP signal
for the stronger side, with entry zone, stop, 3-step TP ladder, R:R per
target, position sizing and confidence score, plus the full 100-pt checklist.

Screener: fetches EVERY available perpetual contract from the exchange,
ranks them by rally likelihood (0-100) and shows the best-configured long
entry, stop, TP ladder and position size for a given account + risk %.

Manual position analyser: fill in your own limit or stop/conditional order,
stop loss and TP and the app gives you a PASS / CAUTION / AVOID verdict.

Educational tool, not financial advice.
"""

import json
import os
import random
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import webbrowser
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# =============================================================================
#  CONFIG
# =============================================================================
HOST = "127.0.0.1"
PORT = 8000
DEMO_MODE = os.environ.get("CONFLUENCE_DEMO") == "1"

HTTP_TIMEOUT = 12
CACHE_TTL = 8
DISPLAY_UTC_OFFSET = 3
DISPLAY_TZ = "EAT"

D_LEN = 3
SW_LEN = 5
RANGE_LEN = 20
WIN = 30
DISP_MULT = 1.0
VOL_MULT = 1.5
MIN_RR = 2.0
DRAW_RR = 3.0
MIN_TP_ATR = 1.0
A_PLUS = 80
B_GRADE = 65

FUND_FLAT = 0.0001
FUND_ELEV = 0.0002
OI_FLUSH_PCT = 1.5
OI_RISE_PCT = 1.0
OI_CROWD_PCT = 3.0

CHART_TFS = ("5m", "15m", "30m", "1h", "4h", "12h", "1d")
LTF_MAP = {
    "5m": "1m",
    "15m": "5m",
    "30m": "5m",
    "1h": "15m",
    "4h": "1h",
    "12h": "4h",
    "1d": "4h",
}
DAY_MS = 86400000

# ---- screener defaults ------------------------------------------------------
SCREENER_DEFAULT_TF = os.environ.get("SCREENER_TF", "1h")
SCREENER_WORKERS = int(os.environ.get("SCREENER_WORKERS", "6"))
SCREENER_MIN_SCORE = int(os.environ.get("SCREENER_MIN_SCORE", "30"))
SCREENER_DEFAULT_ACCT = 1000.0
SCREENER_DEFAULT_RISK = 1.0
SCREENER_MAX_SYMBOLS = int(os.environ.get("SCREENER_MAX_SYMBOLS", "600"))


# =============================================================================
#  HTTP + FEEDS
# =============================================================================
class FeedError(Exception):
    pass


_cache = {}
_cache_lock = threading.Lock()
_shutdown_event = threading.Event()


def http_json(url, params=None):
    if params:
        url = url + "?" + urllib.parse.urlencode(params)
    now = time.time()
    with _cache_lock:
        hit = _cache.get(url)
        if hit and now - hit[0] < CACHE_TTL:
            return hit[1]
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (confluence-dashboard)"})
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as r:
            data = json.loads(r.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        try:
            body = json.loads(e.read().decode("utf-8"))
            msg = body.get("msg") or body.get("retMsg") or str(body)
        except Exception:
            msg = e.reason
        raise FeedError("HTTP %s: %s" % (e.code, msg))
    except urllib.error.URLError as e:
        raise FeedError("network error: %s" % (e.reason,))
    except Exception as e:
        raise FeedError("request failed: %s" % (e,))
    with _cache_lock:
        if len(_cache) > 300:
            _cache.clear()
        _cache[url] = (now, data)
    return data


class Feed(object):
    name = "?"

    def klines(self, symbol, interval, limit):
        raise NotImplementedError

    def funding(self, symbol):
        raise NotImplementedError

    def oi_hist(self, symbol, period, limit):
        raise NotImplementedError

    def all_perpetual_symbols(self):
        raise NotImplementedError


class Binance(Feed):
    name = "Binance Futures"
    base = "https://fapi.binance.com"

    def klines(self, symbol, interval, limit):
        rows = http_json(self.base + "/fapi/v1/klines",
                         {"symbol": symbol, "interval": interval, "limit": limit})
        return [(int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5])) for r in rows]

    def funding(self, symbol):
        pi = http_json(self.base + "/fapi/v1/premiumIndex", {"symbol": symbol})
        cur = float(pi["lastFundingRate"])
        hist = http_json(self.base + "/fapi/v1/fundingRate", {"symbol": symbol, "limit": 8})
        return cur, [float(x["fundingRate"]) for x in hist]

    def oi_hist(self, symbol, period, limit):
        rows = http_json(self.base + "/futures/data/openInterestHist",
                         {"symbol": symbol, "period": period, "limit": limit})
        return [float(r["sumOpenInterest"]) for r in rows]

    def all_perpetual_symbols(self):
        """GET /fapi/v1/exchangeInfo → filter contractType=PERPETUAL & status=TRADING."""
        d = http_json(self.base + "/fapi/v1/exchangeInfo")
        out = []
        for s in d.get("symbols", []):
            if s.get("contractType") != "PERPETUAL":
                continue
            if s.get("status") != "TRADING":
                continue
            sym = s.get("symbol")
            if sym and sym.endswith(("USDT", "USDC", "BUSD")):
                out.append(sym)
        out.sort()
        return out


class Bybit(Feed):
    name = "Bybit Linear"
    base = "https://api.bybit.com"
    IV = {
        "1m": "1", "5m": "5", "15m": "15", "30m": "30",
        "1h": "60", "4h": "240", "12h": "720", "1d": "D", "1w": "W",
    }
    OI = {
        "5m": "5min", "15m": "15min", "30m": "30min",
        "1h": "1h", "4h": "4h", "12h": "4h", "1d": "1d",
    }

    def _result(self, path, params):
        d = http_json(self.base + path, params)
        if d.get("retCode") != 0:
            raise FeedError("Bybit: %s" % d.get("retMsg"))
        return d["result"]

    def klines(self, symbol, interval, limit):
        res = self._result("/v5/market/kline", {"category": "linear", "symbol": symbol,
                                                "interval": self.IV[interval],
                                                "limit": min(limit, 1000)})
        rows = [(int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5]))
                for r in res["list"]]
        rows.reverse()
        return rows

    def funding(self, symbol):
        t = self._result("/v5/market/tickers", {"category": "linear", "symbol": symbol})["list"][0]
        cur = float(t["fundingRate"])
        h = self._result("/v5/market/funding/history",
                         {"category": "linear", "symbol": symbol, "limit": 8})["list"]
        hist = [float(x["fundingRate"]) for x in h]
        hist.reverse()
        return cur, hist

    def oi_hist(self, symbol, period, limit):
        res = self._result("/v5/market/open-interest",
                           {"category": "linear", "symbol": symbol,
                            "intervalTime": self.OI[period], "limit": limit})
        vals = [float(x["openInterest"]) for x in res["list"]]
        vals.reverse()
        return vals

    def all_perpetual_symbols(self):
        """Paginated GET /v5/market/instruments-info?category=linear → filter perpetual."""
        out = []
        cursor = ""
        while True:
            params = {"category": "linear", "limit": 1000}
            if cursor:
                params["cursor"] = cursor
            res = self._result("/v5/market/instruments-info", params)
            for item in res.get("list", []):
                if item.get("contractType") != "LinearPerpetual":
                    continue
                if item.get("status") != "Trading":
                    continue
                sym = item.get("symbol")
                if sym:
                    out.append(sym)
            cursor = res.get("nextPageCursor") or ""
            if not cursor:
                break
        out.sort()
        return out


class DemoFeed(Feed):
    """Synthetic random-walk data for offline UI testing (CONFLUENCE_DEMO=1)."""
    name = "DEMO (synthetic)"
    _base = {}

    def _rows5(self, symbol):
        if symbol in self._base:
            return self._base[symbol]
        rnd = random.Random(sum(ord(c) for c in symbol))
        n = 60000
        step = 300000
        t0 = (int(time.time() * 1000) // step) * step - (n - 1) * step
        p = 1.5
        rows = []
        for i in range(n):
            o = p
            vol = 0.0035 * (1.0 + 0.6 * abs(rnd.gauss(0, 1)))
            c = o * (1.0 + rnd.gauss(0, vol))
            hi = max(o, c) * (1.0 + abs(rnd.gauss(0, vol * 0.6)))
            lo = min(o, c) * (1.0 - abs(rnd.gauss(0, vol * 0.6)))
            v = 1000.0 * (1.0 + abs(rnd.gauss(0, 1.2)))
            rows.append((t0 + i * step, o, hi, lo, c, v))
            p = c
        self._base[symbol] = rows
        return rows

    @staticmethod
    def _bucket(t, tf):
        if tf == "1w":
            return ((t // DAY_MS + 3) // 7) * 7 * DAY_MS - 3 * DAY_MS
        mins = {"1m": 1, "5m": 5, "15m": 15, "30m": 30, "1h": 60,
                "4h": 240, "12h": 720, "1d": 1440}[tf]
        w = mins * 60000
        return (t // w) * w

    def klines(self, symbol, interval, limit):
        rows = self._rows5(symbol)
        out = []
        cur = None
        for (t, o, h, l, c, v) in rows:
            b = self._bucket(t, interval)
            if cur is None or cur[0] != b:
                if cur is not None:
                    out.append(tuple(cur))
                cur = [b, o, h, l, c, v]
            else:
                cur[2] = max(cur[2], h)
                cur[3] = min(cur[3], l)
                cur[4] = c
                cur[5] += v
        if cur is not None:
            out.append(tuple(cur))
        return out[-limit:]

    def funding(self, symbol):
        rnd = random.Random(len(symbol))
        return rnd.uniform(-0.0003, 0.0004), [rnd.uniform(-0.0002, 0.0003) for _ in range(8)]

    def oi_hist(self, symbol, period, limit):
        rnd = random.Random(len(symbol) + 7)
        v = 1e6
        out = []
        for _ in range(limit):
            v *= 1.0 + rnd.gauss(0, 0.006)
            out.append(v)
        return out

    def all_perpetual_symbols(self):
        base = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT",
                "DOGEUSDT", "ADAUSDT", "AVAXUSDT", "LINKUSDT", "SUIUSDT"]
        return base + ["DEMO%dUSDT" % i for i in range(40)]


# =============================================================================
#  SERIES HELPERS
# =============================================================================
class Bars(object):
    def __init__(self, rows):
        self.t = [r[0] for r in rows]
        self.o = [r[1] for r in rows]
        self.h = [r[2] for r in rows]
        self.l = [r[3] for r in rows]
        self.c = [r[4] for r in rows]
        self.v = [r[5] for r in rows]

    def __len__(self):
        return len(self.t)

    def closed(self):
        b = Bars([])
        for k in ("t", "o", "h", "l", "c", "v"):
            setattr(b, k, getattr(self, k)[:-1])
        return b


def atr_series(b, n=14):
    out = [None] * len(b)
    if len(b) < n:
        return out
    tr = []
    for i in range(len(b)):
        if i == 0:
            tr.append(b.h[i] - b.l[i])
        else:
            pc = b.c[i - 1]
            tr.append(max(b.h[i] - b.l[i], abs(b.h[i] - pc), abs(b.l[i] - pc)))
    a = sum(tr[:n]) / n
    out[n - 1] = a
    for i in range(n, len(b)):
        a = (a * (n - 1) + tr[i]) / n
        out[i] = a
    return out


def sma_series(v, n):
    out = [None] * len(v)
    s = 0.0
    for i, x in enumerate(v):
        s += x
        if i >= n:
            s -= v[i - n]
        if i >= n - 1:
            out[i] = s / n
    return out


def pivots(series, left, right, high=True):
    out = []
    n = len(series)
    for i in range(left, n - right):
        v = series[i]
        lw = series[i - left:i]
        rw = series[i + 1:i + right + 1]
        if high:
            if v >= max(lw) and v > max(rw):
                out.append((i, v))
        else:
            if v <= min(lw) and v < min(rw):
                out.append((i, v))
    return out


def structure_bias(b, length):
    hs = [p for _, p in pivots(b.h, length, length, True)]
    ls = [p for _, p in pivots(b.l, length, length, False)]
    if len(hs) < 2 or len(ls) < 2:
        return 0
    if hs[-1] > hs[-2] and ls[-1] > ls[-2]:
        return 1
    if hs[-1] < hs[-2] and ls[-1] < ls[-2]:
        return -1
    return 0


def rsi_series(c, n=14):
    out = [None] * len(c)
    if len(c) <= n:
        return out
    gains = 0.0
    losses = 0.0
    for i in range(1, n + 1):
        ch = c[i] - c[i - 1]
        if ch > 0:
            gains += ch
        else:
            losses -= ch
    ag = gains / n
    al = losses / n
    out[n] = 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)
    for i in range(n + 1, len(c)):
        ch = c[i] - c[i - 1]
        g = ch if ch > 0 else 0.0
        l = -ch if ch < 0 else 0.0
        ag = (ag * (n - 1) + g) / n
        al = (al * (n - 1) + l) / n
        out[i] = 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)
    return out


def ema_series(c, n):
    out = [None] * len(c)
    if len(c) < n:
        return out
    k = 2.0 / (n + 1.0)
    s = sum(c[:n]) / n
    out[n - 1] = s
    for i in range(n, len(c)):
        s = c[i] * k + s * (1 - k)
        out[i] = s
    return out


def macd_series(c, fast=12, slow=26, sig_n=9):
    e_f = ema_series(c, fast)
    e_s = ema_series(c, slow)
    macd = [None if (a is None or b is None) else a - b for a, b in zip(e_f, e_s)]
    valid = [x for x in macd if x is not None]
    signal = [None] * len(c)
    hist = [None] * len(c)
    if len(valid) >= sig_n:
        start = next(i for i, x in enumerate(macd) if x is not None)
        k = 2.0 / (sig_n + 1.0)
        s = sum(valid[:sig_n]) / sig_n
        signal[start + sig_n - 1] = s
        for i in range(start + sig_n, len(macd)):
            s = macd[i] * k + s * (1 - k)
            signal[i] = s
        for i in range(len(c)):
            if macd[i] is not None and signal[i] is not None:
                hist[i] = macd[i] - signal[i]
    return macd, signal, hist


def bollinger_series(c, n=20, k=2.0):
    mid = sma_series(c, n)
    up = [None] * len(c)
    lo = [None] * len(c)
    for i in range(n - 1, len(c)):
        window = c[i - n + 1:i + 1]
        m = mid[i]
        if m is None:
            continue
        var = sum((x - m) ** 2 for x in window) / n
        sd = var ** 0.5
        up[i] = m + k * sd
        lo[i] = m - k * sd
    return up, mid, lo


def stoch_series(b, k=14, d=3, smooth=3):
    rawk = [None] * len(b)
    for i in range(k - 1, len(b)):
        hh = max(b.h[i - k + 1:i + 1])
        ll = min(b.l[i - k + 1:i + 1])
        if hh == ll:
            rawk[i] = 50.0
        else:
            rawk[i] = (b.c[i] - ll) / (hh - ll) * 100.0
    kk = [None] * len(b)
    for i in range(smooth - 1, len(b)):
        window = [x for x in rawk[i - smooth + 1:i + 1] if x is not None]
        if len(window) == smooth:
            kk[i] = sum(window) / smooth
    dd = [None] * len(b)
    for i in range(d - 1, len(b)):
        window = [x for x in kk[i - d + 1:i + 1] if x is not None]
        if len(window) == d:
            dd[i] = sum(window) / d
    return kk, dd


def adx_series(b, n=14):
    L = len(b)
    out_adx = [None] * L
    out_p = [None] * L
    out_n = [None] * L
    if L < n + 1:
        return out_adx, out_p, out_n
    tr = [0.0] * L
    pdm = [0.0] * L
    ndm = [0.0] * L
    for i in range(1, L):
        tr[i] = max(b.h[i] - b.l[i], abs(b.h[i] - b.c[i - 1]), abs(b.l[i] - b.c[i - 1]))
        up = b.h[i] - b.h[i - 1]
        dn = b.l[i - 1] - b.l[i]
        pdm[i] = up if up > dn and up > 0 else 0.0
        ndm[i] = dn if dn > up and dn > 0 else 0.0
    atr = sum(tr[1:n + 1]) / n
    pdi = sum(pdm[1:n + 1]) / n
    ndi = sum(ndm[1:n + 1]) / n
    for i in range(n, L):
        if i > n:
            atr = (atr * (n - 1) + tr[i]) / n
            pdi = (pdi * (n - 1) + pdm[i]) / n
            ndi = (ndi * (n - 1) + ndm[i]) / n
        p = 100.0 * pdi / atr if atr > 0 else 0.0
        m = 100.0 * ndi / atr if atr > 0 else 0.0
        dx = abs(p - m) / (p + m) * 100.0 if (p + m) > 0 else 0.0
        out_p[i] = p
        out_n[i] = m
        if i == n:
            out_adx[i] = dx
        else:
            out_adx[i] = (out_adx[i - 1] * (n - 1) + dx) / n
    return out_adx, out_p, out_n


def vwap_series(b):
    out = [None] * len(b)
    cur_day = None
    cum_pv = 0.0
    cum_v = 0.0
    for i in range(len(b)):
        day = b.t[i] - b.t[i] % DAY_MS
        if day != cur_day:
            cur_day = day
            cum_pv = 0.0
            cum_v = 0.0
        tp = (b.h[i] + b.l[i] + b.c[i]) / 3.0
        cum_pv += tp * b.v[i]
        cum_v += b.v[i]
        if cum_v > 0:
            out[i] = cum_pv / cum_v
    return out


def fvg_zones(b, label, max_age=150):
    zones = []
    n = len(b)
    for i in range(2, n):
        if b.l[i] > b.h[i - 2]:
            zones.append({"kind": "bull", "lo": b.h[i - 2], "hi": b.l[i], "idx": i, "alive": True, "tf": label})
        if b.h[i] < b.l[i - 2]:
            zones.append({"kind": "bear", "lo": b.h[i], "hi": b.l[i - 2], "idx": i, "alive": True, "tf": label})
        for z in zones:
            if z["alive"] and z["idx"] < i:
                if z["kind"] == "bull" and b.c[i] < z["lo"]:
                    z["alive"] = False
                elif z["kind"] == "bear" and b.c[i] > z["hi"]:
                    z["alive"] = False
    return [z for z in zones if z["alive"] and (n - 1 - z["idx"]) <= max_age]


def _nth_sunday(year, month, n):
    d = datetime(year, month, 1, tzinfo=timezone.utc)
    first = d + timedelta(days=(6 - d.weekday()) % 7)
    return first + timedelta(weeks=n - 1)


def ny_hour(ms):
    dt = datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc)
    start = _nth_sunday(dt.year, 3, 2).replace(hour=7)
    end = _nth_sunday(dt.year, 11, 1).replace(hour=6)
    off = -4 if start <= dt < end else -5
    return (dt + timedelta(hours=off)).hour


def killzone(ms):
    h = ny_hour(ms)
    if 20 <= h <= 23:
        return "Asia"
    if 2 <= h < 5:
        return "London"
    if 7 <= h < 10:
        return "New York AM"
    if 10 <= h < 12:
        return "London close / NY PM"
    return None


def fmt_time(ms):
    dt = datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc) + timedelta(hours=DISPLAY_UTC_OFFSET)
    return dt.strftime("%d %b %H:%M") + " " + DISPLAY_TZ


def fp(x):
    if x is None:
        return "-"
    ax = abs(x)
    if ax >= 1000:
        return "{:,.2f}".format(x)
    if ax >= 100:
        return "{:.2f}".format(x)
    if ax >= 1:
        return "{:.4f}".format(x)
    if ax >= 0.01:
        return "{:.5f}".format(x)
    return "{:.8f}".format(x)


def rnd(x):
    return None if x is None else float("%.8g" % x)


def _last(series):
    if not series:
        return None
    for x in reversed(series):
        if x is not None:
            return x
    return None


def bias_txt(v):
    return {1: "HH/HL (bullish)", -1: "LH/LL (bearish)", 0: "mixed"}[v]


# =============================================================================
#  SETUP STATE MACHINE
# =============================================================================
def run_setup(b, is_long, atr, vavg, pdmap):
    n = len(b)
    phc = dict((i + SW_LEN, p) for i, p in pivots(b.h, SW_LEN, SW_LEN, True))
    plc = dict((i + SW_LEN, p) for i, p in pivots(b.l, SW_LEN, SW_LEN, False))
    last_ph = None
    last_pl = None
    st = None
    for i in range(n):
        if i in phc:
            last_ph = phc[i]
        if i in plc:
            last_pl = plc[i]
        day = b.t[i] - b.t[i] % DAY_MS
        pdh, pdl = pdmap.get(day - DAY_MS, (None, None))
        o, h, l, c = b.o[i], b.h[i], b.l[i], b.c[i]
        if is_long:
            sw_hit = last_pl is not None and l < last_pl and c > last_pl
            pd_hit = pdl is not None and l < pdl and c > pdl
            ref = last_ph
        else:
            sw_hit = last_ph is not None and h > last_ph and c < last_ph
            pd_hit = pdh is not None and h > pdh and c < pdh
            ref = last_pl

        if st is not None:
            if i - st["bar"] > WIN or (is_long and c < st["ext"]) or ((not is_long) and c > st["ext"]):
                st = None

        if sw_hit or pd_hit:
            if sw_hit:
                lvl = last_pl if is_long else last_ph
                kind = "swing low" if is_long else "swing high"
            else:
                lvl = pdl if is_long else pdh
                kind = "previous-day low" if is_long else "previous-day high"
            st = {"bar": i, "ext": l if is_long else h, "ref": ref, "leg": h if is_long else l,
                  "mss": False, "disp": False, "fvg": None, "ob": None, "vol": False,
                  "level": lvl, "kind": kind}
        elif st is not None:
            if is_long:
                st["ext"] = min(st["ext"], l)
                st["leg"] = max(st["leg"], h)
            else:
                st["ext"] = max(st["ext"], h)
                st["leg"] = min(st["leg"], l)

        if st is not None:
            body = (c - o) if is_long else (o - c)
            a = atr[i]
            if a is not None and body >= DISP_MULT * a and not st["disp"]:
                st["disp"] = True
                for j in range(i - 1, max(0, st["bar"] - 3) - 1, -1):
                    if (is_long and b.c[j] < b.o[j]) or ((not is_long) and b.c[j] > b.o[j]):
                        st["ob"] = (b.l[j], b.h[j])
                        break
            if st["ref"] is not None and ((is_long and c > st["ref"]) or ((not is_long) and c < st["ref"])):
                st["mss"] = True
            va = vavg[i]
            if va is not None and b.v[i] >= VOL_MULT * va:
                st["vol"] = True
            if i > st["bar"] and i >= 2:
                if is_long and l > b.h[i - 2]:
                    st["fvg"] = (b.h[i - 2], l)
                if (not is_long) and h < b.l[i - 2]:
                    st["fvg"] = (h, b.l[i - 2])
    return st, last_ph, last_pl


def live_setup(st, is_long, n, live_h, live_l, price):
    if st is None:
        return None
    age = n - st["bar"]
    if age > WIN:
        return None
    if (is_long and price < st["ext"]) or ((not is_long) and price > st["ext"]):
        return None
    s = dict(st)
    if is_long:
        s["ext"] = min(s["ext"], live_l)
        s["leg"] = max(s["leg"], live_h)
    else:
        s["ext"] = max(s["ext"], live_h)
        s["leg"] = min(s["leg"], live_l)
    s["age"] = age
    return s


def ote_zone(s, is_long):
    rng = abs(s["leg"] - s["ext"])
    if rng <= 0:
        return None
    if is_long:
        return (s["leg"] - 0.79 * rng, s["leg"] - 0.62 * rng)
    return (s["leg"] + 0.62 * rng, s["leg"] + 0.79 * rng)


def calc_rr(is_long, price, stop, target):
    if target is None or stop is None:
        return None
    risk = (price - stop) if is_long else (stop - price)
    reward = (target - price) if is_long else (price - target)
    if risk <= 0 or reward <= 0:
        return None
    return reward / risk


def ltf_confirm(ltf, is_long, zones):
    if ltf is None or len(ltf) < 30:
        return False, "LTF data unavailable"
    if not zones:
        return False, "no entry zone yet"
    phc = dict((i + 2, p) for i, p in pivots(ltf.h, 2, 2, True))
    plc = dict((i + 2, p) for i, p in pivots(ltf.l, 2, 2, False))
    n = len(ltf)
    last_ph = last_pl = None
    first_touch = None
    choch = None
    for i in range(n):
        if i in phc:
            last_ph = phc[i]
        if i in plc:
            last_pl = plc[i]
        if i < n - 12:
            continue
        if first_touch is None and any(ltf.l[i] <= hi and ltf.h[i] >= lo for lo, hi in zones):
            first_touch = i
        ref = last_ph if is_long else last_pl
        if i >= 1 and ref is not None:
            if is_long and ltf.c[i] > ref and ltf.c[i - 1] <= ref:
                choch = i
            if (not is_long) and ltf.c[i] < ref and ltf.c[i - 1] >= ref:
                choch = i
    if first_touch is None:
        return False, "LTF has not tapped an entry zone in the last 12 bars"
    if choch is None or choch < first_touch:
        return False, "zone tapped, no LTF CHoCH after the tap yet"
    return True, "LTF %s CHoCH after zone tap" % ("bullish" if is_long else "bearish")


def funding_eval(is_long, f):
    if f is None:
        return False, "funding unavailable", False
    cur, hist = f
    pct = "%.4f%%" % (cur * 100.0)
    prev = hist[-4:-1] if len(hist) >= 4 else []
    avg = sum(prev) / len(prev) if prev else None
    if is_long:
        ok = cur <= FUND_FLAT or (avg is not None and cur < avg)
        crowded = cur >= FUND_ELEV
        why = "flat/negative" if cur <= FUND_FLAT else ("falling" if ok else "positive and rising")
    else:
        ok = cur >= FUND_ELEV
        crowded = cur <= -FUND_ELEV
        why = "positive and elevated" if ok else "not elevated"
    return ok, "funding %s (%s)" % (pct, why), crowded


def oi_eval(is_long, oi, price_chg8, fund_cur):
    if not oi or len(oi) < 12:
        return False, "open interest unavailable", False, None
    window = oi[-16:]
    peak = max(window)
    peak_i = window.index(peak)
    trough = min(window[peak_i:])
    flush = (peak - trough) / peak * 100.0 if peak > 0 else 0.0
    last3 = (oi[-1] - oi[-4]) / oi[-4] * 100.0 if oi[-4] > 0 else 0.0
    ch8 = (oi[-1] - oi[-9]) / oi[-9] * 100.0 if oi[-9] > 0 else 0.0
    flush_ok = flush >= OI_FLUSH_PCT and last3 >= -0.3
    f_ok_dir = (fund_cur is None) or (fund_cur < FUND_ELEV if is_long else fund_cur > -FUND_ELEV)
    price_ok = price_chg8 is not None and (price_chg8 > 0 if is_long else price_chg8 < 0)
    cont_ok = ch8 >= OI_RISE_PCT and price_ok and f_ok_dir
    crowded = ch8 >= OI_CROWD_PCT
    if flush_ok:
        why = "flush %.1f%% then stabilising (reversal read)" % flush
    elif cont_ok:
        why = "OI +%.1f%% with price, funding not extreme (continuation read)" % ch8
    else:
        why = "flush %.1f%%, 8-period change %+.1f%%" % (flush, ch8)
    return (flush_ok or cont_ok), why, crowded, ch8


# =============================================================================
#  SIGNAL GENERATION
# =============================================================================
def build_tp_ladder(is_long, entry, stop, tp1, draw, w_ext):
    risk = abs(entry - stop)
    if risk <= 0:
        return None
    one_r = risk

    if tp1 is None:
        tp1 = entry + MIN_RR * one_r if is_long else entry - MIN_RR * one_r
    elif is_long and tp1 < entry + MIN_RR * one_r:
        tp1 = entry + MIN_RR * one_r
    elif (not is_long) and tp1 > entry - MIN_RR * one_r:
        tp1 = entry - MIN_RR * one_r

    floor2 = tp1 + one_r if is_long else tp1 - one_r
    if draw is not None:
        t2 = max(draw, floor2) if is_long else min(draw, floor2)
    else:
        t2 = floor2

    floor3 = t2 + 1.5 * one_r if is_long else t2 - 1.5 * one_r
    t3 = floor3
    if w_ext is not None:
        if is_long and w_ext > t3:
            t3 = w_ext
        elif (not is_long) and w_ext < t3:
            t3 = w_ext

    rows = [
        {"name": "TP1", "price": tp1, "size_pct": 50, "basis": "nearest liquidity pool"},
        {"name": "TP2", "price": t2,  "size_pct": 30, "basis": "HTF draw on liquidity"},
        {"name": "TP3", "price": t3,  "size_pct": 20, "basis": "range extension"},
    ]
    out = []
    for r in rows:
        rr = abs(r["price"] - entry) / risk
        out.append({"name": r["name"], "price": rnd(r["price"]),
                    "rr": round(rr, 2), "size_pct": r["size_pct"], "basis": r["basis"]})
    return out


def build_signal(is_long, d_dir, s, ote, fvg, ob, price, atr,
                 tp1, draw, rh, rl, pwh, pwl, kz, ltf_ok, ltf_txt):
    side = "LONG" if is_long else "SHORT"
    base = {
        "side": side,
        "grade": d_dir["grade"],
        "confidence": int(d_dir["total"]),
        "vetoes": d_dir["vetoes"],
        "killzone": kz,
    }
    if not s or d_dir["grade"] == "VETO":
        base["status"] = "NO_SETUP"
        base["notes"] = ["no qualifying setup"] + d_dir["vetoes"]
        return base

    zcands = []
    if ote: zcands.append(("OTE", ote[0], ote[1], 3))
    if fvg: zcands.append(("FVG", fvg[0], fvg[1], 2))
    if ob:  zcands.append(("OB",  ob[0],  ob[1],  2))
    if zcands:
        def dist(z):
            _, lo, hi, _ = z
            return 0 if lo <= price <= hi else min(abs(price - lo), abs(price - hi))
        zcands.sort(key=lambda z: (dist(z), -z[3]))
        entry_type, entry_lo, entry_hi, _ = zcands[0]
        for nm, lo, hi, _w in zcands[1:]:
            if lo <= entry_hi + 0.15 * atr and hi >= entry_lo - 0.15 * atr:
                entry_lo = min(entry_lo, lo)
                entry_hi = max(entry_hi, hi)
                entry_type = entry_type + "+" + nm
    else:
        entry_lo = entry_hi = price
        entry_type = "market"

    entry_mid = (entry_lo + entry_hi) / 2.0
    stop = s["ext"] - 0.1 * atr if is_long else s["ext"] + 0.1 * atr
    w_ext = pwh if is_long else pwl
    ladder = build_tp_ladder(is_long, entry_mid, stop, tp1, draw, w_ext)
    if not ladder:
        base["status"] = "NO_SETUP"
        base["notes"] = ["could not build TP ladder"]
        return base

    in_zone = entry_lo <= price <= entry_hi
    rr1 = ladder[0]["rr"]

    conf = d_dir["total"]
    if rr1 >= 3.5:
        conf += 5
    elif rr1 >= MIN_RR:
        conf += 1
    else:
        conf -= 12
    if kz:
        conf += 4
    if in_zone:
        conf += 3
    if ltf_ok:
        conf += 2
    if s["disp"] and s["mss"]:
        conf += 3
    if s["vol"]:
        conf += 2
    conf = max(0, min(100, conf))

    if d_dir["grade"] == "A+" and conf >= 85 and in_zone and ltf_ok:
        status = "PREMIUM"
    elif d_dir["grade"] in ("A+", "B") and in_zone:
        status = "STANDARD"
    elif d_dir["grade"] in ("A+", "B"):
        status = "ARMED"
    else:
        status = "WATCHLIST"

    notes = []
    if not kz:
        notes.append("outside killzone - reduce size or wait")
    if not ltf_ok:
        notes.append("LTF not yet confirmed: " + ltf_txt)
    if not in_zone:
        notes.append("price approaching entry zone")
    if rr1 < MIN_RR:
        notes.append("TP1 R:R below %.0fR" % MIN_RR)

    return {
        "side": side, "status": status, "grade": d_dir["grade"],
        "confidence": int(conf),
        "entry_lo": rnd(entry_lo), "entry_hi": rnd(entry_hi), "entry_mid": rnd(entry_mid),
        "entry_type": entry_type, "in_zone": in_zone,
        "stop": rnd(stop),
        "stop_basis": "beyond sweep extreme %s" % fp(s["ext"]),
        "tps": ladder, "rr_tp1": rr1,
        "trigger": "enter on LTF CHoCH in zone" if not ltf_ok else "LTF confirmed - enter now",
        "expiry_bars": max(0, WIN - s.get("age", 0)),
        "killzone": kz, "notes": notes, "vetoes": d_dir["vetoes"],
    }


def _pick_best(long_sig, short_sig):
    order = {"PREMIUM": 4, "STANDARD": 3, "ARMED": 2, "WATCHLIST": 1, "NO_SETUP": 0}
    lo = order.get(long_sig.get("status"), 0)
    so = order.get(short_sig.get("status"), 0)
    if lo == 0 and so == 0:
        return None
    if lo > so:
        return "long"
    if so > lo:
        return "short"
    return "long" if long_sig["confidence"] >= short_sig["confidence"] else "short"


# =============================================================================
#  POSITION ANALYSER  (manual input)
# =============================================================================
def analyse_position(pos, ctx):
    """Evaluate a user-supplied limit/stop/conditional order against the confluence checks."""
    side = pos.get("side", "long")
    kind = pos.get("kind", "limit")
    is_long = side == "long"

    try:
        entry = float(pos.get("entry"))
        stop = float(pos.get("stop"))
        tp = float(pos.get("tp"))
    except (TypeError, ValueError):
        return {
            "side": side, "kind": kind, "valid": False, "verdict": "INVALID",
            "summary": "Entry, stop and TP must all be numbers.",
            "advice": "Fill in valid numbers and re-scan.",
            "checks": [], "warnings": [], "vetoes": ["non-numeric input"],
            "rr_tp": None,
        }

    price = ctx["price"]
    atr = ctx["atr_last"]
    if not atr or atr <= 0:
        atr = price * 0.01

    vetoes = []
    if is_long:
        if stop >= entry:
            vetoes.append("Stop must be BELOW entry for a LONG")
        if tp <= entry:
            vetoes.append("TP must be ABOVE entry for a LONG")
    else:
        if stop <= entry:
            vetoes.append("Stop must be ABOVE entry for a SHORT")
        if tp >= entry:
            vetoes.append("TP must be BELOW entry for a SHORT")

    if vetoes:
        return {
            "side": side, "kind": kind,
            "entry": rnd(entry), "stop": rnd(stop), "tp": rnd(tp),
            "valid": False, "verdict": "INVALID",
            "summary": " | ".join(vetoes),
            "advice": "Fix the inputs: stop must be on the other side of entry from your TP.",
            "checks": [], "warnings": [], "vetoes": vetoes,
            "rr_tp": None, "passes": 0, "total": 0, "pass_pct": 0.0,
        }

    risk = abs(entry - stop)
    reward = abs(tp - entry)
    rr = reward / risk if risk > 0 else 0.0
    risk_pct_price = (risk / entry * 100.0) if entry > 0 else 0.0
    atr_ratio = (risk / atr) if atr > 0 else None

    want = 1 if is_long else -1

    d_bias = ctx["d_bias"]
    h4_bias = ctx["h4_bias"]
    h1_bias = ctx["h1_bias"]
    rh, rl, eq = ctx["rh"], ctx["rl"], ctx["eq"]

    setup = ctx["long_setup"] if is_long else ctx["short_setup"]
    ote = setup.get("ote")
    fvg = setup.get("fvg")
    ob = setup.get("ob")

    rsi_now = _last(ctx["rsi"])
    hist_now = _last(ctx["macd_hist"])
    ema20_now = _last(ctx["ema20"])
    ema50_now = _last(ctx["ema50"])
    ema200_now = _last(ctx["ema200"])
    bb_up_now = _last(ctx["bb_up"])
    bb_lo_now = _last(ctx["bb_lo"])
    stoch_now = _last(ctx["stoch_k"])
    adx_now = _last(ctx["adx"])
    vwap_now = _last(ctx["vwap"])
    vavg_now = _last(ctx["vavg"])

    checks = []
    warnings = []

    def add(label, ok, detail):
        checks.append({"label": label, "ok": bool(ok), "detail": detail})

    add("Daily structure supports your direction", d_bias == want, "Daily: " + bias_txt(d_bias))
    add("4H structure supports your direction", h4_bias == want, "4H: " + bias_txt(h4_bias))
    add("1H structure not opposing", h1_bias == 0 or h1_bias == want, "1H: " + bias_txt(h1_bias))

    counter_trend = (d_bias == -want and h4_bias == -want)
    if counter_trend:
        warnings.append("Counter-trend: both Daily and 4H bias against your %s" % side.upper())

    pos_pct = ((entry - rl) / (rh - rl) * 100.0) if rh > rl else 50.0
    in_disc = entry < eq
    pd_ok = in_disc if is_long else (not in_disc)
    add("Entry in %s" % ("discount" if is_long else "premium"),
        pd_ok,
        "Entry at %.0f%% of range %s-%s (equilibrium %s)" % (pos_pct, fp(rl), fp(rh), fp(eq)))
    if not pd_ok:
        warnings.append("Entry is on the wrong side of equilibrium for a %s" % side)

    if ote:
        in_ote = ote[0] <= entry <= ote[1]
        add("Entry inside OTE", in_ote, "OTE zone %s – %s" % (fp(ote[0]), fp(ote[1])))
        if not in_ote:
            gap = min(abs(entry - ote[0]), abs(entry - ote[1]))
            warnings.append("Entry is %.2f%% (%.2f ATR) outside the OTE zone"
                            % (gap / entry * 100 if entry else 0, gap / atr if atr else 0))
    else:
        add("Entry inside OTE", False, "No active OTE zone (no valid sweep)")

    near_zone = None
    for nm, z in (("FVG", fvg), ("OB", ob)):
        if z:
            tol = 0.25 * atr
            if z[0] - tol <= entry <= z[1] + tol:
                near_zone = (nm, z)
                break
    if near_zone:
        add("Entry near FVG or order block", True,
            "%s at %s – %s" % (near_zone[0], fp(near_zone[1][0]), fp(near_zone[1][1])))
    else:
        add("Entry near FVG or order block", False, "No FVG / OB within 0.25 ATR of entry")

    if is_long:
        recent = ctx["pl_list"][-8:]
        swing_ref = min(recent) if recent else None
        if swing_ref is not None:
            stop_ok = stop < swing_ref
            add("Stop placed beyond structure", stop_ok,
                ("Stop below recent swing low %s" if stop_ok else
                 "Stop ABOVE recent swing low %s — likely to get swept") % fp(swing_ref))
        else:
            add("Stop placed beyond structure", True, "No recent swing low reference")
    else:
        recent = ctx["ph_list"][-8:]
        swing_ref = max(recent) if recent else None
        if swing_ref is not None:
            stop_ok = stop > swing_ref
            add("Stop placed beyond structure", stop_ok,
                ("Stop above recent swing high %s" if stop_ok else
                 "Stop BELOW recent swing high %s — likely to get swept") % fp(swing_ref))
        else:
            add("Stop placed beyond structure", True, "No recent swing high reference")

    if atr_ratio is not None:
        if atr_ratio < 0.3:
            warnings.append("Stop is only %.1f ATR from entry — extremely tight, likely to be noise-stopped" % atr_ratio)
        elif atr_ratio > 3.0:
            warnings.append("Stop is %.1f ATR from entry — wide, size accordingly" % atr_ratio)

    nearest_target = None
    if is_long:
        targets = [t for t in (ctx["pdh"], ctx["pwh"], rh) if t is not None and t > entry]
        if targets:
            nearest_target = min(targets)
            tp_ok = tp <= nearest_target + 0.5 * atr
            if tp_ok:
                add("TP aligned with liquidity", True, "Nearest liquidity above %s — TP is within reach" % fp(nearest_target))
            else:
                add("TP aligned with liquidity", False, "TP %s is beyond nearest liquidity %s" % (fp(tp), fp(nearest_target)))
                warnings.append("TP is beyond nearest liquidity %s — price may reverse first" % fp(nearest_target))
        else:
            add("TP aligned with liquidity", True, "No clear liquidity reference above — TP is speculative")
    else:
        targets = [t for t in (ctx["pdl"], ctx["pwl"], rl) if t is not None and t < entry]
        if targets:
            nearest_target = max(targets)
            tp_ok = tp >= nearest_target - 0.5 * atr
            if tp_ok:
                add("TP aligned with liquidity", True, "Nearest liquidity below %s — TP is within reach" % fp(nearest_target))
            else:
                add("TP aligned with liquidity", False, "TP %s is beyond nearest liquidity %s" % (fp(tp), fp(nearest_target)))
                warnings.append("TP is beyond nearest liquidity %s — price may reverse first" % fp(nearest_target))
        else:
            add("TP aligned with liquidity", True, "No clear liquidity reference below — TP is speculative")

    opp_kind = "bear" if is_long else "bull"
    for z in ctx["zones"]:
        if z["kind"] != opp_kind:
            continue
        if is_long and entry < z["lo"] < tp:
            warnings.append("TP passes through opposing %s FVG at %s-%s" % (z["tf"], fp(z["lo"]), fp(z["hi"])))
            break
        if (not is_long) and tp < z["hi"] < entry:
            warnings.append("TP passes through opposing %s FVG at %s-%s" % (z["tf"], fp(z["lo"]), fp(z["hi"])))
            break

    rr_ok = rr >= MIN_RR
    add("R:R to TP ≥ %.0fR" % MIN_RR, rr_ok,
        "R:R = %.2f (risk %s, reward %s)" % (rr, fp(risk), fp(reward)))
    if rr < 1.0:
        vetoes.append("R:R below 1.0 — risking more than the reward")
    elif rr < MIN_RR:
        warnings.append("R:R %.1f is below the %.0fR minimum" % (rr, MIN_RR))

    kz = ctx["kz"]
    add("Inside an ICT killzone", kz is not None, kz or "Outside killzone — lower timing quality")

    if rsi_now is not None:
        if is_long:
            ok = rsi_now < 70
            add("RSI-14 not overbought", ok, "RSI %.1f%s" % (rsi_now, "" if ok else " — OVERBOUGHT"))
        else:
            ok = rsi_now > 30
            add("RSI-14 not oversold", ok, "RSI %.1f%s" % (rsi_now, "" if ok else " — OVERSOLD"))
    else:
        add("RSI-14 not overbought/oversold", False, "RSI unavailable")

    if hist_now is not None:
        ok = hist_now > 0 if is_long else hist_now < 0
        add("MACD histogram agrees", ok,
            "MACD hist = %s (%s)" % (fp(hist_now), "bullish" if hist_now > 0 else "bearish"))
    else:
        add("MACD histogram agrees", False, "MACD unavailable")

    if ema20_now is not None and ema50_now is not None:
        ok = (ema20_now > ema50_now) if is_long else (ema20_now < ema50_now)
        add("EMA20 on correct side of EMA50", ok,
            "EMA20 %s vs EMA50 %s" % (fp(ema20_now), fp(ema50_now)))
    else:
        add("EMA20 on correct side of EMA50", False, "EMA unavailable")

    if ema200_now is not None:
        ok = (entry > ema200_now) if is_long else (entry < ema200_now)
        add("Entry on correct side of EMA200", ok,
            "EMA200 %s, entry %s" % (fp(ema200_now), fp(entry)))
    else:
        add("Entry on correct side of EMA200", False, "EMA200 unavailable")

    if bb_up_now is not None and bb_lo_now is not None:
        ok = (entry < bb_up_now) if is_long else (entry > bb_lo_now)
        add("Entry inside Bollinger Bands", ok,
            "BB upper %s / lower %s" % (fp(bb_up_now), fp(bb_lo_now)))
    else:
        add("Entry inside Bollinger Bands", False, "BB unavailable")

    if stoch_now is not None:
        ok = (stoch_now < 80) if is_long else (stoch_now > 20)
        add("Stochastic not at extreme", ok, "Stoch %K = %.1f" % stoch_now)
    else:
        add("Stochastic not at extreme", False, "Stochastic unavailable")

    if adx_now is not None:
        add("ADX trend strength ≥ 20", adx_now >= 20,
            "ADX %.1f (%s)" % (adx_now, "trending" if adx_now >= 20 else "ranging"))
    else:
        add("ADX trend strength ≥ 20", False, "ADX unavailable")

    if vwap_now is not None:
        ok = (entry > vwap_now) if is_long else (entry < vwap_now)
        add("Entry on institutional side of VWAP", ok,
            "Entry %s VWAP %s" % (("above" if entry > vwap_now else "below"), fp(vwap_now)))
    else:
        add("Entry on institutional side of VWAP", False, "VWAP unavailable")

    f = ctx["funding"]
    if f:
        f_ok, f_txt, _ = funding_eval(is_long, f)
        add("Funding not crowded your way", f_ok, f_txt)
        if not f_ok:
            warnings.append("Funding is crowded in your direction — squeeze risk")
    else:
        add("Funding not crowded your way", False, "Funding unavailable")

    oi = ctx["oi"]
    if oi:
        o_ok, o_txt, o_crowd, _ = oi_eval(is_long, oi, ctx["price_chg8"], f[0] if f else None)
        add("Open interest agrees", o_ok, o_txt)
        if o_crowd:
            warnings.append("OI crowded — potential for violent moves")
    else:
        add("Open interest agrees", False, "OI unavailable")

    if vavg_now:
        v_ratio = ctx["cb"].v[-1] / vavg_now if vavg_now > 0 else 0
        add("Volume expansion", v_ratio >= VOL_MULT,
            "Volume %.2fx 20-bar average" % v_ratio)
    else:
        add("Volume expansion", False, "Volume average unavailable")

    if kind == "limit":
        if is_long:
            ok = entry < price
            add("Limit price on correct side of market", ok,
                "Limit long %s vs price %s (%s)" % (fp(entry), fp(price), "pullback" if ok else "limit ABOVE market"))
        else:
            ok = entry > price
            add("Limit price on correct side of market", ok,
                "Limit short %s vs price %s (%s)" % (fp(entry), fp(price), "pullback" if ok else "limit BELOW market"))
    elif kind == "stop":
        if is_long:
            ok = entry > price
            add("Stop-entry on correct side of market", ok,
                "Stop long %s vs price %s (%s)" % (fp(entry), fp(price), "breakout" if ok else "stop BELOW market"))
        else:
            ok = entry < price
            add("Stop-entry on correct side of market", ok,
                "Stop short %s vs price %s (%s)" % (fp(entry), fp(price), "breakdown" if ok else "stop ABOVE market"))

    passes = sum(1 for c in checks if c["ok"])
    total_checks = len(checks)
    pct = (passes / total_checks * 100.0) if total_checks else 0.0

    if vetoes:
        verdict = "AVOID"
    elif rr < 1.0:
        verdict = "AVOID"
    elif pct >= 75 and rr >= MIN_RR and not counter_trend:
        verdict = "PASS"
    elif pct >= 50 and rr >= 1.0:
        verdict = "CAUTION"
    else:
        verdict = "AVOID"

    parts = []
    parts.append("Your %s %s at %s, stop %s, TP %s → %.2fR (%.2f%% price risk, %.1f× ATR)."
                 % (kind, side.upper(), fp(entry), fp(stop), fp(tp), rr,
                    risk_pct_price, atr_ratio if atr_ratio is not None else 0))

    if d_bias == want and h4_bias == want:
        parts.append("Daily and 4H bias both align with your direction.")
    elif counter_trend:
        parts.append("Both Daily and 4H bias are AGAINST you — this is a counter-trend position.")
    else:
        parts.append("HTF bias is mixed: Daily %s, 4H %s." % (bias_txt(d_bias), bias_txt(h4_bias)))

    if ote:
        if ote[0] <= entry <= ote[1]:
            parts.append("Entry sits inside the OTE zone — textbook.")
        elif is_long and entry < ote[0]:
            parts.append("Entry is deeper than OTE (deeper discount). Good for a limit, but price may not reach it.")
        elif is_long and entry > ote[1]:
            parts.append("Entry is above OTE (shallower pullback). Fill is likely, but price is less optimal.")
        elif (not is_long) and entry > ote[1]:
            parts.append("Entry is deeper than OTE (deeper premium). Good for a limit, but price may not reach it.")
        elif (not is_long) and entry < ote[0]:
            parts.append("Entry is below OTE (shallower pullback). Fill is likely, but price is less optimal.")

    if "Stop placed beyond structure" in " ".join(c["label"] for c in checks):
        stop_chk = next((c for c in checks if c["label"] == "Stop placed beyond structure"), None)
        if stop_chk:
            parts.append(("Stop is safely beyond recent structure." if stop_chk["ok"]
                          else "Stop is NOT beyond recent structure — high risk of being swept."))

    if kz:
        parts.append("Killzone: %s — timing is favourable." % kz)
    else:
        parts.append("Outside ICT killzone — lower timing quality.")

    if warnings:
        parts.append("%d warning(s): see list below." % len(warnings))

    parts.append("Verdict: %s (%d/%d checks passed)." % (verdict, passes, total_checks))

    advice = {
        "PASS":    "Setup aligned — consider taking the trade at planned size.",
        "CAUTION": "Some checks disagree — reduce size or wait for more confirmation.",
        "AVOID":   "Multiple issues — skip this trade.",
        "INVALID": "Fix the inputs (stop/TP on the wrong side, etc.).",
    }.get(verdict, "")

    out = {
        "side": side, "kind": kind,
        "entry": rnd(entry), "stop": rnd(stop), "tp": rnd(tp),
        "risk": rnd(risk), "reward": rnd(reward),
        "risk_pct_price": round(risk_pct_price, 3),
        "atr_ratio": round(atr_ratio, 2) if atr_ratio is not None else None,
        "rr_tp": round(rr, 2),
        "valid": True,
        "verdict": verdict,
        "pass_pct": round(pct, 1),
        "passes": passes, "total": total_checks,
        "summary": " ".join(parts),
        "advice": advice,
        "checks": checks,
        "warnings": warnings,
        "vetoes": vetoes,
        "price_now": rnd(price),
        "kz": kz,
        "nearest_target": rnd(nearest_target) if nearest_target is not None else None,
    }

    acct = pos.get("acct")
    risk_pct_acct = pos.get("risk_pct")
    if acct and risk_pct_acct and acct > 0 and risk_pct_acct > 0:
        risk_dollar = acct * risk_pct_acct / 100.0
        qty = risk_dollar / risk if risk > 0 else 0.0
        out["size"] = {
            "risk_dollar": round(risk_dollar, 2),
            "qty": round(qty, 8),
            "notional": round(qty * entry, 2),
        }
    return out


# =============================================================================
#  ANALYSIS
# =============================================================================
def analyse(feed, symbol, tf, D, opts):
    warnings = []
    chart = D["chart"]
    price = chart.c[-1]
    live_h, live_l = chart.h[-1], chart.l[-1]
    now_ms = int(time.time() * 1000) if not DEMO_MODE else chart.t[-1]
    cb = chart.closed()
    n = len(cb)
    d1c, h4c, h1c, w1c = D["d1"].closed(), D["h4"].closed(), D["h1"].closed(), D["w1"].closed()

    d_bias = structure_bias(d1c, D_LEN)
    h4_bias = structure_bias(h4c, D_LEN)
    h1_bias = structure_bias(h1c, D_LEN)

    zones = fvg_zones(h4c, "4H") + fvg_zones(d1c, "1D")

    pdh, pdl = (d1c.h[-1], d1c.l[-1]) if len(d1c) else (None, None)
    pwh, pwl = (w1c.h[-1], w1c.l[-1]) if len(w1c) else (None, None)
    pdmap = dict((d1c.t[i], (d1c.h[i], d1c.l[i])) for i in range(len(d1c)))

    rh = max(d1c.h[-RANGE_LEN:]) if len(d1c) else price
    rl = min(d1c.l[-RANGE_LEN:]) if len(d1c) else price
    if opts.get("hi"):
        rh = opts["hi"]
    if opts.get("lo"):
        rl = opts["lo"]
    if rh < rl:
        rh, rl = rl, rh
    eq = (rh + rl) / 2.0

    atr = atr_series(cb)
    atr_last = atr[-1] if n and atr[-1] is not None else (rh - rl) * 0.02
    if atr_last is None or atr_last <= 0:
        atr_last = price * 0.01
    vavg = sma_series(cb.v, 20)

    ph_list = [p for _, p in pivots(cb.h, SW_LEN, SW_LEN, True)][-60:]
    pl_list = [p for _, p in pivots(cb.l, SW_LEN, SW_LEN, False)][-60:]

    f = D.get("funding")
    oi = D.get("oi")
    price_chg8 = ((cb.c[-1] - cb.c[-9]) / cb.c[-9]) if n >= 10 and cb.c[-9] > 0 else None

    kz = killzone(now_ms)
    ltf = D.get("ltf")
    ltf_closed = ltf.closed() if ltf is not None else None

    rsi = rsi_series(cb.c, 14)
    macd_line, macd_sig, macd_hist = macd_series(cb.c)
    ema20 = ema_series(cb.c, 20)
    ema50 = ema_series(cb.c, 50)
    ema200 = ema_series(cb.c, 200)
    bb_up, bb_mid, bb_lo = bollinger_series(cb.c, 20, 2.0)
    stoch_k, stoch_d = stoch_series(cb, 14, 3, 3)
    adx_v, _pdi, _ndi = adx_series(cb, 14)
    vwap_v = vwap_series(cb)

    rsi_now = _last(rsi)
    hist_now = _last(macd_hist)
    ema20_now = _last(ema20)
    ema50_now = _last(ema50)
    ema200_now = _last(ema200)
    bb_up_now = _last(bb_up)
    bb_lo_now = _last(bb_lo)
    stoch_now = _last(stoch_k)
    adx_now = _last(adx_v)
    vwap_now = _last(vwap_v)

    out = {}
    for is_long in (True, False):
        key = "long" if is_long else "short"
        st_raw, _, _ = run_setup(cb, is_long, atr, vavg, pdmap)
        s = live_setup(st_raw, is_long, n, live_h, live_l, price)
        valid = s is not None

        ote = ote_zone(s, is_long) if valid else None
        fvg = s["fvg"] if valid else None
        ob = s["ob"] if valid else None
        zl = [z for z in (ote, fvg, ob) if z]
        in_zone = [nm for nm, z in (("OTE", ote), ("FVG", fvg), ("OB", ob))
                   if z and z[0] <= price <= z[1]]

        stop = None
        if valid:
            stop = (s["ext"] - 0.1 * atr_last) if is_long else (s["ext"] + 0.1 * atr_last)
        if is_long:
            cands = [p for p in ph_list + [pdh, pwh]
                     if p is not None and p > price + MIN_TP_ATR * atr_last]
            tp1 = min(cands) if cands else (rh if rh > price else None)
            draw = rh if rh > price else None
        else:
            cands = [p for p in pl_list + [pdl, pwl]
                     if p is not None and p < price - MIN_TP_ATR * atr_last]
            tp1 = max(cands) if cands else (rl if rl < price else None)
            draw = rl if rl < price else None
        rr1 = calc_rr(is_long, price, stop, tp1) if valid else None
        rrd = calc_rr(is_long, price, stop, draw) if valid else None

        lo3 = min([live_l] + cb.l[-2:])
        hi3 = max([live_h] + cb.h[-2:])
        arr = None
        want_kind = "bull" if is_long else "bear"
        for z in sorted(zones, key=lambda z: abs((z["lo"] + z["hi"]) / 2 - price)):
            if z["kind"] == want_kind and lo3 <= z["hi"] and hi3 >= z["lo"]:
                arr = "%s %s FVG %s-%s" % (z["tf"], want_kind, fp(z["lo"]), fp(z["hi"]))
                break
        if arr is None:
            for nm, lvl in (("PDL", pdl), ("PWL", pwl)) if is_long else (("PDH", pdh), ("PWH", pwh)):
                if lvl is None:
                    continue
                if is_long and lo3 <= lvl + 0.25 * atr_last and price >= lvl - 2 * atr_last:
                    arr = "tapped %s %s" % (nm, fp(lvl))
                    break
                if (not is_long) and hi3 >= lvl - 0.25 * atr_last and price <= lvl + 2 * atr_last:
                    arr = "tapped %s %s" % (nm, fp(lvl))
                    break

        block = None
        if valid and tp1 is not None:
            opp = "bear" if is_long else "bull"
            for z in zones:
                if z["kind"] != opp:
                    continue
                if is_long and price < z["lo"] < tp1:
                    block = z
                    break
                if (not is_long) and tp1 < z["hi"] < price:
                    block = z
                    break

        ltf_ok, ltf_txt = ltf_confirm(ltf_closed, is_long, zl) if valid else (False, "no active setup")
        f_ok, f_txt, f_crowd = funding_eval(is_long, f)
        o_ok, o_txt, o_crowd, _ = oi_eval(is_long, oi, price_chg8, f[0] if f else None)
        crowded = f_crowd and o_crowd

        want_b = 1 if is_long else -1
        pos_pct = (price - rl) / (rh - rl) * 100.0 if rh > rl else 50.0
        disc = price < eq if is_long else price > eq

        def it(i, sec, label, pts, ok, detail):
            return {"id": i, "sec": sec, "label": label, "pts": pts, "ok": bool(ok), "detail": detail}

        items = [
            it("A1", "A", "Daily structure supports direction", 5, d_bias == want_b, "Daily: " + bias_txt(d_bias)),
            it("A2", "A", "4H structure supports direction", 5, h4_bias == want_b, "4H: " + bias_txt(h4_bias)),
            it("A3", "A", "Discount (long) / premium (short)", 5, disc,
               "price at %.0f%% of range %s-%s (eq %s)" % (pos_pct, fp(rl), fp(rh), fp(eq))),
            it("A4", "A", "Reacting at Daily/4H PD array", 5, arr is not None,
               arr or "no 4H/1D FVG or PDH/PDL/PWH/PWL tap"),
            it("A5", "A", "HTF draw on liquidity >= %.0fR" % DRAW_RR, 5,
               rrd is not None and rrd >= DRAW_RR,
               ("RR to range %s = %.1f" % (fp(draw), rrd)) if rrd is not None else "needs an active setup"),
            it("A6", "A", "Path to TP1 clear of opposing 4H/1D FVG", 5, valid and block is None,
               ("blocked by %s %s-%s" % (block["tf"], fp(block["lo"]), fp(block["hi"]))) if block
               else ("clear" if valid else "needs an active setup")),
        ]
        sweep_txt = "no sweep in the last %d bars" % WIN
        if valid:
            sweep_txt = "%s %s swept %d bars ago (%s)" % (s["kind"], fp(s["level"]), s["age"], fmt_time(cb.t[s["bar"]]))
        items += [
            it("B1", "B", "Liquidity swept", 6, valid, sweep_txt),
            it("B2", "B", "Displacement after sweep", 6, valid and s["disp"],
               "body >= %.1fx ATR candle present" % DISP_MULT if valid and s["disp"] else "no displacement candle"),
            it("B3", "B", "MSS / CHoCH closed", 6, valid and s["mss"],
               ("close beyond %s" % fp(s["ref"])) if valid and s["mss"] else
               ("waiting for close beyond %s" % fp(s["ref"]) if valid and s["ref"] else "no MSS")),
            it("B4", "B", "Fresh FVG or order block", 6, valid and (fvg is not None or ob is not None),
               "FVG %s" % ("%s-%s" % (fp(fvg[0]), fp(fvg[1])) if fvg else "none")
               + " | OB %s" % ("%s-%s" % (fp(ob[0]), fp(ob[1])) if ob else "none")),
            it("B5", "B", "1H structure not contradicting", 6,
               valid and (h1_bias >= 0 if is_long else h1_bias <= 0),
               "1H: " + bias_txt(h1_bias)),
        ]
        ote_txt = ("OTE %s-%s" % (fp(ote[0]), fp(ote[1]))) if ote else "no OTE yet"
        items += [
            it("C1", "C", "Entry at OTE / FVG / OB", 5, valid and bool(in_zone),
               ("price inside " + "+".join(in_zone)) if in_zone else ote_txt),
            it("C2", "C", "LTF (%s) confirmation in zone" % D["ltf_name"], 5, ltf_ok, ltf_txt),
            it("C3", "C", "Inside a killzone", 5, kz is not None, kz or "outside killzones"),
            it("C4", "C", "RR to TP1 >= %.0fR (stop beyond sweep)" % MIN_RR, 5,
               rr1 is not None and rr1 >= MIN_RR,
               ("RR %.1f to %s, stop %s" % (rr1, fp(tp1), fp(stop))) if rr1 is not None else "needs an active setup"),
            it("D1", "D", "Funding not crowded your way", 5, f_ok, f_txt),
            it("D2", "D", "Open interest agrees", 5, o_ok, o_txt),
            it("D3", "D", "Volume spike on displacement", 5, valid and s["vol"],
               ("volume >= %.1fx 20-bar average" % VOL_MULT) if valid and s["vol"] else "no volume spike since sweep"),
            it("D4", "D", "No catalyst in planned hold (manual)", 5, opts.get("event_clear", False),
               "ticked" if opts.get("event_clear") else "tick in Options when true"),
        ]

        rsi_ok = (rsi_now is not None and rsi_now < 70) if is_long else (rsi_now is not None and rsi_now > 30)
        rsi_txt = ("RSI %.1f" % rsi_now) if rsi_now is not None else "RSI unavailable"
        macd_ok = (hist_now is not None and hist_now > 0) if is_long else (hist_now is not None and hist_now < 0)
        macd_txt = ("MACD hist = %s" % fp(hist_now)) if hist_now is not None else "MACD unavailable"
        stoch_ok = (stoch_now is not None and stoch_now < 80) if is_long else (stoch_now is not None and stoch_now > 20)
        stoch_txt = ("Stoch %%K = %.1f" % stoch_now) if stoch_now is not None else "Stoch unavailable"
        bb_ok = ((bb_up_now is not None and price < bb_up_now) if is_long
                 else (bb_lo_now is not None and price > bb_lo_now))
        bb_txt = ("BB upper %s / lower %s" % (fp(bb_up_now), fp(bb_lo_now))) if bb_up_now else "BB unavailable"
        adx_ok = adx_now is not None and adx_now >= 20
        adx_txt = ("ADX %.1f" % adx_now) if adx_now is not None else "ADX unavailable"

        items += [
            it("E1", "E", "RSI-14 not overbought/oversold", 3, rsi_ok, rsi_txt),
            it("E2", "E", "MACD histogram aligned with direction", 3, macd_ok, macd_txt),
            it("E3", "E", "Stochastic not at extreme", 3, stoch_ok, stoch_txt),
            it("E4", "E", "Price inside Bollinger Bands", 3, bb_ok, bb_txt),
            it("E5", "E", "ADX trend strength >= 20", 3, adx_ok, adx_txt),
        ]

        ema_ok = (ema20_now is not None and ema50_now is not None and
                  ((ema20_now > ema50_now) if is_long else (ema20_now < ema50_now)))
        ema_txt = ("EMA20 %s vs EMA50 %s" % (fp(ema20_now), fp(ema50_now))) if (ema20_now and ema50_now) else "EMA unavailable"
        ema200_ok = (ema200_now is not None and
                     ((price > ema200_now) if is_long else (price < ema200_now)))
        ema200_txt = ("EMA200 %s, price %s" % (fp(ema200_now), fp(price))) if ema200_now else "EMA200 unavailable"
        vwap_ok = (vwap_now is not None and
                   ((price > vwap_now) if is_long else (price < vwap_now)))
        vwap_txt = ("VWAP %s" % fp(vwap_now)) if vwap_now else "VWAP unavailable"

        items += [
            it("F1", "F", "EMA20 on correct side of EMA50", 4, ema_ok, ema_txt),
            it("F2", "F", "Price on correct side of EMA200", 4, ema200_ok, ema200_txt),
            it("F3", "F", "Price on institutional side of VWAP", 4, vwap_ok, vwap_txt),
        ]

        secs = {}
        for sec in ("A", "B", "C", "D", "E", "F"):
            sec_max = sum(i["pts"] for i in items if i["sec"] == sec)
            secs[sec] = {
                "score": sum(i["pts"] for i in items if i["sec"] == sec and i["ok"]),
                "max": sec_max,
            }
        raw_total = sum(v["score"] for v in secs.values())
        max_possible = sum(v["max"] for v in secs.values())
        total = int(round(raw_total * 100.0 / max_possible)) if max_possible > 0 else 0

        vetoes = []
        if not valid:
            vetoes.append("no liquidity sweep")
        if not (valid and s["disp"] and s["mss"]):
            vetoes.append("no displacement + MSS close")
        if (d_bias == -want_b) and (h4_bias == -want_b):
            vetoes.append("against both Daily and 4H")
        if not (rr1 is not None and rr1 >= MIN_RR):
            vetoes.append("RR to TP1 below %.0fR" % MIN_RR)
        if crowded and not valid:
            vetoes.append("funding + OI crowded, no sweep")
        if opts.get("loss_veto"):
            vetoes.append("daily loss limit / risk not defined")
        grade = "VETO" if vetoes else ("A+" if total >= A_PLUS else ("B" if total >= B_GRADE else "NO TRADE"))

        signal = build_signal(
            is_long, {"total": total, "grade": grade, "vetoes": vetoes},
            s, ote, fvg, ob, price, atr_last,
            tp1, draw, rh, rl, pwh, pwl, kz, ltf_ok, ltf_txt,
        )

        out[key] = {
            "total": total, "grade": grade, "vetoes": vetoes,
            "sections": secs, "items": items, "signal": signal,
            "setup": {
                "active": valid, "sweep": sweep_txt if valid else None,
                "ote": [rnd(ote[0]), rnd(ote[1])] if ote else None,
                "fvg": [rnd(fvg[0]), rnd(fvg[1])] if fvg else None,
                "ob": [rnd(ob[0]), rnd(ob[1])] if ob else None,
                "stop": rnd(stop), "tp1": rnd(tp1), "draw": rnd(draw),
                "rr_tp1": rnd(rr1), "rr_draw": rnd(rrd),
            },
        }

    levels = [
        {"name": "Range high (%dd)" % RANGE_LEN, "lo": rnd(rh), "hi": rnd(rh)},
        {"name": "Equilibrium", "lo": rnd(eq), "hi": rnd(eq)},
        {"name": "Range low (%dd)" % RANGE_LEN, "lo": rnd(rl), "hi": rnd(rl)},
    ]
    for nm, v in (("Prev-day high", pdh), ("Prev-day low", pdl),
                  ("Prev-week high", pwh), ("Prev-week low", pwl)):
        if v is not None:
            levels.append({"name": nm, "lo": rnd(v), "hi": rnd(v)})
    near = sorted(zones, key=lambda z: abs((z["lo"] + z["hi"]) / 2 - price))[:6]
    for z in near:
        levels.append({"name": "%s %s FVG" % (z["tf"], z["kind"]),
                       "lo": rnd(z["lo"]), "hi": rnd(z["hi"])})

    env = {
        "funding": rnd(f[0] * 100.0) if f else None,
        "oi_note": None,
        "atr": rnd(atr_last),
        "d_bias": d_bias, "h4_bias": h4_bias, "h1_bias": h1_bias,
        "rsi": rnd(rsi_now), "macd_hist": rnd(hist_now),
        "ema20": rnd(ema20_now), "ema50": rnd(ema50_now), "ema200": rnd(ema200_now),
        "adx": rnd(adx_now), "vwap": rnd(vwap_now),
    }
    if D.get("funding_err"):
        warnings.append("Funding: " + D["funding_err"])
    if D.get("oi_err"):
        warnings.append("Open interest: " + D["oi_err"])
    if D.get("ltf_err"):
        warnings.append("LTF data: " + D["ltf_err"])
    if len(d1c) < RANGE_LEN:
        warnings.append("Only %d daily bars of history: range and bias are less reliable" % len(d1c))

    best = _pick_best(out["long"]["signal"], out["short"]["signal"])

    result = {
        "symbol": symbol, "tf": tf, "ltf": D["ltf_name"], "exchange": feed.name,
        "price": rnd(price), "time": fmt_time(chart.t[-1]), "killzone": kz,
        "levels": levels, "env": env, "long": out["long"], "short": out["short"],
        "best": best, "warnings": warnings,
        "params": {"a_plus": A_PLUS, "b_grade": B_GRADE},
    }

    if opts.get("position"):
        try:
            result["position"] = analyse_position(opts["position"], {
                "price": price,
                "atr_last": atr_last,
                "cb": cb,
                "ph_list": ph_list,
                "pl_list": pl_list,
                "zones": zones,
                "pdh": pdh, "pdl": pdl, "pwh": pwh, "pwl": pwl,
                "rh": rh, "rl": rl, "eq": eq,
                "d_bias": d_bias, "h4_bias": h4_bias, "h1_bias": h1_bias,
                "long_setup": out["long"]["setup"],
                "short_setup": out["short"]["setup"],
                "funding": f, "oi": oi, "price_chg8": price_chg8,
                "kz": kz,
                "rsi": rsi, "macd_hist": macd_hist,
                "ema20": ema20, "ema50": ema50, "ema200": ema200,
                "bb_up": bb_up, "bb_lo": bb_lo,
                "stoch_k": stoch_k, "stoch_d": stoch_d,
                "adx": adx_v, "vwap": vwap_v,
                "vavg": vavg,
            })
        except Exception as e:
            result["position"] = {
                "valid": False, "verdict": "INVALID",
                "summary": "Position analysis failed: %s" % e,
                "advice": "Check the numbers and try again.",
                "checks": [], "warnings": [], "vetoes": [str(e)],
                "rr_tp": None, "passes": 0, "total": 0, "pass_pct": 0.0,
            }

    return result


def normalise_symbol(raw):
    s = re.sub(r"[^A-Za-z0-9]", "", raw or "").upper()
    if not s:
        raise FeedError("enter a pair, e.g. HYPEUSDT")
    if not s.endswith(("USDT", "USDC", "BUSD", "USD")):
        s += "USDT"
    if not re.match(r"^[A-Z0-9]{4,24}$", s):
        raise FeedError("invalid pair")
    return s


def fetch_all(feed, symbol, tf):
    ltf_name = LTF_MAP[tf]
    req = {
        "chart": lambda: feed.klines(symbol, tf, 500),
        "d1": lambda: feed.klines(symbol, "1d", 200),
        "h4": lambda: feed.klines(symbol, "4h", 300),
        "h1": lambda: feed.klines(symbol, "1h", 300),
        "w1": lambda: feed.klines(symbol, "1w", 8),
    }
    opt = {
        "ltf": lambda: feed.klines(symbol, ltf_name, 300),
        "funding": lambda: feed.funding(symbol),
        "oi": lambda: feed.oi_hist(symbol, tf, 60),
    }
    res = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = dict((k, ex.submit(fn)) for k, fn in list(req.items()) + list(opt.items()))
        for k, fu in futs.items():
            try:
                res[k] = (True, fu.result())
            except Exception as e:
                res[k] = (False, str(e))
    for k in req:
        if not res[k][0]:
            raise FeedError("%s: %s" % (k, res[k][1]))
    D = {"ltf_name": ltf_name}
    for k in ("chart", "d1", "h4", "h1", "w1"):
        D[k] = Bars(res[k][1])
    if len(D["chart"]) < 60:
        raise FeedError("not enough %s history for %s (%d bars)" % (tf, symbol, len(D["chart"])))
    if len(D["d1"]) < 8:
        raise FeedError("not enough daily history for %s" % symbol)
    D["ltf"] = Bars(res["ltf"][1]) if res["ltf"][0] else None
    D["ltf_err"] = None if res["ltf"][0] else res["ltf"][1]
    D["funding"] = res["funding"][1] if res["funding"][0] else None
    D["funding_err"] = None if res["funding"][0] else res["funding"][1]
    D["oi"] = res["oi"][1] if res["oi"][0] else None
    D["oi_err"] = None if res["oi"][0] else res["oi"][1]
    return D


def scan(raw_symbol, tf, opts):
    symbol = normalise_symbol(raw_symbol)
    if tf not in CHART_TFS:
        raise FeedError("timeframe must be one of %s" % ", ".join(CHART_TFS))
    feeds = [DemoFeed()] if DEMO_MODE else [Binance(), Bybit()]
    errors = []
    for feed in feeds:
        try:
            D = fetch_all(feed, symbol, tf)
            return analyse(feed, symbol, tf, D, opts)
        except FeedError as e:
            errors.append("%s: %s" % (feed.name, e))
    raise FeedError(" | ".join(errors))


# =============================================================================
#  RALLY SCREENER  (scans ALL available perpetual contracts)
# =============================================================================
def _score_rally(result):
    """Return (score 0-100, reasons list, warnings list) for a likely rally."""
    env = result["env"]
    long_side = result["long"]
    short_side = result["short"]
    sig = long_side["signal"]

    score = 0.0
    reasons = []
    warnings = []

    # 1. HTF bias (max 30)
    if env["d_bias"] == 1:
        score += 12
        reasons.append("Daily HH/HL")
    if env["h4_bias"] == 1:
        score += 10
        reasons.append("4H HH/HL")
    if env["h1_bias"] == 1:
        score += 8
        reasons.append("1H bullish")
    elif env["h1_bias"] == -1:
        warnings.append("1H bearish")

    # 2. Active long setup (max 30)
    s = long_side["setup"]
    if s.get("active"):
        score += 8
        reasons.append("Active bull sweep")
        rr1 = s.get("rr_tp1")
        rrd = s.get("rr_draw")
        if rr1 is not None and rr1 >= MIN_RR:
            score += 8
            reasons.append("TP1 ≥ %.1fR" % MIN_RR)
        if rrd is not None and rrd >= DRAW_RR:
            score += 6
            reasons.append("Draw ≥ %.1fR" % DRAW_RR)
        if s.get("ote"):
            score += 4
            reasons.append("OTE zone")
        if s.get("fvg") or s.get("ob"):
            score += 4
            reasons.append("FVG/OB zone")

    # 3. Signal status (max 20)
    status = sig.get("status", "NO_SETUP")
    if status == "PREMIUM":
        score += 20
        reasons.append("PREMIUM long")
    elif status == "STANDARD":
        score += 15
        reasons.append("STANDARD long")
    elif status == "ARMED":
        score += 10
        reasons.append("ARMED long")
    elif status == "WATCHLIST":
        score += 4
        reasons.append("watchlist")

    if sig.get("in_zone"):
        score += 5
        reasons.append("price in entry zone")

    # 4. Momentum (max 10)
    rsi = env.get("rsi")
    if rsi is not None:
        if 40.0 <= rsi <= 65.0:
            score += 4
            reasons.append("RSI %.1f healthy" % rsi)
        elif rsi > 75.0:
            score -= 5
            warnings.append("RSI overbought %.1f" % rsi)
    mh = env.get("macd_hist")
    if mh is not None and mh > 0:
        score += 3
        reasons.append("MACD bullish")
    adx = env.get("adx")
    if adx is not None and adx >= 20:
        score += 3
        reasons.append("ADX %.1f trending" % adx)

    # 5. Killzone (max 5)
    if result.get("killzone"):
        score += 5
        reasons.append(result["killzone"])

    # Deductions
    short_status = short_side["signal"].get("status", "NO_SETUP")
    if short_side["grade"] == "A+" and short_status in ("PREMIUM", "STANDARD"):
        score -= 15
        warnings.append("strong opposing short signal")
    elif short_status in ("PREMIUM", "STANDARD"):
        score -= 8
        warnings.append("short setup also valid")

    fund = env.get("funding")
    if fund is not None:
        if fund > 0.05:
            score -= 8
            warnings.append("funding crowded long")
        elif fund < 0.0:
            score += 3
            reasons.append("negative funding")

    score = max(0.0, min(100.0, score))
    return score, reasons, warnings


def screen_one(symbol, tf, opts):
    """Run a single scan and extract rally-candidate info. Returns dict with error on failure."""
    try:
        result = scan(symbol, tf, opts)
    except FeedError as e:
        return {"symbol": symbol, "error": str(e)}
    except Exception as e:
        return {"symbol": symbol, "error": "error: %s" % e}

    score, reasons, warnings = _score_rally(result)
    long_side = result["long"]
    sig = long_side["signal"]
    env = result["env"]

    out = {
        "symbol": symbol,
        "price": result["price"],
        "rally_score": int(round(score)),
        "grade": long_side["grade"],
        "status": sig.get("status", "NO_SETUP"),
        "bias": {"d": env["d_bias"], "h4": env["h4_bias"], "h1": env["h1_bias"]},
        "entry": None,
        "stop": None,
        "stop_basis": None,
        "tps": [],
        "rr_tp1": None,
        "in_zone": False,
        "trigger": None,
        "killzone": result.get("killzone"),
        "confidence": sig.get("confidence"),
        "reasons": reasons[:6],
        "warnings": warnings[:4],
        "error": None,
    }

    if sig.get("status") not in (None, "NO_SETUP"):
        out["entry"] = {
            "lo": sig["entry_lo"],
            "hi": sig["entry_hi"],
            "mid": sig["entry_mid"],
            "type": sig["entry_type"],
        }
        out["stop"] = sig["stop"]
        out["stop_basis"] = sig["stop_basis"]
        out["tps"] = sig["tps"]
        out["rr_tp1"] = sig["rr_tp1"]
        out["in_zone"] = sig.get("in_zone", False)
        out["trigger"] = sig["trigger"]

    return out


def _get_all_symbols(feed):
    """Return every available perpetual contract symbol from the feed."""
    try:
        syms = feed.all_perpetual_symbols()
    except Exception as e:
        raise FeedError("could not list perpetual contracts: %s" % e)
    if not syms:
        raise FeedError("exchange returned an empty perpetual list")
    # Hard cap to keep a single screener run bounded
    return syms[:SCREENER_MAX_SYMBOLS]


def run_screener(tf, opts, account=None, risk_pct=None):
    """Screen EVERY available perpetual contract for rally candidates."""
    if tf not in CHART_TFS:
        tf = SCREENER_DEFAULT_TF

    feeds = [DemoFeed()] if DEMO_MODE else [Binance(), Bybit()]
    symbols = None
    feed = None
    list_errors = []
    for f in feeds:
        try:
            symbols = _get_all_symbols(f)
            feed = f
            break
        except FeedError as e:
            list_errors.append("%s: %s" % (f.name, e))
    if symbols is None:
        return {
            "error": "could not fetch perpetual list: " + " | ".join(list_errors),
            "tf": tf, "scanned": 0, "succeeded": 0, "failed": 0,
            "errors": list_errors, "results": [], "min_score": SCREENER_MIN_SCORE,
            "time": fmt_time(int(time.time() * 1000)),
        }

    results = []
    errors = []
    lock = threading.Lock()

    def worker(sym):
        try:
            r = screen_one(sym, tf, opts)
        except Exception as e:
            with lock:
                errors.append("%s: %s" % (sym, e))
            return
        with lock:
            if r and r.get("error"):
                errors.append("%s: %s" % (sym, r["error"]))
            elif r:
                results.append(r)

    with ThreadPoolExecutor(max_workers=SCREENER_WORKERS) as ex:
        futs = [ex.submit(worker, sym) for sym in symbols]
        for f in futs:
            try:
                f.result()
            except Exception as e:
                with lock:
                    errors.append("worker: %s" % e)

    results.sort(key=lambda r: r["rally_score"], reverse=True)
    filtered = [r for r in results if r["rally_score"] >= SCREENER_MIN_SCORE]

    if account and risk_pct and account > 0 and risk_pct > 0:
        risk_dollar = account * risk_pct / 100.0
        for r in filtered:
            if r.get("entry") and r.get("stop"):
                entry = r["entry"]["mid"]
                risk = abs(entry - r["stop"])
                if risk > 0:
                    qty = risk_dollar / risk
                    r["sizing"] = {
                        "risk_dollar": round(risk_dollar, 2),
                        "qty": round(qty, 8),
                        "notional": round(qty * entry, 2),
                    }

    return {
        "tf": tf,
        "exchange": feed.name if feed else "?",
        "scanned": len(symbols),
        "succeeded": len(results),
        "failed": len(errors),
        "errors": errors[:10],
        "results": filtered,
        "min_score": SCREENER_MIN_SCORE,
        "time": fmt_time(int(time.time() * 1000)),
    }


# =============================================================================
#  DASHBOARD PAGE
# =============================================================================
PAGE = r"""<!doctype html>
<html lang="en"><head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>MTF Confluence Dashboard</title>
<style>
:root{--bg:#0f1318;--card:#171d25;--line:#263041;--txt:#e6ebf2;--mut:#8a97a8;--navy:#1f3a5f;--good:#1e9e63;--warn:#d69e2e;--bad:#d1495b;--acc:#4c8dff;--sec-a:#4c8dff;--sec-b:#a855f7;--sec-c:#f59e0b;--sec-d:#14b8a6;--sec-e:#ec4899;--sec-f:#6366f1;--g1:#34d399;--g2:#10b981;--g3:#059669}
@media (prefers-color-scheme:light){:root{--bg:#f3f5f8;--card:#fff;--line:#d9dfe8;--txt:#1b2430;--mut:#667488}}
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
body{margin:0;background:var(--bg);color:var(--txt);font:15px/1.4 -apple-system,Segoe UI,Roboto,Arial,sans-serif;padding:12px;max-width:1100px;margin:0 auto}
h1{font-size:18px;margin:4px 0 10px}
h2{font-size:14px;margin:0 0 8px;color:var(--mut);text-transform:uppercase;letter-spacing:.04em}
.card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:12px;margin-bottom:12px}
.row{display:flex;gap:8px;flex-wrap:wrap;align-items:center}
input[type=text],input[type=number],select{background:var(--bg);color:var(--txt);border:1px solid var(--line);border-radius:10px;padding:11px 12px;font-size:16px;min-width:0}
#sym{flex:1 1 180px;text-transform:uppercase}
button{background:var(--acc);color:#fff;border:0;border-radius:10px;padding:11px 18px;font-size:16px;font-weight:600}
button:disabled{opacity:.6}
.chips{display:flex;gap:6px;flex-wrap:wrap;margin-top:8px}
.chip{background:var(--bg);border:1px solid var(--line);color:var(--txt);border-radius:999px;padding:5px 11px;font-size:13px;font-weight:500}
details>summary{cursor:pointer;color:var(--mut);margin-top:10px}
.opts{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:8px;margin-top:8px}
.opts label{display:flex;gap:8px;align-items:center;font-size:14px}
.opts input[type=number]{width:100%}
.grid2{display:grid;grid-template-columns:repeat(auto-fit,minmax(310px,1fr));gap:12px}
.top{display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap}
.price{font-size:26px;font-weight:700}
.meta{color:var(--mut);font-size:13px}
.big{font-size:40px;font-weight:800;line-height:1}
.badge{display:inline-block;padding:4px 12px;border-radius:999px;font-weight:700;color:#fff;font-size:14px}
.g-A{background:var(--good)}.g-B{background:var(--warn)}.g-V{background:var(--bad)}.g-N{background:#5b6675}
.sec{margin:8px 0}
.sec .lab{display:flex;justify-content:space-between;font-size:13px;color:var(--mut)}
.bar{height:8px;background:var(--bg);border-radius:6px;overflow:hidden;border:1px solid var(--line)}
.bar>i{display:block;height:100%;background:var(--acc)}
.veto{display:inline-block;background:rgba(209,73,91,.15);color:var(--bad);border:1px solid var(--bad);border-radius:8px;padding:2px 8px;font-size:12px;margin:3px 4px 0 0}
.it{display:flex;gap:10px;padding:8px 0;border-top:1px solid var(--line)}
.ic{width:22px;flex:0 0 22px;text-align:center;font-weight:800}
.it.ok .ic{color:var(--good)}.it.no .ic{color:var(--bad)}
.lb{font-size:14px}.lb em{float:right;font-style:normal;color:var(--mut);font-size:12px}
.dt{font-size:12.5px;color:var(--mut);word-break:break-word}
.shd{font-size:12px;font-weight:700;margin-top:10px}
table{width:100%;border-collapse:collapse;font-size:13.5px}
td,th{padding:6px 4px;border-top:1px solid var(--line);text-align:left}
th{color:var(--mut);font-weight:600;border-top:0}
td.r,th.r{text-align:right}
tr.now td{background:rgba(76,141,255,.15);font-weight:700}
.warn{color:var(--warn);font-size:13px;margin:6px 0}
.err{color:var(--bad);font-weight:600}
.foot{color:var(--mut);font-size:12px;text-align:center;margin:14px 0 24px}
.sec-A .lab span:first-child{color:var(--sec-a)}
.sec-B .lab span:first-child{color:var(--sec-b)}
.sec-C .lab span:first-child{color:var(--sec-c)}
.sec-D .lab span:first-child{color:var(--sec-d)}
.sec-E .lab span:first-child{color:var(--sec-e)}
.sec-F .lab span:first-child{color:var(--sec-f)}
.sec-A .bar>i{background:var(--sec-a)}
.sec-B .bar>i{background:var(--sec-b)}
.sec-C .bar>i{background:var(--sec-c)}
.sec-D .bar>i{background:var(--sec-d)}
.sec-E .bar>i{background:var(--sec-e)}
.sec-F .bar>i{background:var(--sec-f)}
.shd-A{color:var(--sec-a)}.shd-B{color:var(--sec-b)}.shd-C{color:var(--sec-c)}
.shd-D{color:var(--sec-d)}.shd-E{color:var(--sec-e)}.shd-F{color:var(--sec-f)}
.long-card{border-left:3px solid var(--good)}
.short-card{border-left:3px solid var(--bad)}
.big.txt-A{color:var(--good)}
.big.txt-B{color:var(--warn)}
.big.txt-V{color:var(--bad)}
.big.txt-N{color:var(--mut)}
.sig-card{border-width:2px}
.sig-card.long{border-color:var(--good)}
.sig-card.short{border-color:var(--bad)}
.sig-card.none{border-color:var(--line)}
.sig-head{display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:10px}
.sig-title{font-size:22px;font-weight:800}
.sig-title.long{color:var(--good)}
.sig-title.short{color:var(--bad)}
.sig-status{padding:4px 11px;border-radius:999px;font-size:11px;font-weight:800;letter-spacing:.05em;color:#fff}
.st-PREMIUM{background:linear-gradient(135deg,#f59e0b,#fbbf24);color:#111}
.st-STANDARD{background:var(--acc)}
.st-ARMED{background:var(--warn);color:#111}
.st-WATCHLIST{background:#5b6675}
.st-NO_SETUP{background:#2c3542;color:var(--mut)}
.sig-conf{margin-left:auto;font-size:13px;color:var(--mut);display:flex;align-items:center;gap:6px}
.sig-conf b{color:var(--txt);font-size:15px}
.cbar{display:inline-block;width:60px;height:6px;background:var(--bg);border-radius:3px;overflow:hidden}
.cbar>i{display:block;height:100%}
.cbar-lv1>i{background:var(--bad)}
.cbar-lv2>i{background:var(--warn)}
.cbar-lv3>i{background:var(--acc)}
.cbar-lv4>i{background:var(--good)}
.sig-meta{font-size:12.5px;color:var(--mut);margin-bottom:10px;display:flex;flex-wrap:wrap;gap:6px 14px;align-items:center}
.kz-yes{background:rgba(30,158,99,.15);color:var(--good);padding:2px 8px;border-radius:6px;font-weight:700;font-size:12px}
.kz-no{color:var(--mut);font-size:12px}
.sig-entry{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;background:var(--bg);border-radius:10px;padding:10px 12px;margin-bottom:10px}
.sig-entry .lbl{display:block;font-size:11px;color:var(--mut);text-transform:uppercase;letter-spacing:.05em}
.sig-entry .val{font-size:16px;font-weight:700}
.sig-entry .val.in{color:var(--good)}
.sig-entry .val.off{color:var(--warn)}
table.tps{margin:8px 0}
table.tps tr.sl td{color:var(--bad);font-weight:700}
tr.tp-1 td.pos{color:var(--g1);font-weight:700}
tr.tp-2 td.pos{color:var(--g2);font-weight:700}
tr.tp-3 td.pos{color:var(--g3);font-weight:700}
.sig-notes{font-size:12.5px;color:var(--warn);margin-top:8px}
.sig-notes div{margin:2px 0}
.risk-calc{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:8px;margin-top:8px;padding-top:10px;border-top:1px dashed var(--line)}
.risk-calc input{font-size:15px;padding:8px 10px}
.btn-copy{background:var(--acc);color:#fff;border:0;border-radius:8px;padding:8px 12px;font-size:13px;font-weight:600;margin-top:8px}
.btn-stop{background:#2c3542;color:var(--mut);font-size:12px;padding:7px 14px;margin-top:10px;border:1px solid var(--line)}
.btn-stop:hover{background:var(--bad);color:#fff}
.pos-card{border-width:2px;border-radius:12px}
.pos-card.pos-pass{border-color:var(--good)}
.pos-card.pos-caution{border-color:var(--warn)}
.pos-card.pos-avoid{border-color:var(--bad)}
.pos-card.pos-invalid{border-color:var(--mut)}
.verdict{display:inline-block;padding:4px 12px;border-radius:999px;font-weight:800;font-size:13px;color:#fff}
.verdict-pass{background:var(--good)}
.verdict-caution{background:var(--warn);color:#111}
.verdict-avoid{background:var(--bad)}
.verdict-invalid{background:#5b6675}
.pos-summary{font-size:14px;line-height:1.55;margin:6px 0 12px;color:var(--txt)}
.pos-advice{font-size:14px;font-weight:600;margin:6px 0 12px;padding:8px 12px;border-radius:8px;background:var(--bg)}
.pos-stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(110px,1fr));gap:8px;margin-bottom:10px}
.pos-stats>div{background:var(--bg);border-radius:8px;padding:8px 10px}
.pos-stats .lbl{display:block;font-size:11px;color:var(--mut);text-transform:uppercase;letter-spacing:.04em}
.pos-stats .val{font-size:16px;font-weight:700}
.pos-stats .val.good{color:var(--good)}
.pos-stats .val.warn{color:var(--warn)}
.pos-stats .val.bad{color:var(--bad)}
.scr-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:12px}
.scr-card{background:var(--bg);border:1px solid var(--line);border-radius:10px;padding:12px;cursor:pointer;transition:border-color .15s}
.scr-card:hover{border-color:var(--acc)}
.scr-head{display:flex;justify-content:space-between;align-items:flex-start;margin-bottom:8px}
.scr-sym{font-size:18px;font-weight:800}
.scr-score{font-size:32px;font-weight:800;line-height:1}
.scr-score span{font-size:14px;font-weight:600}
.scr-stats{display:flex;gap:12px;flex-wrap:wrap;font-size:12px;color:var(--mut);margin-bottom:8px}
.scr-stats b{color:var(--txt)}
.scr-entry{display:grid;grid-template-columns:1fr 1fr;gap:6px;background:var(--card);border-radius:8px;padding:8px 10px;margin-bottom:8px}
.scr-entry .lbl{display:block;font-size:10px;color:var(--mut);text-transform:uppercase;letter-spacing:.04em}
.scr-entry .val{font-size:14px;font-weight:700}
.scr-entry .val.good{color:var(--good)}
.scr-entry .val.warn{color:var(--warn)}
.scr-entry .val.bad{color:var(--bad)}
.scr-tps{width:100%;margin-top:6px;font-size:12px}
.scr-tps th,.scr-tps td{padding:4px 2px}
.scr-size{margin-top:8px;font-size:12.5px;padding:6px 8px;background:var(--card);border-radius:6px}
.scr-why{font-size:12px;color:var(--good);margin-top:6px;line-height:1.5}
.scr-warn{font-size:12px;color:var(--warn);margin-top:4px;line-height:1.5}
@media (max-width:420px){
  body{padding:8px}
  .card{padding:10px;border-radius:10px}
  h1{font-size:16px}
  .big{font-size:34px}
  .sig-title{font-size:19px}
  .sig-entry{grid-template-columns:1fr 1fr;padding:9px 10px}
  .risk-calc{grid-template-columns:1fr 1fr}
  .pos-stats{grid-template-columns:1fr 1fr}
  .scr-grid{grid-template-columns:1fr}
  .scr-entry{grid-template-columns:1fr 1fr}
  table{font-size:13px}
  td,th{padding:5px 3px}
}
@media (max-width:340px){
  .sig-entry,.risk-calc,.pos-stats,.scr-entry{grid-template-columns:1fr}
}
</style></head><body>
<h1>MTF Confluence Dashboard <span class="meta">ICT / SMC signals · all-pairs screener · position analyser</span></h1>

<div class="card">
  <div class="row">
    <input id="sym" type="text" placeholder="Pair e.g. HYPEUSDT, NEARUSDT" autocapitalize="characters" autocomplete="off" spellcheck="false">
    <select id="tf">
      <option>5m</option>
      <option selected>15m</option>
      <option>30m</option>
      <option>1h</option>
      <option>4h</option>
      <option>12h</option>
      <option>1d</option>
    </select>
    <button id="go">Scan</button>
  </div>
  <div class="chips" id="chips"></div>
  <details><summary>Options</summary>
    <div class="opts">
      <label><input type="checkbox" id="ev"> No catalyst in planned hold</label>
      <label><input type="checkbox" id="lv"> Veto: loss limit hit / risk undefined</label>
      <input id="hi" type="number" step="any" placeholder="Range high override">
      <input id="lo" type="number" step="any" placeholder="Range low override">
      <select id="ar"><option value="0">Auto-refresh off</option><option value="30">Every 30 s</option><option value="60">Every 60 s</option><option value="120">Every 2 min</option></select>
    </div>
  </details>
</div>

<div class="card">
  <div class="top">
    <h2>🎯 Rally Screener <span class="meta">— ALL perpetuals</span></h2>
    <span class="meta" id="scr_meta">fetches every available contract</span>
  </div>
  <div class="row">
    <select id="scr_tf" style="flex:1">
      <option>15m</option>
      <option>30m</option>
      <option selected>1h</option>
      <option>4h</option>
    </select>
    <input id="scr_acct" type="number" step="any" placeholder="Account $" value="1000" style="flex:1" min="0">
    <input id="scr_risk" type="number" step="any" placeholder="Risk %" value="1" style="flex:1" min="0">
    <button id="scr_go">Screen</button>
  </div>
  <div class="meta" style="margin-top:6px">Fetches the full perpetual list from the exchange, scores every pair for rally likelihood and sizes each setup to your account + risk %.</div>
</div>

<div id="screener"></div>

<div class="card">
  <h2>Your position <span class="meta">— optional, analysed against the checklist</span></h2>
  <div class="row">
    <select id="pos_side" style="flex:1">
      <option value="long">Long</option>
      <option value="short">Short</option>
    </select>
    <select id="pos_kind" style="flex:1">
      <option value="limit">Limit order</option>
      <option value="stop">Stop / conditional</option>
      <option value="market">Market order</option>
    </select>
  </div>
  <div class="row" style="margin-top:8px">
    <input id="pos_entry" type="number" step="any" placeholder="Entry / trigger" style="flex:1">
    <input id="pos_stop" type="number" step="any" placeholder="Stop loss" style="flex:1">
    <input id="pos_tp" type="number" step="any" placeholder="Take profit" style="flex:1">
  </div>
  <div class="row" style="margin-top:8px">
    <input id="pos_risk" type="number" step="any" placeholder="Risk % of account" value="1" style="flex:1">
    <input id="pos_acct" type="number" step="any" placeholder="Account size $" value="1000" style="flex:1">
  </div>
  <div class="meta" style="margin-top:6px">Fill Entry + Stop + TP to analyse your position. Fill account + risk % to compute size.</div>
</div>

<div id="position"></div>
<div id="signal"></div>
<div id="out"><div class="card meta">Enter a pair and tap Scan, or use the Rally Screener above.</div></div>
<div class="foot">Public exchange data, closed-candle structure. Educational tool, not financial advice.<br><button id="stop" class="btn-stop">■ Stop server</button></div>

<script>
const $=s=>document.querySelector(s);
const esc=s=>String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function fp(x){if(x===null||x===undefined)return '-';const a=Math.abs(x);
  if(a>=1000)return x.toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2});
  if(a>=100)return x.toFixed(2);if(a>=1)return x.toFixed(4);if(a>=0.01)return x.toFixed(5);return x.toFixed(8);}
const store={get(k,d){try{const v=localStorage.getItem(k);return v===null?d:v}catch(e){return d}},set(k,v){try{localStorage.setItem(k,v)}catch(e){}}};
let timer=null,busy=false,screenBusy=false;

const SEC={A:'A · HTF bias (Daily / 4H)',B:'B · Setup (chart TF)',C:'C · Execution',D:'D · Derivatives & event',E:'E · Momentum',F:'F · Trend stack'};
const SECTIONS_ORDER=['A','B','C','D','E','F'];
function gcls(g){return g==='A+'?'g-A':g==='B'?'g-B':g==='VETO'?'g-V':'g-N'}
function gtxt(g){return g==='A+'?'txt-A':g==='B'?'txt-B':g==='VETO'?'txt-V':'txt-N'}
function confLv(c){return c>=90?4:c>=80?3:c>=65?2:1}
function posCls(v){return v==='PASS'?'pass':v==='CAUTION'?'caution':v==='AVOID'?'avoid':'invalid'}
function scoreColor(s){if(s>=75)return 'var(--good)';if(s>=50)return 'var(--acc)';if(s>=30)return 'var(--warn)';return 'var(--mut)';}
function biasShort(v){return v===1?'bull':v===-1?'bear':'mix';}

function recent(){let r=[];try{r=JSON.parse(store.get('cf_recent','[]'))}catch(e){}return r}
function pushRecent(s){let r=recent().filter(x=>x!==s);r.unshift(s);store.set('cf_recent',JSON.stringify(r.slice(0,8)));drawChips()}
function drawChips(){const c=$('#chips');c.innerHTML=recent().map(s=>'<button class="chip" data-s="'+esc(s)+'">'+esc(s)+'</button>').join('');
  c.querySelectorAll('.chip').forEach(b=>b.onclick=()=>{$('#sym').value=b.dataset.s;scan()})}

function dirCard(title,d,open){
  const cls = title==='Long' ? 'long-card' : 'short-card';
  let h='<div class="card '+cls+'"><div class="top"><h2>'+title+'</h2><span class="badge '+gcls(d.grade)+'">'+esc(d.grade)+'</span></div>';
  h+='<div class="big '+gtxt(d.grade)+'">'+d.total+'<span class="meta"> / 100</span></div>';
  for(const k of SECTIONS_ORDER){
    const s=d.sections[k]; if(!s) continue;
    const pct=s.max>0?(s.score/s.max*100):0;
    h+='<div class="sec sec-'+k+'"><div class="lab"><span>'+SEC[k]+'</span><span>'+s.score+'/'+s.max+'</span></div>'+
       '<div class="bar"><i style="width:'+pct.toFixed(1)+'%"></i></div></div>'}
  if(d.vetoes.length){h+='<div>'+d.vetoes.map(v=>'<span class="veto">'+esc(v)+'</span>').join('')+'</div>'}
  h+='<details'+(open?' open':'')+'><summary>Checklist detail</summary>';
  let cur='';
  for(const it of d.items){
    if(it.sec!==cur){cur=it.sec;h+='<div class="shd shd-'+cur+'">'+SEC[cur]+'</div>'}
    h+='<div class="it '+(it.ok?'ok':'no')+'"><div class="ic">'+(it.ok?'✓':'✗')+'</div>'+
       '<div><div class="lb">'+esc(it.id)+' · '+esc(it.label)+'<em>'+(it.ok?it.pts:0)+'/'+it.pts+'</em></div>'+
       '<div class="dt">'+esc(it.detail)+'</div></div></div>'}
  h+='</details>';
  const s=d.setup;
  h+='<details><summary>Setup levels</summary><table>';
  const rows=[['Active setup',s.active?'yes':'no'],['Sweep',s.sweep||'-'],
    ['OTE zone',s.ote?fp(s.ote[0])+' – '+fp(s.ote[1]):'-'],
    ['FVG',s.fvg?fp(s.fvg[0])+' – '+fp(s.fvg[1]):'-'],
    ['Order block',s.ob?fp(s.ob[0])+' – '+fp(s.ob[1]):'-'],
    ['Stop',fp(s.stop)],['TP1',fp(s.tp1)],
    ['RR to TP1',s.rr_tp1===null?'-':s.rr_tp1.toFixed(1)],
    ['HTF draw',fp(s.draw)],
    ['RR to draw',s.rr_draw===null?'-':s.rr_draw.toFixed(1)]];
  h+=rows.map(r=>'<tr><td>'+esc(r[0])+'</td><td class="r">'+esc(r[1])+'</td></tr>').join('')+'</table></details></div>';
  return h;
}

function renderSignal(d, sig){
  if (!sig || sig.status === 'NO_SETUP'){
    let why = sig && sig.vetoes && sig.vetoes.length ? sig.vetoes.join(' · ') : 'no active setup';
    return '<div class="card sig-card none"><div class="sig-head"><div class="sig-title">— No actionable signal</div>'+
           '<span class="sig-status st-NO_SETUP">NO SETUP</span></div>'+
           '<div class="sig-meta">'+esc(why)+'</div></div>';
  }
  const sideCls = sig.side === 'LONG' ? 'long' : 'short';
  const icon = sig.side === 'LONG' ? '▲' : '▼';
  const lv = confLv(sig.confidence);
  const zoneCls = sig.in_zone ? 'in' : 'off';
  const zoneTxt = sig.in_zone ? '✓ IN ZONE' : '○ approaching';
  const kzHtml = sig.killzone
    ? '<span class="kz-yes">🕐 '+esc(sig.killzone)+'</span>'
    : '<span class="kz-no">outside killzone</span>';
  let h = '<div class="card sig-card '+sideCls+'">';
  h += '<div class="sig-head">';
  h += '<div class="sig-title '+sideCls+'">'+icon+' '+sig.side+' SIGNAL <span class="meta">'+esc(d.tf)+'</span></div>';
  h += '<span class="sig-status st-'+sig.status+'">'+sig.status+'</span>';
  h += '<span class="sig-conf">Confidence <b>'+sig.confidence+'</b>/100 <span class="cbar cbar-lv'+lv+'"><i style="width:'+sig.confidence+'%"></i></span></span>';
  h += '</div>';
  h += '<div class="sig-meta"><span>Grade '+esc(sig.grade)+'</span>'+kzHtml+'<span>Valid '+sig.expiry_bars+' bars</span></div>';
  h += '<div class="sig-entry">';
  h += '<div><span class="lbl">Entry zone</span><span class="val">'+fp(sig.entry_lo)+' – '+fp(sig.entry_hi)+'</span></div>';
  h += '<div><span class="lbl">Type</span><span class="val">'+esc(sig.entry_type)+'</span></div>';
  h += '<div><span class="lbl">Status</span><span class="val '+zoneCls+'">'+zoneTxt+'</span></div>';
  h += '<div><span class="lbl">Trigger</span><span class="val" style="font-size:13px">'+esc(sig.trigger)+'</span></div>';
  h += '</div>';
  h += '<table class="tps"><tr><th>Level</th><th class="r">Price</th><th class="r">R:R</th><th class="r">Size</th><th class="r">Basis</th><th class="r">P&amp;L</th></tr>';
  h += '<tr class="sl"><td>🛑 STOP</td><td class="r">'+fp(sig.stop)+'</td><td class="r">—</td><td class="r">100%</td><td class="r" style="font-size:12px">'+esc(sig.stop_basis)+'</td><td class="r neg" data-calc="stop">—</td></tr>';
  sig.tps.forEach(function(tp, idx){
    h += '<tr class="tp tp-'+(idx+1)+'"><td>'+esc(tp.name)+'</td><td class="r">'+fp(tp.price)+'</td><td class="r">'+tp.rr.toFixed(1)+'R</td><td class="r">'+tp.size_pct+'%</td><td class="r" style="font-size:12px">'+esc(tp.basis)+'</td><td class="r pos" data-calc="'+esc(tp.name)+'">—</td></tr>';
  });
  h += '</table>';
  h += '<div class="risk-calc">';
  h += '<label style="font-size:13px">Account $ <input id="acct" type="number" step="any" value="'+store.get('cf_acct','1000')+'" style="width:100%;margin-top:3px"></label>';
  h += '<label style="font-size:13px">Risk % <input id="riskpct" type="number" step="any" value="'+store.get('cf_risk','1')+'" style="width:100%;margin-top:3px"></label>';
  h += '<label style="font-size:13px">Qty <span id="qty-out" class="meta" style="display:block;padding-top:6px">—</span></label>';
  h += '<label style="font-size:13px">Max loss <span id="loss-out" class="meta" style="display:block;padding-top:6px">—</span></label>';
  h += '</div>';
  if (sig.notes && sig.notes.length) h += '<div class="sig-notes">'+sig.notes.map(n=>'<div>⚠ '+esc(n)+'</div>').join('')+'</div>';
  h += '<button class="btn-copy" id="copy-btn">📋 Copy Signal</button>';
  h += '</div>';
  return h;
}

function renderPosition(p){
  if (!p) return '';
  if (p.verdict === 'INVALID'){
    return '<div class="card pos-card pos-invalid"><div class="top"><h2>Position analysis</h2>'+
           '<span class="verdict verdict-invalid">INVALID</span></div>'+
           '<div class="err" style="margin:8px 0">'+esc(p.summary)+'</div>'+
           (p.advice?'<div class="pos-advice">'+esc(p.advice)+'</div>':'')+
           '</div>';
  }
  const cls = posCls(p.verdict);
  let h = '<div class="card pos-card pos-'+cls+'">';
  h += '<div class="top"><h2>Position analysis · '+esc(p.side.toUpperCase())+' · '+esc(p.kind)+'</h2>';
  h += '<span class="verdict verdict-'+cls+'">'+p.verdict+'</span></div>';
  h += '<div class="pos-summary">'+esc(p.summary)+'</div>';
  h += '<div class="pos-advice">'+esc(p.advice)+'</div>';
  h += '<div class="pos-stats">';
  h += '<div><span class="lbl">Entry</span><span class="val">'+fp(p.entry)+'</span></div>';
  h += '<div><span class="lbl">Stop</span><span class="val">'+fp(p.stop)+'</span></div>';
  h += '<div><span class="lbl">TP</span><span class="val">'+fp(p.tp)+'</span></div>';
  const rrCls = p.rr_tp >= 2 ? 'good' : p.rr_tp >= 1 ? 'warn' : 'bad';
  h += '<div><span class="lbl">R:R</span><span class="val '+rrCls+'">'+p.rr_tp.toFixed(2)+'R</span></div>';
  if (p.risk_pct_price !== undefined && p.risk_pct_price !== null) {
    h += '<div><span class="lbl">Price risk</span><span class="val">'+p.risk_pct_price.toFixed(2)+'%</span></div>';
  }
  if (p.atr_ratio !== undefined && p.atr_ratio !== null) {
    h += '<div><span class="lbl">ATR ratio</span><span class="val">'+p.atr_ratio.toFixed(2)+'×</span></div>';
  }
  if (p.size) {
    h += '<div><span class="lbl">Size</span><span class="val">'+p.size.qty.toFixed(4)+'</span></div>';
    h += '<div><span class="lbl">Max loss</span><span class="val">$'+p.size.risk_dollar.toFixed(2)+'</span></div>';
  }
  h += '</div>';
  h += '<div class="meta" style="margin-bottom:6px">'+p.passes+' of '+p.total+' checks passed ('+p.pass_pct.toFixed(0)+'%)'+
       (p.nearest_target?' · nearest liquidity target '+fp(p.nearest_target):'')+'</div>';
  h += '<details open><summary>All checks</summary>';
  for (const c of p.checks) {
    h += '<div class="it '+(c.ok?'ok':'no')+'"><div class="ic">'+(c.ok?'✓':'✗')+'</div>'+
         '<div><div class="lb">'+esc(c.label)+'</div><div class="dt">'+esc(c.detail)+'</div></div></div>';
  }
  h += '</details>';
  if (p.warnings && p.warnings.length) {
    h += '<div class="sig-notes">'+p.warnings.map(w=>'<div>⚠ '+esc(w)+'</div>').join('')+'</div>';
  }
  if (p.vetoes && p.vetoes.length) {
    h += '<div>'+p.vetoes.map(v=>'<span class="veto">'+esc(v)+'</span>').join('')+'</div>';
  }
  h += '</div>';
  return h;
}

function attachCalc(sig){
  const acct = document.getElementById('acct');
  const rp   = document.getElementById('riskpct');
  if (!acct || !rp) return;
  function update(){
    const a = parseFloat(acct.value) || 0;
    const r = parseFloat(rp.value) || 0;
    store.set('cf_acct', a); store.set('cf_risk', r);
    if (a <= 0 || r <= 0) return;
    const riskDollar = a * r / 100;
    const entry = sig.entry_mid;
    const risk = Math.abs(entry - sig.stop);
    if (risk <= 0) return;
    const qty = riskDollar / risk;
    const q = document.getElementById('qty-out');
    const l = document.getElementById('loss-out');
    if (q) q.textContent = qty.toFixed(4)+' ≈ '+(qty*entry).toFixed(2)+' USDT';
    if (l) l.textContent = '-$'+riskDollar.toFixed(2);
    for (const tp of sig.tps){
      const rr = Math.abs(tp.price - entry) / risk;
      const pnl = riskDollar * rr * tp.size_pct / 100;
      document.querySelectorAll('[data-calc="'+tp.name+'"]').forEach(function(el){
        el.textContent = '+$'+pnl.toFixed(2)+' ('+rr.toFixed(1)+'R)';
      });
    }
    document.querySelectorAll('[data-calc="stop"]').forEach(function(el){
      el.textContent = '-$'+riskDollar.toFixed(2);
    });
  }
  acct.oninput = update; rp.oninput = update;
  update();
}

async function copySignal(sig, d){
  if(!sig || sig.status==='NO_SETUP') return;
  const lines = [
    d.symbol+' '+d.tf+' '+sig.side+' '+sig.status+' (conf '+sig.confidence+'/100)',
    'Entry: '+fp(sig.entry_lo)+' – '+fp(sig.entry_hi)+' ('+sig.entry_type+')',
    'Stop:  '+fp(sig.stop)+'  ('+sig.stop_basis+')',
    ...sig.tps.map(t=>t.name+': '+fp(t.price)+'  '+t.rr.toFixed(1)+'R  '+t.size_pct+'%  ('+t.basis+')'),
    'Killzone: '+(sig.killzone||'none')+' · Expires in '+sig.expiry_bars+' bars',
    'Trigger: '+sig.trigger,
  ];
  const txt = lines.join('\n');
  try{
    await navigator.clipboard.writeText(txt);
    alert('Signal copied to clipboard');
  }catch(e){
    const ta=document.createElement('textarea');ta.value=txt;
    document.body.appendChild(ta);ta.select();document.execCommand('copy');
    document.body.removeChild(ta);alert('Signal copied to clipboard');
  }
}

function render(d){
  document.getElementById('position').innerHTML = renderPosition(d.position || null);
  const sig = d.best ? d[d.best].signal : null;
  document.getElementById('signal').innerHTML = renderSignal(d, sig);
  if (sig && sig.status !== 'NO_SETUP'){
    attachCalc(sig);
    const btn = document.getElementById('copy-btn');
    if (btn) btn.onclick = function(){ copySignal(sig, d); };
  }
  const b = function(v){return v===1?'bullish':v===-1?'bearish':'mixed';};
  let h = '<div class="card"><div class="top"><div><div class="meta">'+esc(d.symbol)+' · '+esc(d.tf)+' chart · LTF '+esc(d.ltf)+'</div><div class="price">'+fp(d.price)+'</div></div>';
  h += '<div class="meta" style="text-align:right">'+esc(d.exchange)+'<br>'+esc(d.time)+'<br>Killzone: '+esc(d.killzone||'none')+'</div></div>';
  let envLine = 'Bias — Daily: '+b(d.env.d_bias)+' · 4H: '+b(d.env.h4_bias)+' · 1H: '+b(d.env.h1_bias)+' · ATR14: '+fp(d.env.atr);
  if (d.env.funding !== null && d.env.funding !== undefined) envLine += ' · Funding: '+d.env.funding.toFixed(4)+'%';
  if (d.env.rsi !== null && d.env.rsi !== undefined) envLine += ' · RSI: '+d.env.rsi.toFixed(1);
  if (d.env.adx !== null && d.env.adx !== undefined) envLine += ' · ADX: '+d.env.adx.toFixed(1);
  h += '<div class="meta" style="margin-top:6px">'+esc(envLine)+'</div>';
  h += d.warnings.map(function(w){return '<div class="warn">⚠ '+esc(w)+'</div>';}).join('')+'</div>';
  const lead = d.long.total >= d.short.total;
  h += '<div class="grid2">'+dirCard('Long', d.long, lead)+dirCard('Short', d.short, !lead)+'</div>';
  const lv = d.levels.slice().sort(function(a,b){return b.hi-a.hi;});
  let t = '<div class="card"><h2>Key levels</h2><table><tr><th>Level</th><th class="r">Price</th><th class="r">Dist</th></tr>';
  let placed = false;
  const nowRow = '<tr class="now"><td>Price now</td><td class="r">'+fp(d.price)+'</td><td class="r">—</td></tr>';
  for (const l of lv){
    if (!placed && l.hi < d.price){ t += nowRow; placed = true; }
    const near = d.price>l.hi ? l.hi : (d.price<l.lo ? l.lo : d.price);
    const dist = (near - d.price) / d.price * 100;
    t += '<tr><td>'+esc(l.name)+'</td><td class="r">'+(l.lo===l.hi ? fp(l.lo) : fp(l.lo)+' – '+fp(l.hi))+'</td><td class="r">'+(dist===0?'inside':(dist>0?'+':'')+dist.toFixed(2)+'%')+'</td></tr>';
  }
  if (!placed) t += nowRow;
  t += '</table></div>';
  document.getElementById('out').innerHTML = h + t;
}

async function scan(){
  if(busy)return;
  const sym=$('#sym').value.trim();
  if(!sym){$('#out').innerHTML='<div class="card err">Enter a pair first.</div>';return}
  busy=true;$('#go').disabled=true;$('#go').textContent='Scanning…';
  const q=new URLSearchParams({symbol:sym,tf:$('#tf').value,event:$('#ev').checked?1:0,veto:$('#lv').checked?1:0});
  if($('#hi').value)q.set('hi',$('#hi').value);
  if($('#lo').value)q.set('lo',$('#lo').value);
  const pe=$('#pos_entry').value.trim();
  const ps=$('#pos_stop').value.trim();
  const pt=$('#pos_tp').value.trim();
  if (pe && ps && pt) {
    q.set('pos_side', $('#pos_side').value);
    q.set('pos_kind', $('#pos_kind').value);
    q.set('pos_entry', pe);
    q.set('pos_stop', ps);
    q.set('pos_tp', pt);
    if ($('#pos_risk').value) q.set('pos_risk_pct', $('#pos_risk').value);
    if ($('#pos_acct').value) q.set('pos_acct', $('#pos_acct').value);
  }
  try{
    const r=await fetch('/api/scan?'+q.toString());const d=await r.json();
    if(d.error){$('#out').innerHTML='<div class="card err">'+esc(d.error)+'</div>';document.getElementById('signal').innerHTML='';document.getElementById('position').innerHTML='';}
    else{render(d);store.set('cf_symbol',d.symbol);store.set('cf_tf',d.tf);pushRecent(d.symbol)}
  }catch(e){$('#out').innerHTML='<div class="card err">Could not reach the local server: '+esc(e)+'</div>'}
  busy=false;$('#go').disabled=false;$('#go').textContent='Scan'}

async function screenRun(){
  if(screenBusy)return;
  screenBusy=true;$('#scr_go').disabled=true;$('#scr_go').textContent='Screening…';
  $('#screener').innerHTML='<div class="card meta">Fetching full perpetual list and scanning every contract… this can take a minute.</div>';
  const q=new URLSearchParams({
    tf: $('#scr_tf').value,
    acct: $('#scr_acct').value || '',
    risk_pct: $('#scr_risk').value || '',
  });
  try{
    const r=await fetch('/api/screener?'+q.toString());
    const d=await r.json();
    if(d.error){$('#screener').innerHTML='<div class="card err">'+esc(d.error)+'</div>';}
    else{renderScreener(d);}
  }catch(e){$('#screener').innerHTML='<div class="card err">Could not reach the local server: '+esc(e)+'</div>';}
  screenBusy=false;$('#scr_go').disabled=false;$('#scr_go').textContent='Screen';
}

function renderScreener(d){
  let h='';
  if(!d.results.length){
    h='<div class="card"><div class="meta">No rallies found above '+d.min_score+'% (scanned '+d.scanned+', succeeded '+d.succeeded+').</div>';
    if(d.errors.length)h+='<div class="warn">'+d.errors.slice(0,3).map(esc).join('<br>')+'</div>';
    h+='</div>';
    document.getElementById('screener').innerHTML=h;
    return;
  }
  h='<div class="card"><div class="top"><h2>🏆 Rally Candidates</h2><span class="meta">'+d.succeeded+'/'+d.scanned+' perpetuals · '+esc(d.tf)+' · '+esc(d.exchange)+' · min score '+d.min_score+'%</span></div>';
  h+='<div class="scr-grid">';
  for(const r of d.results)h+=renderScreenCard(r);
  h+='</div>';
  if(d.errors.length)h+='<div class="warn">'+d.errors.slice(0,3).map(e=>'⚠ '+esc(e)).join('<br>')+'</div>';
  h+='</div>';
  document.getElementById('screener').innerHTML=h;
}

function renderScreenCard(r){
  let h='<div class="scr-card" data-sym="'+esc(r.symbol)+'" onclick="pickSymbol(\''+esc(r.symbol)+'\')">';
  h+='<div class="scr-head">';
  h+='<div><div class="scr-sym">'+esc(r.symbol)+'</div>';
  h+='<div class="meta">D '+esc(biasShort(r.bias.d))+' · 4H '+esc(biasShort(r.bias.h4))+' · 1H '+esc(biasShort(r.bias.h1))+'</div></div>';
  h+='<div class="scr-score" style="color:'+scoreColor(r.rally_score)+'">'+r.rally_score+'<span class="meta">%</span></div>';
  h+='</div>';
  h+='<div class="scr-stats">';
  h+='<span>Price <b>'+fp(r.price)+'</b></span>';
  h+='<span>Grade <b>'+esc(r.grade)+'</b></span>';
  h+='<span>Status <b>'+esc(r.status)+'</b></span>';
  h+='</div>';
  if(r.entry){
    h+='<div class="scr-entry">';
    h+='<div><span class="lbl">Entry zone</span><span class="val">'+fp(r.entry.lo)+'–'+fp(r.entry.hi)+'</span></div>';
    h+='<div><span class="lbl">Stop</span><span class="val bad">'+fp(r.stop)+'</span></div>';
    h+='<div><span class="lbl">R:R</span><span class="val">'+r.rr_tp1.toFixed(1)+'R</span></div>';
    h+='<div><span class="lbl">Status</span><span class="val '+(r.in_zone?'good':'warn')+'">'+(r.in_zone?'✓ IN ZONE':'○ approaching')+'</span></div>';
    h+='</div>';
    h+='<table class="scr-tps"><tr><th>TP</th><th class="r">Price</th><th class="r">R</th><th class="r">%</th><th class="r">P&amp;L</th></tr>';
    for(const t of r.tps){
      let pnl='—';
      if(r.sizing){
        const entry=r.entry.mid;
        const risk=Math.abs(entry-r.stop);
        if(risk>0){
          const dollar=r.sizing.risk_dollar*t.rr*t.size_pct/100;
          pnl='+$'+dollar.toFixed(2);
        }
      }
      h+='<tr><td>'+esc(t.name)+'</td><td class="r">'+fp(t.price)+'</td><td class="r">'+t.rr.toFixed(1)+'</td><td class="r">'+t.size_pct+'</td><td class="r">'+pnl+'</td></tr>';
    }
    h+='</table>';
    if(r.sizing){
      h+='<div class="scr-size">Size <b>'+r.sizing.qty.toFixed(4)+'</b> ≈ $'+r.sizing.notional.toFixed(2)+' notional · max loss $'+r.sizing.risk_dollar.toFixed(2)+'</div>';
    }
  }else{
    h+='<div class="meta" style="margin-top:8px">No active entry — '+(r.grade==='VETO'?'vetoed':'monitoring')+'</div>';
  }
  if(r.reasons.length)h+='<div class="scr-why">✓ '+r.reasons.slice(0,4).map(esc).join(' · ')+'</div>';
  if(r.warnings.length)h+='<div class="scr-warn">⚠ '+r.warnings.slice(0,2).map(esc).join(' · ')+'</div>';
  h+='</div>';
  return h;
}

function pickSymbol(s){
  $('#sym').value=s;
  window.scrollTo({top:0,behavior:'smooth'});
  scan();
}

function setTimer(){if(timer){clearInterval(timer);timer=null}const s=parseInt($('#ar').value,10);if(s>0)timer=setInterval(()=>{if($('#sym').value.trim())scan()},s*1000)}
$('#go').onclick=scan;
$('#scr_go').onclick=screenRun;
$('#sym').addEventListener('keydown',e=>{if(e.key==='Enter')scan()});
$('#ar').onchange=setTimer;
$('#sym').value=store.get('cf_symbol','HYPEUSDT');$('#tf').value=store.get('cf_tf','15m');
drawChips();

document.getElementById('stop').onclick = async function(){
  if(!confirm('Stop the local server? The dashboard will go offline.')) return;
  try{ await fetch('/api/shutdown'); }catch(e){}
  document.body.innerHTML = '<div class="card" style="text-align:center;padding:60px 20px;margin-top:20vh">'+
    '<h2>Server stopped</h2>'+
    '<p class="meta">Close this tab. If Pydroid is still showing "running", press its ■ Stop button.</p></div>';
};
</script></body></html>
"""
PAGE_BYTES = PAGE.encode("utf-8")


# =============================================================================
#  SERVER
# =============================================================================
class Handler(BaseHTTPRequestHandler):
    server_version = "ConfluenceDash/1.3"

    def log_message(self, fmt, *args):
        sys.stdout.write("[%s] %s\n" % (datetime.now().strftime("%H:%M:%S"), fmt % args))
        sys.stdout.flush()

    def _send(self, code, body, ctype):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, code, obj):
        self._send(code, json.dumps(obj).encode("utf-8"), "application/json; charset=utf-8")

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        if u.path in ("/", "/index.html"):
            self._send(200, PAGE_BYTES, "text/html; charset=utf-8")
        elif u.path == "/api/scan":
            q = urllib.parse.parse_qs(u.query)

            def one(k, d=""):
                return (q.get(k, [d]) or [d])[0]

            def num(k):
                try:
                    v = float(one(k))
                    return v if v > 0 else None
                except ValueError:
                    return None

            opts = {"event_clear": one("event") == "1", "loss_veto": one("veto") == "1",
                    "hi": num("hi"), "lo": num("lo")}

            pe = num("pos_entry")
            ps = num("pos_stop")
            pt = num("pos_tp")
            if pe is not None and ps is not None and pt is not None:
                side = one("pos_side", "long").lower()
                if side not in ("long", "short"):
                    side = "long"
                kind = one("pos_kind", "limit").lower()
                if kind not in ("limit", "stop", "market"):
                    kind = "limit"
                opts["position"] = {
                    "side": side,
                    "kind": kind,
                    "entry": pe,
                    "stop": ps,
                    "tp": pt,
                    "risk_pct": num("pos_risk_pct"),
                    "acct": num("pos_acct"),
                }

            try:
                self._json(200, scan(one("symbol"), one("tf", "15m"), opts))
            except FeedError as e:
                self._json(200, {"error": str(e)})
            except Exception as e:
                self._json(200, {"error": "internal error: %s" % e})
        elif u.path == "/api/screener":
            q = urllib.parse.parse_qs(u.query)

            def one(k, d=""):
                return (q.get(k, [d]) or [d])[0]

            def num(k):
                try:
                    v = float(one(k))
                    return v if v > 0 else None
                except ValueError:
                    return None

            tf = one("tf", SCREENER_DEFAULT_TF)
            if tf not in CHART_TFS:
                tf = SCREENER_DEFAULT_TF
            acct = num("acct")
            risk_pct = num("risk_pct")
            try:
                self._json(200, run_screener(
                    tf,
                    {"event_clear": False, "loss_veto": False, "hi": None, "lo": None},
                    account=acct, risk_pct=risk_pct,
                ))
            except Exception as e:
                self._json(200, {"error": "screener error: %s" % e})
        elif u.path == "/api/shutdown":
            self._json(200, {"ok": True, "msg": "server stopping"})
            _shutdown_event.set()
        elif u.path == "/favicon.ico":
            self._send(204, b"", "image/x-icon")
        else:
            self._send(404, b"not found", "text/plain")


def main():
    srv = None
    port = PORT
    for p in range(PORT, PORT + 20):
        try:
            srv = ThreadingHTTPServer((HOST, p), Handler)
            port = p
            break
        except OSError:
            continue
    if srv is None:
        print("Could not bind a port in %d-%d" % (PORT, PORT + 19), flush=True)
        print("Close other Python servers in Pydroid and try again.", flush=True)
        return

    url = "http://%s:%d/" % (HOST, port)
    print(flush=True)
    print("=" * 52, flush=True)
    print("  MTF CONFLUENCE DASHBOARD%s" % ("  [DEMO]" if DEMO_MODE else ""), flush=True)
    print("  Chart TFs: 5m 15m 30m 1h 4h 12h 1d", flush=True)
    print("  + manual position analyser", flush=True)
    print("  + all-pairs rally screener (fetches every perpetual)", flush=True)
    print("-" * 52, flush=True)
    print("  Open in browser:  %s" % url, flush=True)
    print("  (tap the link above; localhost only)", flush=True)
    print("=" * 52, flush=True)
    print(flush=True)

    def watcher():
        _shutdown_event.wait()
        try:
            srv.shutdown()
        except Exception:
            pass

    threading.Thread(target=watcher, daemon=True).start()

    if not DEMO_MODE:
        try:
            webbrowser.open(url)
        except Exception:
            pass

    try:
        srv.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        print("\nKeyboard interrupt - stopping server", flush=True)
    except Exception as e:
        print("Server error: %s" % e, flush=True)
    finally:
        try:
            srv.server_close()
        except Exception:
            pass
        print("Server stopped.", flush=True)


if __name__ == "__main__":
    main()