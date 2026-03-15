"""
MEXC Smart Trading Bot
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
40 индикаторов + сигналы LONG/SHORT
Серебро / Золото / BTC + любые пары MEXC

Установка:
    pip install python-telegram-bot==20.7 aiohttp pandas pandas-ta

Запуск:
    python mexc_price_bot.py
"""

import asyncio
import logging
from datetime import datetime
from typing import Dict, List, Optional, Tuple

import hashlib
import hmac
import time as time_module

import aiohttp
import pandas as pd

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import (
    Application, CallbackQueryHandler, CommandHandler,
    ContextTypes, MessageHandler, filters,
)

# ─────────────────────────────────────────────
#  CONFIG — вставь свой токен
# ─────────────────────────────────────────────
BOT_TOKEN       = "8391650748:AAF85_FqPdC3hoOXAGymCh5krfilRcSqd1s"
MEXC_API_KEY    = "mx0vgl8b79EsTX5MWe"     # MEXC API ключ (Read Only)
MEXC_API_SECRET = "79382f11384941298dac2f661ee636f0"  # MEXC Secret Key

MEXC_SPOT_URL    = "https://api.mexc.com/api/v3/ticker/price"
MEXC_KLINES_URL  = "https://api.mexc.com/api/v3/klines"
MEXC_FUTURES_URL = "https://contract.mexc.com/api/v1/contract/ticker"
MEXC_FUT_KLINES  = "https://contract.mexc.com/api/v1/contract/kline"

FUTURES_PAIRS = {"SILVERUSDT", "XAUTUSDT"}

PAIRS = {
    "SILVERUSDT": "🥈 Silver  (XAG/USDT)",
    "XAUTUSDT":   "🥇 Gold    (XAUT/USDT)",
    "BTCUSDT":    "₿  Bitcoin (BTC/USDT)",
}

UPDATE_INTERVAL = 10   # сек между обновлениями цены
KLINES_LIMIT    = 200  # свечей для расчёта

logging.basicConfig(format="%(asctime)s | %(levelname)s | %(message)s", level=logging.INFO)
log = logging.getLogger(__name__)

# ─────────────────────────────────────────────
#  In-memory state
# ─────────────────────────────────────────────
subscriptions:       Dict[int, dict]            = {}
alerts:              Dict[int, Dict[str, list]] = {}
alert_input_pending: Dict[int, dict]            = {}
price_cache:         Dict[str, Optional[float]] = {s: None for s in PAIRS}
auto_signal_subs:    Dict[int, dict] = {}   # chat_id -> {symbols: set, interval: str}
last_signals:        Dict[str, str]  = {}   # "chat_id_symbol_interval" -> last signal

# Account monitoring: chat_id -> True/False
account_monitor_subs: Dict[int, bool] = {}
# Last known positions: {symbol: {side, size, entry, pnl, status}}
last_positions: Dict[str, dict] = {}


# ═══════════════════════════════════════════════
#  MEXC API
# ═══════════════════════════════════════════════

async def fetch_price(session: aiohttp.ClientSession, symbol: str) -> Optional[float]:
    try:
        if symbol in FUTURES_PAIRS:
            fut_sym = symbol.replace("USDT", "_USDT")
            async with session.get(MEXC_FUTURES_URL, params={"symbol": fut_sym},
                                   timeout=aiohttp.ClientTimeout(total=6)) as r:
                d = await r.json()
                if r.status == 200 and d.get("success") and d.get("data"):
                    return float(d["data"]["lastPrice"])
        else:
            async with session.get(MEXC_SPOT_URL, params={"symbol": symbol},
                                   timeout=aiohttp.ClientTimeout(total=6)) as r:
                d = await r.json()
                if r.status == 200 and "price" in d:
                    return float(d["price"])
    except Exception as e:
        log.debug(f"fetch_price {symbol}: {e}")
    return None


HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Accept": "application/json",
}

async def fetch_klines(session: aiohttp.ClientSession, symbol: str,
                       interval: str = "15m") -> Optional[pd.DataFrame]:
    try:
        if symbol in FUTURES_PAIRS:
            fut_sym = symbol.replace("USDT", "_USDT")
            imap = {"1m": "Min1", "5m": "Min5", "15m": "Min15",
                    "1h": "Hour1", "4h": "Hour4", "1d": "Day1"}
            url = f"{MEXC_FUT_KLINES}/{fut_sym}"
            async with session.get(url,
                                   params={"interval": imap.get(interval, "Min15"),
                                           "limit": KLINES_LIMIT},
                                   headers=HEADERS,
                                   timeout=aiohttp.ClientTimeout(total=10)) as r:
                d = await r.json(content_type=None)
                if r.status == 200 and d.get("success") and d.get("data"):
                    rows = d["data"]
                    df = pd.DataFrame(rows,
                                      columns=["time", "open", "close", "high", "low", "vol", "amount"])
                    for c in ["open", "close", "high", "low", "vol"]:
                        df[c] = pd.to_numeric(df[c], errors="coerce")
                    return df.rename(columns={"vol": "volume"})[
                        ["time", "open", "high", "low", "close", "volume"]
                    ].dropna()
                else:
                    log.warning(f"klines futures {symbol}: {str(d)[:150]}")
        else:
            async with session.get(MEXC_KLINES_URL,
                                   params={"symbol": symbol, "interval": interval,
                                           "limit": KLINES_LIMIT},
                                   timeout=aiohttp.ClientTimeout(total=10)) as r:
                data = await r.json()
                if r.status == 200 and isinstance(data, list) and len(data) > 10:
                    df = pd.DataFrame(data, columns=[
                        "time", "open", "high", "low", "close", "volume",
                        "close_time", "quote_vol", "trades", "tb", "tq", "ig"
                    ])
                    for c in ["open", "high", "low", "close", "volume"]:
                        df[c] = pd.to_numeric(df[c], errors="coerce")
                    return df[["time", "open", "high", "low", "close", "volume"]].dropna()
    except Exception as e:
        log.warning(f"fetch_klines {symbol}: {e}")
    return None



# ═══════════════════════════════════════════════
#  MEXC ACCOUNT API
# ═══════════════════════════════════════════════

def _mexc_sign(params: dict, secret: str) -> str:
    query = "&".join(f"{k}={v}" for k, v in sorted(params.items()))
    return hmac.new(secret.encode(), query.encode(), hashlib.sha256).hexdigest()


async def fetch_futures_positions(session: aiohttp.ClientSession) -> Optional[list]:
    if MEXC_API_KEY == "YOUR_MEXC_API_KEY":
        return None
    try:
        ts     = int(time_module.time() * 1000)
        params = {"timestamp": ts}
        sig    = _mexc_sign(params, MEXC_API_SECRET)
        params["signature"] = sig
        headers = {"X-MEXC-APIKEY": MEXC_API_KEY, "Content-Type": "application/json"}
        url = "https://contract.mexc.com/api/v1/private/position/open_positions"
        async with session.get(url, params=params, headers=headers,
                               timeout=aiohttp.ClientTimeout(total=8)) as r:
            d = await r.json(content_type=None)
            if d.get("success"):
                return d.get("data", [])
            log.debug(f"positions api: {d}")
    except Exception as e:
        log.debug(f"fetch_positions: {e}")
    return None


async def fetch_futures_history(session: aiohttp.ClientSession, limit: int = 10) -> Optional[list]:
    if MEXC_API_KEY == "YOUR_MEXC_API_KEY":
        return None
    try:
        ts     = int(time_module.time() * 1000)
        params = {"timestamp": ts, "pageSize": limit, "pageNum": 1}
        sig    = _mexc_sign(params, MEXC_API_SECRET)
        params["signature"] = sig
        headers = {"X-MEXC-APIKEY": MEXC_API_KEY}
        url = "https://contract.mexc.com/api/v1/private/position/list/history_positions"
        async with session.get(url, params=params, headers=headers,
                               timeout=aiohttp.ClientTimeout(total=8)) as r:
            d = await r.json(content_type=None)
            if d.get("success"):
                return d.get("data", {}).get("resultList", [])
    except Exception as e:
        log.debug(f"fetch_history: {e}")
    return None


def fmt_pos_open(p: dict) -> str:
    sym   = p.get("symbol", "?").replace("_", "")
    side  = "🟢 LONG" if p.get("positionType") == 1 else "🔴 SHORT"
    size  = p.get("holdVol", 0)
    entry = float(p.get("openAvgPrice", 0) or 0)
    pnl   = float(p.get("unrealisedPNL", 0) or 0)
    liq   = float(p.get("liquidatePrice", 0) or 0)
    lev   = p.get("leverage", "?")
    sign  = "+" if pnl >= 0 else ""
    pnl_icon = "💚" if pnl >= 0 else "🔴"
    return (
        f"<b>{sym}</b> {side} x{lev}\n"
        f"Вход:  <b>${entry:,.4f}</b>\n"
        f"Объём: {size}\n"
        f"{pnl_icon} PNL: <b>{sign}{pnl:.4f} USDT</b>\n"
        f"Ликвидация: ${liq:,.4f}"
    )


def fmt_pos_closed(p: dict) -> str:
    sym   = p.get("symbol", "?").replace("_", "")
    side  = "🟢 LONG" if p.get("positionType") == 1 else "🔴 SHORT"
    entry = float(p.get("openAvgPrice", 0) or 0)
    close = float(p.get("closeAvgPrice", 0) or 0)
    pnl   = float(p.get("realised", 0) or 0)
    sign  = "+" if pnl >= 0 else ""
    pnl_icon = "✅" if pnl >= 0 else "❌"
    return (
        f"<b>{sym}</b> {side}\n"
        f"Вход:   ${entry:,.4f}\n"
        f"Выход:  ${close:,.4f}\n"
        f"{pnl_icon} PNL: <b>{sign}{pnl:.4f} USDT</b>"
    )

# ═══════════════════════════════════════════════
#  INDICATOR CALCULATIONS (40 шт.)
# ═══════════════════════════════════════════════

def _ema(s: pd.Series, p: int) -> pd.Series:
    return s.ewm(span=p, adjust=False).mean()

def _sma(s: pd.Series, p: int) -> pd.Series:
    return s.rolling(p).mean()

def _rsi(s: pd.Series, p: int = 14) -> pd.Series:
    d = s.diff()
    g = d.clip(lower=0).rolling(p).mean()
    l = (-d.clip(upper=0)).rolling(p).mean()
    return 100 - 100 / (1 + g / l.replace(0, float("nan")))

def _atr(df: pd.DataFrame, p: int = 14) -> pd.Series:
    hl = df["high"] - df["low"]
    hc = (df["high"] - df["close"].shift()).abs()
    lc = (df["low"]  - df["close"].shift()).abs()
    return pd.concat([hl, hc, lc], axis=1).max(axis=1).rolling(p).mean()

def _stoch(df: pd.DataFrame, k=14, d=3):
    lo = df["low"].rolling(k).min()
    hi = df["high"].rolling(k).max()
    kp = 100 * (df["close"] - lo) / (hi - lo + 1e-9)
    return kp, kp.rolling(d).mean()

def _wr(df: pd.DataFrame, p: int = 14) -> pd.Series:
    hi = df["high"].rolling(p).max()
    lo = df["low"].rolling(p).min()
    return -100 * (hi - df["close"]) / (hi - lo + 1e-9)

def _cci(df: pd.DataFrame, p: int = 20) -> pd.Series:
    tp  = (df["high"] + df["low"] + df["close"]) / 3
    sma = tp.rolling(p).mean()
    mad = tp.rolling(p).apply(lambda x: float((abs(x - x.mean())).mean()), raw=True)
    return (tp - sma) / (0.015 * mad + 1e-9)

def _macd(s: pd.Series, f=12, sl=26, sig=9):
    line   = _ema(s, f) - _ema(s, sl)
    signal = _ema(line, sig)
    return line, signal, line - signal

def _obv(df: pd.DataFrame) -> pd.Series:
    d = df["close"].diff().apply(lambda x: 1 if x > 0 else (-1 if x < 0 else 0))
    return (d * df["volume"]).cumsum()

def _mfi(df: pd.DataFrame, p: int = 14) -> pd.Series:
    tp  = (df["high"] + df["low"] + df["close"]) / 3
    mf  = tp * df["volume"]
    pos = mf.where(tp > tp.shift(), 0).rolling(p).sum()
    neg = mf.where(tp < tp.shift(), 0).rolling(p).sum()
    return 100 - 100 / (1 + pos / (neg + 1e-9))

def _adx(df: pd.DataFrame, p: int = 14):
    tr      = _atr(df, 1)
    pdm     = (df["high"].diff()).clip(lower=0)
    mdm     = (-df["low"].diff()).clip(lower=0)
    pdm     = pdm.where(pdm > mdm, 0)
    mdm     = mdm.where(mdm > pdm, 0)
    atr14   = tr.rolling(p).mean()
    pdi     = 100 * pdm.rolling(p).mean() / (atr14 + 1e-9)
    mdi     = 100 * mdm.rolling(p).mean() / (atr14 + 1e-9)
    dx      = 100 * (pdi - mdi).abs() / (pdi + mdi + 1e-9)
    return dx.rolling(p).mean(), pdi, mdi

def _bb(s: pd.Series, p=20, std=2):
    m = _sma(s, p)
    d = s.rolling(p).std()
    return m + std * d, m, m - std * d

def _ichimoku(df: pd.DataFrame):
    def mid(h, l): return (h + l) / 2
    tenkan  = mid(df["high"].rolling(9).max(),  df["low"].rolling(9).min())
    kijun   = mid(df["high"].rolling(26).max(), df["low"].rolling(26).min())
    senA    = ((tenkan + kijun) / 2).shift(26)
    senB    = mid(df["high"].rolling(52).max(), df["low"].rolling(52).min()).shift(26)
    return tenkan, kijun, senA, senB

def _psar(df: pd.DataFrame, af0=0.02, afs=0.02, afm=0.2) -> pd.Series:
    c, h, l = df["close"].values, df["high"].values, df["low"].values
    n   = len(c)
    sar = [0.0] * n
    bull = True; af = af0; ep = l[0]; sar[0] = h[0]
    for i in range(1, n):
        sar[i] = sar[i-1] + af * (ep - sar[i-1])
        if bull:
            if l[i] < sar[i]:
                bull = False; sar[i] = ep; ep = l[i]; af = af0
            else:
                if h[i] > ep: ep = h[i]; af = min(af + afs, afm)
                sar[i] = min(sar[i], l[i-1], l[max(0, i-2)])
        else:
            if h[i] > sar[i]:
                bull = True; sar[i] = ep; ep = h[i]; af = af0
            else:
                if l[i] < ep: ep = l[i]; af = min(af + afs, afm)
                sar[i] = max(sar[i], h[i-1], h[max(0, i-2)])
    return pd.Series(sar, index=df.index)

def _uo(df: pd.DataFrame) -> pd.Series:
    pc  = df["close"].shift()
    bp  = df["close"] - pd.concat([df["low"], pc], axis=1).min(axis=1)
    tr  = pd.concat([df["high"], pc], axis=1).max(axis=1) - \
          pd.concat([df["low"],  pc], axis=1).min(axis=1)
    a7  = bp.rolling(7).sum()  / tr.rolling(7).sum()
    a14 = bp.rolling(14).sum() / tr.rolling(14).sum()
    a28 = bp.rolling(28).sum() / tr.rolling(28).sum()
    return 100 * (4*a7 + 2*a14 + a28) / 7

def _vwap(df: pd.DataFrame) -> pd.Series:
    tp = (df["high"] + df["low"] + df["close"]) / 3
    return (tp * df["volume"]).cumsum() / df["volume"].cumsum().replace(0, float("nan"))

def _mom(s: pd.Series, p: int = 10) -> pd.Series:
    return s - s.shift(p)

def _roc(s: pd.Series, p: int = 12) -> pd.Series:
    return 100 * (s - s.shift(p)) / (s.shift(p) + 1e-9)

def _dpo(s: pd.Series, p: int = 20) -> pd.Series:
    return s - _sma(s, p).shift(p // 2 + 1)

def _trix(s: pd.Series, p: int = 15) -> pd.Series:
    return 100 * _ema(_ema(_ema(s, p), p), p).pct_change()

def _kst(s: pd.Series) -> pd.Series:
    return (_roc(s,10).rolling(10).mean() +
            2*_roc(s,13).rolling(13).mean() +
            3*_roc(s,15).rolling(15).mean() +
            4*_roc(s,20).rolling(20).mean())

def _cho(df: pd.DataFrame) -> pd.Series:
    clv = ((df["close"] - df["low"]) - (df["high"] - df["close"])) / \
          (df["high"] - df["low"] + 1e-9)
    adl = (clv * df["volume"]).cumsum()
    return _ema(adl, 3) - _ema(adl, 10)

def _hma(s: pd.Series, p: int = 20) -> pd.Series:
    return _ema(2 * _ema(s, p//2) - _ema(s, p), int(p**0.5))

def _stoch_rsi(s: pd.Series, p=14) -> pd.Series:
    rsi = _rsi(s, p)
    lo  = rsi.rolling(p).min()
    hi  = rsi.rolling(p).max()
    return (rsi - lo) / (hi - lo + 1e-9)

def _wma(s: pd.Series, p: int) -> pd.Series:
    w = list(range(1, p + 1))
    return s.rolling(p).apply(lambda x: sum(a*b for a, b in zip(x, w)) / sum(w), raw=True)

def _zlema(s: pd.Series, p: int) -> pd.Series:
    lag = (p - 1) // 2
    return _ema(2 * s - s.shift(lag), p)

def _cmf(df: pd.DataFrame, p: int = 20) -> pd.Series:
    clv = ((df["close"] - df["low"]) - (df["high"] - df["close"])) / \
          (df["high"] - df["low"] + 1e-9)
    return (clv * df["volume"]).rolling(p).sum() / df["volume"].rolling(p).sum()

def _elder_ray_bull(df: pd.DataFrame, p=13) -> pd.Series:
    return df["high"] - _ema(df["close"], p)

def _elder_ray_bear(df: pd.DataFrame, p=13) -> pd.Series:
    return df["low"] - _ema(df["close"], p)


# ═══════════════════════════════════════════════
#  SIGNAL ENGINE
# ═══════════════════════════════════════════════

def analyze(df: pd.DataFrame, symbol: str) -> dict:
    c, h, l, v = df["close"], df["high"], df["low"], df["volume"]
    cur = float(c.iloc[-1])

    votes  = []
    detail = {}

    def add(name: str, val, cond: Optional[bool], label: str = None):
        if cond is None:
            sig = "NEUTRAL"
            detail[name] = (val, sig if not label else label)
            return
        sig = "BUY" if cond else "SELL"
        detail[name] = (val, sig if not label else label)
        votes.append(1 if cond else -1)

    # ── 10 Moving Averages ────────────────────
    for p, nm in [(10,"SMA10"),(20,"SMA20"),(50,"SMA50"),(100,"SMA100"),(200,"SMA200")]:
        v_ = float(_sma(c, p).iloc[-1])
        add(nm, v_, cur > v_)

    for p, nm in [(10,"EMA10"),(20,"EMA20"),(50,"EMA50"),(100,"EMA100"),(200,"EMA200")]:
        v_ = float(_ema(c, p).iloc[-1])
        add(nm, v_, cur > v_)

    # ── Oscillators ───────────────────────────
    rsi_val = float(_rsi(c, 14).iloc[-1])
    add("RSI(14)", rsi_val,
        None if 30 <= rsi_val <= 70 else rsi_val < 30)

    kv, dv = _stoch(df)
    kv_, dv_ = float(kv.iloc[-1]), float(dv.iloc[-1])
    add("Stoch %K/%D", (kv_, dv_),
        None if 20 <= kv_ <= 80 else kv_ < 20)

    ml, sl_, hist_ = _macd(c)
    add("MACD", (float(ml.iloc[-1]), float(sl_.iloc[-1])),
        float(ml.iloc[-1]) > float(sl_.iloc[-1]))

    cci_ = float(_cci(df, 20).iloc[-1])
    add("CCI(20)", cci_,
        None if -100 <= cci_ <= 100 else cci_ < -100)

    wr_ = float(_wr(df, 14).iloc[-1])
    add("Williams %R", wr_,
        None if -80 <= wr_ <= -20 else wr_ < -80)

    mfi_ = float(_mfi(df, 14).iloc[-1])
    add("MFI(14)", mfi_,
        None if 20 <= mfi_ <= 80 else mfi_ < 20)

    uo_ = float(_uo(df).iloc[-1])
    add("Ultimate Osc", uo_,
        None if 30 <= uo_ <= 70 else uo_ < 30)

    mom_ = float(_mom(c, 10).iloc[-1])
    add("Momentum(10)", mom_, mom_ > 0)

    roc_ = float(_roc(c, 12).iloc[-1])
    add("ROC(12)", roc_, roc_ > 0)

    dpo_ = float(_dpo(c, 20).iloc[-1])
    add("DPO(20)", dpo_, dpo_ > 0)

    trix_ = float(_trix(c, 15).iloc[-1])
    add("TRIX(15)", trix_, trix_ > 0)

    kst_ = float(_kst(c).iloc[-1])
    add("KST", kst_, kst_ > 0)

    cho_ = float(_cho(df).iloc[-1])
    add("Chaikin Osc", cho_, cho_ > 0)

    srsi_ = float(_stoch_rsi(c, 14).iloc[-1])
    add("Stoch RSI", srsi_,
        None if 0.2 <= srsi_ <= 0.8 else srsi_ < 0.2)

    # ── Trend ─────────────────────────────────
    adx_s, pdi_, mdi_ = _adx(df, 14)
    adx_ = float(adx_s.iloc[-1])
    pdi_v = float(pdi_.iloc[-1]); mdi_v = float(mdi_.iloc[-1])
    trend_lbl = f"{'BUY' if pdi_v > mdi_v else 'SELL'} [{'STRONG' if adx_ > 25 else 'weak'}]"
    add("ADX(14)", adx_, pdi_v > mdi_v, trend_lbl)

    psar_ = float(_psar(df).iloc[-1])
    add("Parabolic SAR", psar_, cur > psar_)

    bb_up, bb_mid, bb_lo = _bb(c, 20)
    bu, bm, bl = float(bb_up.iloc[-1]), float(bb_mid.iloc[-1]), float(bb_lo.iloc[-1])
    bb_cond = None if bl <= cur <= bu else cur < bl
    add("Bollinger Bands", (bu, bm, bl), bb_cond)

    atr_val = float(_atr(df, 14).iloc[-1])
    add("ATR(14)", atr_val, None, "INFO")  # info only

    tenkan, kijun, senA, senB = _ichimoku(df)
    sa, sb = float(senA.iloc[-1]), float(senB.iloc[-1])
    ichi_cond = None if (min(sa,sb) <= cur <= max(sa,sb)) else cur > max(sa,sb)
    add("Ichimoku", None, ichi_cond)

    hma_ = float(_hma(c, 20).iloc[-1])
    add("Hull MA(20)", hma_, cur > hma_)

    wma_ = float(_wma(c, 20).iloc[-1])
    add("WMA(20)", wma_, cur > wma_)

    zlema_ = float(_zlema(c, 21).iloc[-1])
    add("ZLEMA(21)", zlema_, cur > zlema_)

    # ── Volume ────────────────────────────────
    obv_ = _obv(df)
    add("OBV", float(obv_.iloc[-1]), float(obv_.iloc[-1]) > float(obv_.iloc[-5]))

    vwap_ = float(_vwap(df).iloc[-1])
    add("VWAP", vwap_, cur > vwap_)

    cmf_ = float(_cmf(df, 20).iloc[-1])
    add("CMF(20)", cmf_, cmf_ > 0)

    erb_ = float(_elder_ray_bull(df, 13).iloc[-1])
    add("Elder Ray Bull", erb_, erb_ > 0)

    erbe_ = float(_elder_ray_bear(df, 13).iloc[-1])
    add("Elder Ray Bear", erbe_, erbe_ > 0)

    # Volume spike vs 20-bar avg
    vol_avg = float(df["volume"].rolling(20).mean().iloc[-1])
    vol_cur = float(df["volume"].iloc[-1])
    add("Volume Spike", vol_cur, vol_cur > vol_avg)

    # Price vs 50-bar VWAP zone
    vwap50 = float((((df["high"]+df["low"]+df["close"])/3 * df["volume"]).rolling(50).sum()
                    / df["volume"].rolling(50).sum()).iloc[-1])
    add("VWAP(50)", vwap50, cur > vwap50)

    # ── Aggregate ─────────────────────────────
    clean  = [v for v in votes if v != 0]
    buy_n  = sum(1 for v in clean if v > 0)
    sell_n = sum(1 for v in clean if v < 0)
    total  = len(clean)
    pct    = round(buy_n / total * 100) if total else 50

    signal = "BUY" if pct >= 65 else ("SELL" if pct <= 35 else "NEUTRAL")

    if   pct >= 80: strength = "💪 Очень сильный"
    elif pct >= 65: strength = "✅ Сильный"
    elif pct <= 20: strength = "💪 Очень сильный"
    elif pct <= 35: strength = "✅ Сильный"
    else:           strength = "😐 Нейтральный"

    # Entry / target / stop on ATR basis
    if signal == "BUY":
        entry  = cur
        target = round(cur + 2.5 * atr_val, 6)
        stop   = round(cur - 1.0 * atr_val, 6)
    elif signal == "SELL":
        entry  = cur
        target = round(cur - 2.5 * atr_val, 6)
        stop   = round(cur + 1.0 * atr_val, 6)
    else:
        entry = target = stop = None

    rr = round(abs(target - entry) / abs(stop - entry), 2) \
         if (entry and stop and entry != stop) else None

    return {
        "symbol":    symbol,
        "price":     cur,
        "signal":    signal,
        "pct":       pct,
        "buy_n":     buy_n,
        "sell_n":    sell_n,
        "total":     total,
        "strength":  strength,
        "entry":     entry,
        "target":    target,
        "stop":      stop,
        "rr":        rr,
        "atr":       atr_val,
        "rsi":       rsi_val,
        "adx":       adx_,
        "support":   round(float(l.tail(20).min()), 6),
        "resist":    round(float(h.tail(20).max()), 6),
        "bb_up":     round(bu, 6),
        "bb_lo":     round(bl, 6),
        "detail":    detail,
    }


# ═══════════════════════════════════════════════
#  TEXT BUILDERS
# ═══════════════════════════════════════════════

def fmt(val, dec=4):
    if val is None: return "N/A"
    return f"${val:,.{dec}f}"

def build_signal_text(a: dict, interval: str = "15m") -> str:
    sig   = a["signal"]
    emoji = "🟢 LONG" if sig == "BUY" else ("🔴 SHORT" if sig == "SELL" else "🟡 НЕЙТРАЛЬНО")
    label = PAIRS.get(a["symbol"], a["symbol"])
    ts    = datetime.now().strftime("%d.%m.%Y %H:%M")
    filled = round(a["pct"] / 10)
    bar   = "█" * filled + "░" * (10 - filled)

    lines = [
        f"╔{'═'*30}╗",
        f"  📊 <b>{label}</b>",
        f"  ⏱ TF: <b>{interval}</b>   🕒 {ts}",
        f"╚{'═'*30}╝",
        f"",
        f"🎯 Сигнал: <b>{emoji}</b>",
        f"💪 Сила:   {a['strength']}",
        f"",
        f"Голоса:  ✅ {a['buy_n']}  /  ❌ {a['sell_n']}  /  🔢 {a['total']}",
        f"[{bar}] <b>{a['pct']}%</b> за BUY",
        f"",
        f"💵 Цена:  <b>{fmt(a['price'])}</b>",
    ]

    if a["entry"] is not None:
        lines += [
            f"",
            f"📌 <b>Сделка:</b>",
            f"  Вход:      <b>{fmt(a['entry'])}</b>",
            f"  Цель:      <b>{fmt(a['target'])}</b>",
            f"  Стоп:      <b>{fmt(a['stop'])}</b>",
            f"  R/R:       <b>{a['rr']}:1</b>",
        ]

    lines += [
        f"",
        f"📉 <b>Уровни:</b>",
        f"  Поддержка:     {fmt(a['support'])}",
        f"  Сопротивление: {fmt(a['resist'])}",
        f"  BB верх:       {fmt(a['bb_up'])}",
        f"  BB низ:        {fmt(a['bb_lo'])}",
        f"",
        f"🔬 <b>Ключевые метрики:</b>",
        f"  RSI(14):   {a['rsi']:.1f}  "
        f"{'🔴 перекупл.' if a['rsi']>70 else ('🟢 перепродан' if a['rsi']<30 else '⚪ норма')}",
        f"  ADX(14):   {a['adx']:.1f}  "
        f"{'💪 тренд сильный' if a['adx']>25 else '😐 слабый тренд'}",
        f"  ATR(14):   {fmt(a['atr'])}",
        f"",
        f"⚠️ <i>Не финансовый совет. DYOR.</i>",
    ]
    return "\n".join(lines)


def build_price_text(symbol: str, price: Optional[float]) -> str:
    ts = datetime.now().strftime("%H:%M:%S")
    return (
        f"{PAIRS[symbol]}\n"
        f"━━━━━━━━━━━━━━━━\n"
        f"💵 Цена:  <b>{fmt(price)}</b>\n"
        f"🕒 {ts}\n"
        f"🔄 обновление каждые {UPDATE_INTERVAL} сек"
    )


def build_detail_text(a: dict, interval: str) -> str:
    label = PAIRS.get(a["symbol"], a["symbol"])
    lines = [f"📋 <b>40 индикаторов — {label} [{interval}]</b>\n"]
    for name, (val, sig) in a["detail"].items():
        icon = "🟢" if "BUY" in sig else ("🔴" if "SELL" in sig else "⚪")
        if isinstance(val, tuple):
            vs = " / ".join(f"{x:.4f}" for x in val if x is not None)
        elif val is None:
            vs = "—"
        else:
            vs = f"{val:.4f}" if isinstance(val, float) else str(val)
        lines.append(f"{icon} <b>{name}</b>: {vs}  →  {sig}")
    return "\n".join(lines)


# ═══════════════════════════════════════════════
#  KEYBOARDS
# ═══════════════════════════════════════════════

def main_keyboard() -> InlineKeyboardMarkup:
    rows = [[InlineKeyboardButton(lbl, callback_data=f"select_{sym}")]
            for sym, lbl in PAIRS.items()]
    rows.append([InlineKeyboardButton("📊 Получить сигнал",    callback_data="signal_menu")])
    rows.append([InlineKeyboardButton("🤖 Авто-сигналы",         callback_data="auto_menu")])
    rows.append([InlineKeyboardButton("🔔 Мои алерты",            callback_data="my_alerts")])
    return InlineKeyboardMarkup(rows)


def pair_keyboard(symbol: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("📊 Сигнал 15m", callback_data=f"sig_15m_{symbol}"),
            InlineKeyboardButton("📊 Сигнал 1h",  callback_data=f"sig_1h_{symbol}"),
            InlineKeyboardButton("📊 Сигнал 4h",  callback_data=f"sig_4h_{symbol}"),
        ],
        [InlineKeyboardButton("📋 40 индикаторов 15m", callback_data=f"detail_{symbol}_15m")],
        [
            InlineKeyboardButton("📈 Алерт ↑", callback_data=f"alert_above_{symbol}"),
            InlineKeyboardButton("📉 Алерт ↓", callback_data=f"alert_below_{symbol}"),
        ],
        [
            InlineKeyboardButton("❌ Отписаться", callback_data="unsubscribe"),
            InlineKeyboardButton("« Назад",       callback_data="back_main"),
        ],
    ])


def signal_menu_keyboard() -> InlineKeyboardMarkup:
    rows = []
    for sym, lbl in PAIRS.items():
        icon = lbl.split()[0]
        rows.append([
            InlineKeyboardButton(f"{icon} 15m", callback_data=f"sig_15m_{sym}"),
            InlineKeyboardButton(f"{icon} 1h",  callback_data=f"sig_1h_{sym}"),
            InlineKeyboardButton(f"{icon} 4h",  callback_data=f"sig_4h_{sym}"),
        ])
    rows.append([InlineKeyboardButton("« Назад", callback_data="back_main")])
    return InlineKeyboardMarkup(rows)


def alerts_keyboard(chat_id: int) -> InlineKeyboardMarkup:
    rows = []
    for sym, al_list in alerts.get(chat_id, {}).items():
        for al in al_list:
            arrow = "📈" if al["direction"] == "above" else "📉"
            rows.append([InlineKeyboardButton(
                f"🗑 {arrow} {PAIRS[sym].split()[0]} {al['direction']} {al['price']}",
                callback_data=f"del_alert_{sym}_{al['direction']}_{al['price']}"
            )])
    if not rows:
        rows.append([InlineKeyboardButton("Алертов нет", callback_data="noop")])
    rows.append([InlineKeyboardButton("« Назад", callback_data="back_main")])
    return InlineKeyboardMarkup(rows)


def auto_menu_keyboard(chat_id: int) -> InlineKeyboardMarkup:
    sub = auto_signal_subs.get(chat_id, {})
    symbols = sub.get("symbols", set())
    interval = sub.get("interval", "15m")
    rows = []
    for sym, lbl in PAIRS.items():
        icon = lbl.split()[0]
        active = "✅" if sym in symbols else "⬜"
        rows.append([InlineKeyboardButton(
            f"{active} {icon} {sym}", callback_data=f"autotoggle_{sym}"
        )])
    rows.append([
        InlineKeyboardButton(f"{'✅' if interval=='15m' else '⬜'} 15m", callback_data="autointerval_15m"),
        InlineKeyboardButton(f"{'✅' if interval=='1h'  else '⬜'} 1h",  callback_data="autointerval_1h"),
        InlineKeyboardButton(f"{'✅' if interval=='4h'  else '⬜'} 4h",  callback_data="autointerval_4h"),
    ])
    active_any = len(symbols) > 0
    rows.append([InlineKeyboardButton(
        "🔴 Выключить всё" if active_any else "▶️ Включить выбранные",
        callback_data="autostop" if active_any else "autostart"
    )])
    rows.append([InlineKeyboardButton("« Назад", callback_data="back_main")])
    return InlineKeyboardMarkup(rows)

# ═══════════════════════════════════════════════
#  HANDLERS
# ═══════════════════════════════════════════════

async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "👋 <b>MEXC Smart Trader Bot</b>\n\n"
        "📊 <b>40 технических индикаторов</b>\n"
        "🎯 Сигналы LONG / SHORT\n"
        "📌 Вход / Цель / Стоп / R:R\n"
        "🔔 Ценовые алерты\n"
        "🔄 Цена каждые 10 сек\n\n"
        "📡 <b>Команды:</b>\n"
        "/monitor — мониторинг позиций\n"
        "/positions — открытые позиции\n"
        "/history — последние сделки\n"
        "/stop — отписаться\n\n"
        "Выбери пару ↓",
        parse_mode="HTML",
        reply_markup=main_keyboard(),
    )


async def cmd_stop(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    subscriptions.pop(update.effective_chat.id, None)
    await update.message.reply_text("✅ Отписан.")


async def _send_signal(bot, chat_id: int, symbol: str, interval: str,
                        session: aiohttp.ClientSession,
                        edit_msg_id: int = None, query=None):
    """Fetch klines, analyze, send/edit signal message."""
    df = await fetch_klines(session, symbol, interval)
    if df is None or len(df) < 55:
        text = "❌ Не удалось получить данные для анализа."
        kb   = signal_menu_keyboard()
        if query:
            await query.edit_message_text(text, reply_markup=kb)
        else:
            await bot.send_message(chat_id, text, reply_markup=kb)
        return

    a    = analyze(df, symbol)
    text = build_signal_text(a, interval)
    kb   = InlineKeyboardMarkup([[
        InlineKeyboardButton("📋 Все индикаторы", callback_data=f"detail_{symbol}_{interval}"),
        InlineKeyboardButton("🔄 Обновить",        callback_data=f"sig_{interval}_{symbol}"),
        InlineKeyboardButton("« Меню",             callback_data="signal_menu"),
    ]])
    if query:
        await query.edit_message_text(text, parse_mode="HTML", reply_markup=kb)
    else:
        await bot.send_message(chat_id, text, parse_mode="HTML", reply_markup=kb)


async def on_callback(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q       = update.callback_query
    await q.answer()
    chat_id = q.message.chat_id
    data    = q.data

    if data.startswith("select_"):
        symbol = data[7:]
        price  = price_cache.get(symbol)
        try:
            sent = await q.edit_message_text(
                build_price_text(symbol, price),
                reply_markup=pair_keyboard(symbol), parse_mode="HTML"
            )
        except Exception:
            sent = await ctx.bot.send_message(
                chat_id, build_price_text(symbol, price),
                reply_markup=pair_keyboard(symbol), parse_mode="HTML"
            )
        mid = sent.message_id if hasattr(sent, "message_id") else q.message.message_id
        subscriptions[chat_id] = {"symbol": symbol, "msg_id": mid}

    elif data == "back_main":
        subscriptions.pop(chat_id, None)
        await q.edit_message_text("Выбери пару:", reply_markup=main_keyboard())

    elif data == "unsubscribe":
        subscriptions.pop(chat_id, None)
        await q.edit_message_text("❌ Отписан.\n\nВыбери пару:", reply_markup=main_keyboard())

    elif data == "signal_menu":
        await q.edit_message_text(
            "📊 Выбери пару и таймфрейм:", reply_markup=signal_menu_keyboard()
        )

    elif data.startswith("sig_"):
        # sig_15m_BTCUSDT
        _, interval, symbol = data.split("_", 2)
        # Отправляем новым сообщением чтобы цикл цен не перезатёр сигнал
        await q.answer("⏳ Анализирую...", show_alert=False)
        loading = await ctx.bot.send_message(chat_id, f"⏳ Анализирую {PAIRS.get(symbol, symbol)} [{interval}]...")
        async with aiohttp.ClientSession() as session:
            df = await fetch_klines(session, symbol, interval)
        if df is None or len(df) < 55:
            await loading.edit_text("❌ Не удалось получить данные.", reply_markup=signal_menu_keyboard())
        else:
            a    = analyze(df, symbol)
            text = build_signal_text(a, interval)
            kb   = InlineKeyboardMarkup([[
                InlineKeyboardButton("📋 Все индикаторы", callback_data=f"detail_{symbol}_{interval}"),
                InlineKeyboardButton("🔄 Обновить",        callback_data=f"sig_{interval}_{symbol}"),
                InlineKeyboardButton("« Меню",             callback_data="signal_menu"),
            ]])
            await loading.edit_text(text, parse_mode="HTML", reply_markup=kb)

    elif data.startswith("detail_"):
        # detail_BTCUSDT_15m
        parts    = data.split("_", 2)
        symbol   = parts[1]
        interval = parts[2] if len(parts) > 2 else "15m"
        await q.edit_message_text(f"⏳ Загружаю индикаторы...")
        async with aiohttp.ClientSession() as session:
            df = await fetch_klines(session, symbol, interval)
        if df is not None and len(df) >= 55:
            a    = analyze(df, symbol)
            text = build_detail_text(a, interval)
            back_kb = InlineKeyboardMarkup([[
                InlineKeyboardButton("◀ К сигналу", callback_data=f"sig_{interval}_{symbol}")
            ]])
            if len(text) > 4000:
                chunks = [text[i:i+4000] for i in range(0, len(text), 4000)]
                await q.edit_message_text(chunks[0], parse_mode="HTML")
                for chunk in chunks[1:]:
                    await ctx.bot.send_message(chat_id, chunk, parse_mode="HTML", reply_markup=back_kb)
            else:
                await q.edit_message_text(text, parse_mode="HTML", reply_markup=back_kb)
        else:
            await q.edit_message_text("❌ Нет данных.", reply_markup=signal_menu_keyboard())

    elif data.startswith("alert_above_") or data.startswith("alert_below_"):
        parts     = data.split("_", 2)
        direction = parts[1]
        symbol    = parts[2]
        alert_input_pending[chat_id] = {"symbol": symbol, "direction": direction}
        cur = price_cache.get(symbol)
        hint = f" (текущая: {fmt(cur)})" if cur else ""
        await q.edit_message_text(
            f"Введи цену для алерта <b>{direction}</b>{hint}:\n\n(или /cancel)",
            parse_mode="HTML"
        )

    elif data == "my_alerts":
        await q.edit_message_text("🔔 Активные алерты:", reply_markup=alerts_keyboard(chat_id))

    elif data.startswith("del_alert_"):
        rest      = data[len("del_alert_"):]
        parts     = rest.split("_")
        price_val = float(parts[-1])
        direction = parts[-2]
        symbol    = "_".join(parts[:-2])
        alerts.setdefault(chat_id, {}).setdefault(symbol, [])
        alerts[chat_id][symbol] = [
            a for a in alerts[chat_id][symbol]
            if not (a["direction"] == direction and a["price"] == price_val)
        ]
        await q.edit_message_text("🗑 Удалено.", reply_markup=alerts_keyboard(chat_id))

    elif data == "auto_menu":
        sub = auto_signal_subs.get(chat_id, {})
        symbols = sub.get("symbols", set())
        interval = sub.get("interval", "15m")
        status = f"🤖 Авто-сигналы активны: {', '.join(symbols)}" if symbols else "🤖 Авто-сигналы выключены"
        await q.edit_message_text(
            f"{status}\n\nВыбери пары и таймфрейм:\n(бот будет писать сам когда BUY/SELL)",
            reply_markup=auto_menu_keyboard(chat_id)
        )

    elif data.startswith("autotoggle_"):
        symbol = data[len("autotoggle_"):]
        auto_signal_subs.setdefault(chat_id, {"symbols": set(), "interval": "15m"})
        syms = auto_signal_subs[chat_id]["symbols"]
        if symbol in syms:
            syms.discard(symbol)
        else:
            syms.add(symbol)
        await q.edit_message_text(
            "🤖 Авто-сигналы — настройка:",
            reply_markup=auto_menu_keyboard(chat_id)
        )

    elif data.startswith("autointerval_"):
        interval = data[len("autointerval_"):]
        auto_signal_subs.setdefault(chat_id, {"symbols": set(), "interval": "15m"})
        auto_signal_subs[chat_id]["interval"] = interval
        await q.edit_message_text(
            "🤖 Авто-сигналы — настройка:",
            reply_markup=auto_menu_keyboard(chat_id)
        )

    elif data == "autostart":
        sub = auto_signal_subs.get(chat_id, {})
        if not sub.get("symbols"):
            await q.answer("Сначала выбери хотя бы одну пару!", show_alert=True)
        else:
            await q.edit_message_text(
                f"✅ Авто-сигналы включены!\n"
                f"Пары: {', '.join(sub['symbols'])}\n"
                f"Таймфрейм: {sub.get('interval','15m')}\n\n"
                f"Буду писать сам когда появится BUY или SELL 🤖",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("⚙️ Настройки", callback_data="auto_menu"),
                    InlineKeyboardButton("« Назад", callback_data="back_main"),
                ]])
            )

    elif data == "autostop":
        if chat_id in auto_signal_subs:
            auto_signal_subs[chat_id]["symbols"] = set()
        await q.edit_message_text(
            "🔴 Авто-сигналы выключены.",
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("« Назад", callback_data="back_main")
            ]])
        )

    elif data == "noop":
        pass


async def on_text(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    text    = update.message.text.strip()

    if text == "/cancel":
        alert_input_pending.pop(chat_id, None)
        await update.message.reply_text("❌ Отменено.", reply_markup=main_keyboard())
        return

    pending = alert_input_pending.get(chat_id)
    if not pending:
        await update.message.reply_text("Выбери пару:", reply_markup=main_keyboard())
        return

    try:
        price_val = float(text.replace(",", ".").replace("$", "").replace(" ", ""))
    except ValueError:
        await update.message.reply_text("⚠️ Введи число, например: 95000.5")
        return

    symbol    = pending["symbol"]
    direction = pending["direction"]
    alerts.setdefault(chat_id, {}).setdefault(symbol, [])
    alerts[chat_id][symbol].append({"direction": direction, "price": price_val})
    alert_input_pending.pop(chat_id, None)

    arrow = "📈" if direction == "above" else "📉"
    await update.message.reply_text(
        f"{arrow} Алерт установлен!\n"
        f"Пара: <b>{PAIRS[symbol]}</b>\n"
        f"Уведомлю когда цена <b>{direction}</b> <b>{fmt(price_val)}</b>",
        parse_mode="HTML", reply_markup=main_keyboard(),
    )


# ═══════════════════════════════════════════════
#  BACKGROUND LOOP
# ═══════════════════════════════════════════════

async def auto_signal_loop(app):
    """Checks signals for subscribed users and sends notification on BUY/SELL."""
    # interval in minutes for each TF
    tf_seconds = {"15m": 60, "1h": 180, "4h": 600}
    last_check: Dict[str, float] = {}
    import time
    async with aiohttp.ClientSession() as session:
        while True:
            now = time.time()
            # Collect unique (symbol, interval) combos needed
            needed = set()
            for chat_id, sub in list(auto_signal_subs.items()):
                symbols  = sub.get("symbols", set())
                interval = sub.get("interval", "15m")
                for sym in symbols:
                    needed.add((sym, interval))

            for (sym, interval) in needed:
                key = f"{sym}_{interval}"
                wait = tf_seconds.get(interval, 60)
                if now - last_check.get(key, 0) < wait:
                    continue
                last_check[key] = now

                df = await fetch_klines(session, sym, interval)
                if df is None or len(df) < 55:
                    continue
                a      = analyze(df, sym)
                signal = a["signal"]
                if signal == "NEUTRAL":
                    continue

                # Notify all subscribers watching this pair+interval
                for chat_id, sub in list(auto_signal_subs.items()):
                    if sym not in sub.get("symbols", set()):
                        continue
                    if sub.get("interval") != interval:
                        continue
                    sig_key = f"{chat_id}_{sym}_{interval}"
                    if last_signals.get(sig_key) == signal:
                        continue  # same signal, don't spam
                    last_signals[sig_key] = signal
                    text = build_signal_text(a, interval)
                    kb   = InlineKeyboardMarkup([[
                        InlineKeyboardButton("📋 Все индикаторы", callback_data=f"detail_{sym}_{interval}"),
                        InlineKeyboardButton("🔄 Обновить",        callback_data=f"sig_{interval}_{sym}"),
                    ]])
                    try:
                        await app.bot.send_message(chat_id, text, parse_mode="HTML", reply_markup=kb)
                    except Exception as e:
                        log.warning(f"auto_signal notify: {e}")

            await asyncio.sleep(15)



async def account_monitor_loop(app):
    """Monitors open/closed positions and notifies subscribed users."""
    known_open: dict   = {}   # symbol -> position dict
    known_closed: list = []   # list of recent closed IDs

    async with aiohttp.ClientSession() as session:
        while True:
            if not account_monitor_subs:
                await asyncio.sleep(10)
                continue

            subs = [cid for cid, v in account_monitor_subs.items() if v]
            if not subs:
                await asyncio.sleep(10)
                continue

            # ── Open positions ───────────────────
            positions = await fetch_futures_positions(session)
            if positions is not None:
                current_syms = set()
                for p in positions:
                    sym = p.get("symbol", "")
                    current_syms.add(sym)
                    prev = known_open.get(sym)

                    if prev is None:
                        # New position opened
                        text = (
                            f"📂 <b>Новая позиция открыта!</b>\n\n"
                            f"{fmt_pos_open(p)}"
                        )
                        for cid in subs:
                            try:
                                await app.bot.send_message(cid, text, parse_mode="HTML",
                                                           reply_markup=main_keyboard())
                            except Exception: pass
                        known_open[sym] = p
                    else:
                        # Check PNL change significantly (>5 USDT diff)
                        old_pnl = float(prev.get("unrealisedPNL", 0) or 0)
                        new_pnl = float(p.get("unrealisedPNL", 0) or 0)
                        known_open[sym] = p

                # Detect closed positions
                for sym in list(known_open.keys()):
                    if sym not in current_syms:
                        closed_p = known_open.pop(sym)
                        # Try to get final PNL from history
                        hist = await fetch_futures_history(session, limit=5)
                        final = None
                        if hist:
                            for h in hist:
                                if h.get("symbol") == sym:
                                    final = h
                                    break
                        if final:
                            pnl = float(final.get("realised", 0) or 0)
                            icon = "✅ Тейк профит!" if pnl > 0 else "❌ Стоп сработал!"
                            text = (
                                f"🔔 <b>{icon}</b>\n\n"
                                f"{fmt_pos_closed(final)}"
                            )
                        else:
                            pnl = float(closed_p.get("unrealisedPNL", 0) or 0)
                            icon = "✅ Закрыта в плюс" if pnl > 0 else "❌ Закрыта в минус"
                            sign = "+" if pnl >= 0 else ""
                            sym_clean = sym.replace("_", "")
                            text = (
                                f"🔔 <b>{icon}</b>\n\n"
                                f"<b>{sym_clean}</b>\n"
                                f"PNL: <b>{sign}{pnl:.4f} USDT</b>"
                            )
                        for cid in subs:
                            try:
                                await app.bot.send_message(cid, text, parse_mode="HTML",
                                                           reply_markup=main_keyboard())
                            except Exception: pass

            await asyncio.sleep(8)


async def cmd_positions(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if MEXC_API_KEY == "YOUR_MEXC_API_KEY":
        await update.message.reply_text(
            "⚠️ Вставь MEXC_API_KEY и MEXC_API_SECRET в файл бота!"
        )
        return
    async with aiohttp.ClientSession() as session:
        positions = await fetch_futures_positions(session)
    if positions is None:
        await update.message.reply_text("❌ Ошибка получения позиций. Проверь API ключ.")
        return
    if not positions:
        await update.message.reply_text("📭 Открытых позиций нет.")
        return
    text = "📊 <b>Открытые позиции:</b>\n\n" + "\n\n".join(fmt_pos_open(p) for p in positions)
    await update.message.reply_text(text, parse_mode="HTML", reply_markup=main_keyboard())


async def cmd_history(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if MEXC_API_KEY == "YOUR_MEXC_API_KEY":
        await update.message.reply_text("⚠️ Вставь API ключи в файл бота!")
        return
    async with aiohttp.ClientSession() as session:
        hist = await fetch_futures_history(session, limit=5)
    if not hist:
        await update.message.reply_text("📭 История пустая.")
        return
    lines = ["📋 <b>Последние 5 сделок:</b>\n"]
    for p in hist:
        lines.append(fmt_pos_closed(p))
        lines.append("")
    await update.message.reply_text("\n".join(lines), parse_mode="HTML", reply_markup=main_keyboard())


async def cmd_monitor(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if MEXC_API_KEY == "YOUR_MEXC_API_KEY":
        await update.message.reply_text("⚠️ Вставь API ключи в файл бота!")
        return
    if account_monitor_subs.get(chat_id):
        account_monitor_subs[chat_id] = False
        await update.message.reply_text("🔴 Мониторинг аккаунта <b>выключен</b>.", parse_mode="HTML")
    else:
        account_monitor_subs[chat_id] = True
        await update.message.reply_text(
            "✅ Мониторинг аккаунта <b>включён</b>!\n\n"
            "Буду присылать уведомления:\n"
            "📂 Открытие позиции\n"
            "✅ Тейк профит\n"
            "❌ Стоп сработал\n"
            "🔔 Закрытие позиции\n\n"
            "Чтобы выключить — снова /monitor",
            parse_mode="HTML",
            reply_markup=main_keyboard()
        )

async def price_update_loop(app):
    async with aiohttp.ClientSession() as session:
        while True:
            prices = {}
            for sym in PAIRS:
                prices[sym] = await fetch_price(session, sym)
            price_cache.update(prices)

            # Update subscribed price messages
            for chat_id, sub in list(subscriptions.items()):
                sym   = sub["symbol"]
                mid   = sub["msg_id"]
                price = prices.get(sym)
                try:
                    await app.bot.edit_message_text(
                        chat_id=chat_id, message_id=mid,
                        text=build_price_text(sym, price),
                        reply_markup=pair_keyboard(sym), parse_mode="HTML",
                    )
                except Exception as e:
                    if "not modified" not in str(e).lower():
                        log.debug(f"edit_message {chat_id}: {e}")

            # Fire price alerts
            for chat_id, sym_alerts in list(alerts.items()):
                for sym, al_list in list(sym_alerts.items()):
                    price = prices.get(sym)
                    if price is None: continue
                    still = []
                    for al in al_list:
                        triggered = (
                            (al["direction"] == "above" and price >= al["price"]) or
                            (al["direction"] == "below" and price <= al["price"])
                        )
                        if triggered:
                            arrow = "📈" if al["direction"] == "above" else "📉"
                            try:
                                await app.bot.send_message(
                                    chat_id=chat_id, parse_mode="HTML",
                                    text=(
                                        f"🔔 <b>АЛЕРТ СРАБОТАЛ!</b>\n\n"
                                        f"{arrow} <b>{PAIRS[sym]}</b>\n"
                                        f"Цена: <b>{fmt(price)}</b>\n"
                                        f"Условие: {al['direction']} {fmt(al['price'])}"
                                    ),
                                    reply_markup=main_keyboard(),
                                )
                            except Exception as e:
                                log.warning(f"alert notify: {e}")
                        else:
                            still.append(al)
                    alerts[chat_id][sym] = still

            await asyncio.sleep(UPDATE_INTERVAL)


# ═══════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════

async def post_init(app):
    asyncio.create_task(price_update_loop(app))
    asyncio.create_task(account_monitor_loop(app))


def main():
    if BOT_TOKEN == "YOUR_BOT_TOKEN_HERE":
        print("❌  Вставь токен в BOT_TOKEN!")
        return

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(post_init)
        .build()
    )
    app.add_handler(CommandHandler("start",     cmd_start))
    app.add_handler(CommandHandler("stop",      cmd_stop))
    app.add_handler(CommandHandler("positions", cmd_positions))
    app.add_handler(CommandHandler("history",   cmd_history))
    app.add_handler(CommandHandler("monitor",   cmd_monitor))
    app.add_handler(CallbackQueryHandler(on_callback))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))

    log.info("✅ Smart Trading Bot started.")
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
