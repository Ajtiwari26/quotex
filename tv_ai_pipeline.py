#!/usr/bin/env python3
"""
TradingView AI Sniper v6 — Historical Candle Architecture
==========================================================
Uses TradingView's native OHLC candle data from WebSocket `du` messages.
NO warmup needed — analysis starts instantly from 100-200 historical candles.
Auto-detects active pair and timeframe. Auto-resets on pair/TF change.
"""

import time
import json
import os
import re
import threading
import queue
from collections import deque, Counter
from datetime import datetime
import undetected_chromedriver as uc
from dotenv import load_dotenv
import pandas as pd
import numpy as np
import requests

load_dotenv()

# ============================================================================
# CONFIGURATION
# ============================================================================
GROQ_API_KEY = os.getenv('GROQ_API_KEY', '')
GROQ_API_URL = "https://api.groq.com/openai/v1/chat/completions"

ANALYSIS_INTERVAL = 30            # Run analysis every 30 seconds (stable)
MIN_CONVICTION_FOR_LLM = 65       # Multi-factor score 0-100 to call LLM
MIN_PATTERN_STRENGTH = 80         # Only consider patterns with strength >= 80
MIN_AI_CONFIDENCE = 70            # Only show AI signals with confidence >= 70%
TRADE_COOLDOWN_SECONDS = 60       # Cooldown after a signal
MIN_CANDLES_FOR_ANALYSIS = 10     # Minimum candles needed to start analysis

# ============================================================================
# GLOBAL STATE
# ============================================================================
candle_store = {
    'candles': [],                # List of [ts, O, H, L, C, vol] lists
    'symbol': '',                 # Full EXCHANGE:SYMBOL
    'timeframe': '',              # User's active TF string
    'series_id': '',              # TradingView series session
    'last_du_time': 0,            # Timestamp of last du message
}
live_price = {'price': 0, 'time': 0, 'symbol': ''}
pattern_queue = queue.Queue()
last_signal_time = 0
TARGET_PAIR = ''

stats = {
    'candles_loaded': 0,
    'live_ticks': 0,
    'patterns_detected': 0,
    'patterns_qualified': 0,
    'llm_queries': 0,
    'signals_fired': 0,
    'signals_dropped': 0,
}

# ============================================================================
# GROQ API
# ============================================================================
if GROQ_API_KEY:
    print("✅ Groq API configured (ultra-fast LLM via HTTP)")
else:
    print("⚠️  No GROQ_API_KEY found in .env - LLM analysis disabled")

SYSTEM_PROMPT = """You are an expert trading analyst. You are given the last 20 OHLC candles from TradingView plus technical indicators. Your job is to PREDICT THE NEXT 3 MINUTES.

CRITICAL RULES:
- You see REAL candle data (Open, High, Low, Close, Volume) — analyze the STRUCTURE.
- Identify: Is price trending or ranging? Near support or resistance? RSI overbought/oversold?
- Look for: breakouts, reversals, engulfing patterns, volume spikes, divergences.
- EXPLAIN WHY you think price will move in that direction. What specific evidence?
- If a strong trend is near a key level, predict the reversal or breakout.
- Only signal CALL or PUT when you have clear evidence. Otherwise NEUTRAL.
- Be specific: "Price rejected at 158.50 resistance with bearish engulfing + RSI 72 = likely pullback"

Respond ONLY in this JSON format (no markdown, no extra text):
{"signal": "CALL" or "PUT" or "NEUTRAL", "probability": <int 0-100>, "predicted_high": <float>, "predicted_low": <float>, "direction": "up" or "down" or "sideways", "key_level": "<the most important S/R level and why>", "reasoning": "<2-3 sentence explanation of WHY with specific evidence from candles/indicators>"}"""

def query_groq_api(prompt):
    """Direct HTTP call to Groq API"""
    headers = {
        "Authorization": f"Bearer {GROQ_API_KEY}",
        "Content-Type": "application/json"
    }
    data = {
        "model": "openai/gpt-oss-20b",
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": prompt}
        ],
        "temperature": 0.2,
        "max_tokens": 1024,
        "reasoning_effort": "medium"
    }
    response = requests.post(GROQ_API_URL, headers=headers, json=data, timeout=30)
    response.raise_for_status()
    return response.json()['choices'][0]['message']['content']


# ============================================================================
# JAVASCRIPT: TradingView WebSocket Interceptor
# ============================================================================
JS_INTERCEPTOR = """
(function() {
    if (window.__tv_v2) return 'ALREADY';
    window.__tv_v2 = true;
    window.__tv_buf = [];
    
    var Orig = window.WebSocket;
    var _add = EventTarget.prototype.addEventListener;
    
    function hook(event) {
        if (typeof event.data === 'string') {
            window.__tv_buf.push({ts: Date.now(), data: event.data});
        }
        if (window.__tv_buf.length > 1000) window.__tv_buf = window.__tv_buf.slice(-500);
    }
    
    _add.call = _add.call;
    EventTarget.prototype.addEventListener = function(type, fn, opts) {
        var r = _add.call(this, type, fn, opts);
        if (this instanceof WebSocket && type === 'message' && !this.__h) {
            this.__h = true;
            _add.call(this, 'message', hook);
        }
        return r;
    };
    
    var desc = Object.getOwnPropertyDescriptor(WebSocket.prototype, 'onmessage');
    if (desc) {
        Object.defineProperty(WebSocket.prototype, 'onmessage', {
            get: function() { return this.__om; },
            set: function(fn) {
                this.__om = fn;
                if (!this.__hm) { this.__hm = true; _add.call(this, 'message', hook); }
                if (desc.set) desc.set.call(this, fn);
            },
            configurable: true
        });
    }
    
    window.WebSocket = function(url, protocols) {
        var ws = protocols !== undefined ? new Orig(url, protocols) : new Orig(url);
        _add.call(ws, 'message', hook);
        ws.__h = true;
        return ws;
    };
    window.WebSocket.prototype = Orig.prototype;
    window.WebSocket.CONNECTING = Orig.CONNECTING;
    window.WebSocket.OPEN = Orig.OPEN;
    window.WebSocket.CLOSING = Orig.CLOSING;
    window.WebSocket.CLOSED = Orig.CLOSED;
    return 'OK';
})();
"""


# ============================================================================
# TRADINGVIEW MESSAGE PARSING
# ============================================================================
def parse_tv_frames(payload):
    """Parse TradingView ~m~[len]~m~ framing into JSON objects."""
    messages = []
    while payload:
        match = re.match(r'~m~(\d+)~m~', payload)
        if not match:
            break
        length = int(match.group(1))
        prefix_len = len(match.group(0))
        body = payload[prefix_len : prefix_len + length]
        try:
            messages.append(json.loads(body))
        except json.JSONDecodeError:
            pass  # heartbeats, non-JSON
        payload = payload[prefix_len + length:]
    return messages


def process_ws_data(driver):
    """Pull all buffered WebSocket frames and process them."""
    global TARGET_PAIR
    
    new_candles = 0
    new_ticks = 0
    
    # Source 1: JS interceptor buffer
    try:
        raw = driver.execute_script(
            "var b=window.__tv_buf||[];window.__tv_buf=[];return JSON.stringify(b);"
        )
        if raw and raw != '[]':
            for item in json.loads(raw):
                payload = item.get('data', '')
                for msg in parse_tv_frames(payload):
                    c, t = _process_message(msg)
                    new_candles += c
                    new_ticks += t
    except Exception:
        pass
    
    # Source 2: Chrome performance logs (catches pre-injection traffic)
    try:
        for log in driver.get_log('performance'):
            msg_data = json.loads(log['message'])
            if msg_data.get('message', {}).get('method') == 'Network.webSocketFrameReceived':
                payload = msg_data['message']['params'].get('response', {}).get('payloadData', '')
                if payload:
                    for msg in parse_tv_frames(payload):
                        c, t = _process_message(msg)
                        new_candles += c
                        new_ticks += t
    except Exception:
        pass
    
    return new_candles, new_ticks


# Track message types for debugging
_msg_type_counts = {}

def _process_message(msg):
    """Process a single TradingView message. Returns (candles_added, ticks_added)."""
    if not isinstance(msg, dict):
        return 0, 0
    
    m_type = msg.get('m', '')
    if not m_type:
        return 0, 0
    
    # Count message types for debug
    _msg_type_counts[m_type] = _msg_type_counts.get(m_type, 0) + 1
    
    # ── DU: Data Update — contains OHLC candle arrays ──
    if m_type == 'du':
        return _handle_du(msg), 0
    
    # ── QSD: Quote Session Data — real-time ticks ──
    if m_type == 'qsd':
        return 0, _handle_qsd(msg)
    
    # ── TIMESCALE_UPDATE: may contain candle data too ──
    if m_type == 'timescale_update':
        return _handle_timescale_update(msg), 0
    
    # ── SYMBOL_RESOLVED: Full symbol metadata ──
    if m_type == 'symbol_resolved':
        _handle_symbol_resolved(msg)
    
    return 0, 0


def _handle_du(msg):
    """Parse Data Update message for OHLC candle data.
    
    TradingView `du` format varies, but common patterns are:
    {"m":"du","p":["session", {"key": {"s": [{"i":N, "v":[ts,O,H,L,C,vol]}], "t":"symbol"}}]}
    {"m":"du","p":["session", {"key": {"st":[{"i":N, "v":[ts,O,H,L,C,vol]}]}}]}
    """
    p = msg.get('p', [])
    if len(p) < 2 or not isinstance(p[1], dict):
        return 0
    
    candles_added = 0
    
    for series_key, series_data in p[1].items():
        if not isinstance(series_data, dict):
            continue
        
        # Try multiple keys where candle arrays might live
        candle_arrays = []
        for data_key in ['s', 'st', 'series']:
            arr = series_data.get(data_key, [])
            if isinstance(arr, list) and len(arr) > 0:
                candle_arrays.extend(arr)
        
        # Also check if series_data itself contains 'v' arrays at top level (nested dicts)
        if not candle_arrays:
            for k, v in series_data.items():
                if isinstance(v, list):
                    candle_arrays.extend(v)
        
        for entry in candle_arrays:
            if not isinstance(entry, dict):
                continue
            v = entry.get('v', [])
            
            # OHLC candles: [ts, O, H, L, C] or [ts, O, H, L, C, vol]
            if isinstance(v, list) and len(v) >= 5:
                try:
                    ts = float(v[0])
                    o, h, l, c = float(v[1]), float(v[2]), float(v[3]), float(v[4])
                    vol = float(v[5]) if len(v) > 5 else 0
                    
                    if ts > 1_000_000_000 and h >= l:
                        existing = {cd[0] for cd in candle_store['candles']}
                        if ts not in existing:
                            candle_store['candles'].append([ts, o, h, l, c, vol])
                            candles_added += 1
                except (ValueError, TypeError):
                    continue
    
    if candles_added > 0:
        candle_store['candles'].sort(key=lambda x: x[0])
        candle_store['last_du_time'] = time.time()
        if len(candle_store['candles']) > 500:
            candle_store['candles'] = candle_store['candles'][-500:]
        stats['candles_loaded'] += candles_added
    
    return candles_added


def _handle_timescale_update(msg):
    """Parse timescale_update messages — may contain candle data from initial load."""
    p = msg.get('p', [])
    if len(p) < 2 or not isinstance(p[1], dict):
        return 0
    
    candles_added = 0
    
    for key, data in p[1].items():
        if not isinstance(data, dict):
            continue
        
        # timescale_update sometimes has 's' array with candle data
        for arr_key in ['s', 'st']:
            arr = data.get(arr_key, [])
            if not isinstance(arr, list):
                continue
            
            for entry in arr:
                if not isinstance(entry, dict):
                    continue
                v = entry.get('v', [])
                if isinstance(v, list) and len(v) >= 5:
                    try:
                        ts = float(v[0])
                        o, h, l, c = float(v[1]), float(v[2]), float(v[3]), float(v[4])
                        vol = float(v[5]) if len(v) > 5 else 0
                        
                        if ts > 1_000_000_000 and h >= l:
                            existing = {cd[0] for cd in candle_store['candles']}
                            if ts not in existing:
                                candle_store['candles'].append([ts, o, h, l, c, vol])
                                candles_added += 1
                    except (ValueError, TypeError):
                        continue
    
    if candles_added > 0:
        candle_store['candles'].sort(key=lambda x: x[0])
        candle_store['last_du_time'] = time.time()
        if len(candle_store['candles']) > 500:
            candle_store['candles'] = candle_store['candles'][-500:]
        stats['candles_loaded'] += candles_added
    
    return candles_added


def _handle_qsd(msg):
    """Parse Quote Session Data for real-time price ticks."""
    p = msg.get('p', [])
    if len(p) < 2 or not isinstance(p[1], dict):
        return 0
    
    quote = p[1]
    pair = quote.get('n', '')
    v = quote.get('v', {})
    
    if 'lp' in v and pair:
        # Only track ticks for our target pair
        if TARGET_PAIR and TARGET_PAIR.upper() not in pair.upper():
            return 0
        
        live_price['price'] = float(v['lp'])
        live_price['time'] = time.time()
        live_price['symbol'] = pair
        stats['live_ticks'] += 1
        return 1
    
    return 0


def _handle_symbol_resolved(msg):
    """Extract full symbol info when TradingView resolves a symbol."""
    p = msg.get('p', [])
    if len(p) >= 3 and isinstance(p[2], dict):
        meta = p[2]
        name = meta.get('full_name', meta.get('name', ''))
        exchange = meta.get('exchange', meta.get('listed_exchange', ''))
        if name and exchange:
            full = f"{exchange}:{name}".upper()
            if candle_store['symbol'] != full:
                candle_store['symbol'] = full


# ============================================================================
# ACTIVE PAIR / TIMEFRAME DETECTION
# ============================================================================
def detect_active_pair(driver):
    """Auto-detect the active chart symbol from TradingView's page title.
    
    TradingView title formats:
     - '53,427.05 BANKNIFTY Chart — TradingView'
     - '1.13456 · EURUSD Chart — TradingView'
     - 'AAPL Chart — TradingView'
     - '158.370 − USDJPY — TradingView'
    """
    # Strategy 1: Page title (most reliable — ALWAYS updates on pair switch)
    try:
        title = driver.title or ''
        if title:
            # Remove everything after '—' (TradingView branding)
            if '\u2014' in title:
                title = title.split('\u2014')[0]
            elif ' - ' in title:
                title = title.split(' - ')[0]
            
            # Remove 'Chart' suffix
            title = title.replace('Chart', '').strip()
            
            # Try to find the symbol from the remaining text
            # Common formats: '53427.05 BANKNIFTY', '1.13 · EURUSD', 'AAPL'
            # Split by common separators
            parts = re.split(r'[·\u2212\u2013\s]+', title)
            
            # Find the part that looks like a symbol (contains letters, not a number/percentage)
            for part in reversed(parts):
                part = part.strip()
                if not part:
                    continue
                # Skip pure numbers (prices like '53427.05')
                if re.match(r'^[+\-]?[\d.,]+%?$', part):
                    continue
                # Skip very short parts
                if len(part) < 2:
                    continue
                # Must contain at least one letter to be a symbol
                if not re.search(r'[A-Za-z]', part):
                    continue
                # This is likely the symbol
                return part.upper()
    except Exception:
        pass
    
    # Strategy 2: JS DOM query with broader selectors
    try:
        symbol = driver.execute_script("""
            // Try the header toolbar symbol element
            var els = document.querySelectorAll('div[class*="title"] div[class*="text"]');
            for (var i = 0; i < els.length; i++) {
                var t = els[i].textContent.trim();
                if (t && t.length > 1 && t.length < 25 && !/^[0-9.,]+$/.test(t)) return t;
            }
            // Try activeChart API
            try {
                if (window.TradingView && window.TradingView.activeChart) {
                    return window.TradingView.activeChart().symbol();
                }
            } catch(e) {}
            return null;
        """)
        if symbol and len(symbol) > 1:
            return symbol.strip().upper()
    except Exception:
        pass
    
    # Strategy 3: From candle_store (set by symbol_resolved)
    if candle_store['symbol']:
        return candle_store['symbol']
    
    return None


# ============================================================================
# TECHNICAL INDICATORS (computed from real candles)
# ============================================================================
def compute_rsi(closes, period=14):
    """RSI from close prices. Returns 0-100."""
    if len(closes) < period + 1:
        return 50.0
    deltas = np.diff(closes)
    gains = np.where(deltas > 0, deltas, 0)
    losses = np.where(deltas < 0, -deltas, 0)
    avg_gain = np.mean(gains[-period:])
    avg_loss = np.mean(losses[-period:])
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return round(100 - (100 / (1 + rs)), 1)


def compute_ema(prices, period):
    """Exponential Moving Average."""
    if len(prices) < period:
        return prices[-1] if len(prices) > 0 else 0
    multiplier = 2 / (period + 1)
    ema = prices[0]
    for p in prices[1:]:
        ema = (p - ema) * multiplier + ema
    return ema


def find_support_resistance(candle_df, lookback=20):
    """Find S/R from candle highs/lows."""
    if candle_df is None or len(candle_df) < 5:
        return {'support': 0, 'resistance': 0, 'near_support': False, 'near_resistance': False}
    
    recent = candle_df.tail(min(lookback, len(candle_df)))
    highs = recent['high'].values
    lows = recent['low'].values
    current = recent['close'].iloc[-1]
    
    resistance = np.max(highs)
    support = np.min(lows)
    price_range = resistance - support
    
    if price_range == 0:
        return {'support': support, 'resistance': resistance, 'near_support': False, 'near_resistance': False}
    
    threshold = price_range * 0.15
    return {
        'support': round(support, 5),
        'resistance': round(resistance, 5),
        'near_support': (current - support) < threshold,
        'near_resistance': (resistance - current) < threshold,
        'pct_from_support': round(((current - support) / price_range) * 100, 1),
        'pct_from_resistance': round(((resistance - current) / price_range) * 100, 1),
    }


# ============================================================================
# PATTERN DETECTION (from real candles)
# ============================================================================
def detect_patterns(candle_df, timeframe_name):
    """Detect candlestick patterns from candle DataFrame."""
    if candle_df is None or len(candle_df) < 5:
        return {}
    
    detected = {}
    c1, c2, c3 = candle_df.iloc[-3], candle_df.iloc[-2], candle_df.iloc[-1]
    
    body = abs(c3['close'] - c3['open'])
    lower_shadow = min(c3['open'], c3['close']) - c3['low']
    upper_shadow = c3['high'] - max(c3['open'], c3['close'])
    
    if (c2['close'] < c2['open'] and c3['close'] > c3['open'] and
        c3['open'] < c2['close'] and c3['close'] > c2['open']):
        detected['Bullish Engulfing'] = {'signal': 'CALL', 'strength': 100, 'timeframe': timeframe_name}
    
    if (c2['close'] > c2['open'] and c3['close'] < c3['open'] and
        c3['open'] > c2['close'] and c3['close'] < c2['open']):
        detected['Bearish Engulfing'] = {'signal': 'PUT', 'strength': 100, 'timeframe': timeframe_name}
    
    if body > 0 and lower_shadow > body * 2 and upper_shadow < body * 0.3:
        detected['Hammer'] = {'signal': 'CALL', 'strength': 85, 'timeframe': timeframe_name}
    
    if body > 0 and lower_shadow > body * 2 and upper_shadow < body * 0.3 and c3['close'] < c3['open']:
        detected['Hanging Man'] = {'signal': 'PUT', 'strength': 85, 'timeframe': timeframe_name}
    
    if body > 0 and upper_shadow > body * 2 and lower_shadow < body * 0.3 and c3['close'] < c3['open']:
        detected['Shooting Star'] = {'signal': 'PUT', 'strength': 85, 'timeframe': timeframe_name}
    
    if (c1['close'] < c1['open'] and abs(c2['close'] - c2['open']) < body * 0.3 and
        c3['close'] > c3['open'] and c3['close'] > (c1['open'] + c1['close']) / 2):
        detected['Morning Star'] = {'signal': 'CALL', 'strength': 92, 'timeframe': timeframe_name}
    
    if (c1['close'] > c1['open'] and abs(c2['close'] - c2['open']) < body * 0.3 and
        c3['close'] < c3['open'] and c3['close'] < (c1['open'] + c1['close']) / 2):
        detected['Evening Star'] = {'signal': 'PUT', 'strength': 92, 'timeframe': timeframe_name}
    
    if (c1['close'] > c1['open'] and c2['close'] > c2['open'] and c3['close'] > c3['open'] and
        c2['close'] > c1['close'] and c3['close'] > c2['close']):
        detected['Three White Soldiers'] = {'signal': 'CALL', 'strength': 95, 'timeframe': timeframe_name}
    
    if (c1['close'] < c1['open'] and c2['close'] < c2['open'] and c3['close'] < c3['open'] and
        c2['close'] < c1['close'] and c3['close'] < c2['close']):
        detected['Three Black Crows'] = {'signal': 'PUT', 'strength': 95, 'timeframe': timeframe_name}
    
    if body > 0 and body < (c3['high'] - c3['low']) * 0.1:
        detected['Doji'] = {'signal': 'NEUTRAL', 'strength': 50, 'timeframe': timeframe_name}
    
    return detected


def analyze_trend(candle_df, lookback=10):
    """Analyze trend direction and strength."""
    if candle_df is None or len(candle_df) < lookback:
        lookback = len(candle_df) if candle_df is not None else 0
    if lookback < 3:
        return "unknown", 0
    
    recent = candle_df.tail(lookback)
    price_change = recent['close'].iloc[-1] - recent['close'].iloc[0]
    pct_change = (price_change / recent['close'].iloc[0]) * 100 if recent['close'].iloc[0] > 0 else 0
    
    bullish = sum(1 for i in range(len(recent)) if recent.iloc[i]['close'] > recent.iloc[i]['open'])
    bearish = len(recent) - bullish
    
    if recent['close'].is_monotonic_increasing:
        return "strong_uptrend", round(pct_change, 4)
    elif recent['close'].is_monotonic_decreasing:
        return "strong_downtrend", round(pct_change, 4)
    elif bullish >= lookback * 0.7:
        return "uptrend", round(pct_change, 4)
    elif bearish >= lookback * 0.7:
        return "downtrend", round(pct_change, 4)
    else:
        return "sideways", round(pct_change, 4)


def compute_conviction_score(best_pattern, trend_info, sr_levels, rsi, all_patterns):
    """Multi-factor conviction scoring (0-100)."""
    score = 0
    reasons = []
    pname, pinfo = best_pattern
    signal = pinfo['signal']
    
    # Pattern strength (0-30)
    ps = min(30, int(pinfo['strength'] * 0.30))
    score += ps
    reasons.append(f"Pattern({ps}/30)")
    
    # Trend alignment (0-25)
    ts = 0
    trend, pct = trend_info
    if signal == 'CALL':
        if 'uptrend' in trend: ts = 20 if 'strong' in trend else 12
        elif 'downtrend' in trend: ts = 0
        else: ts = 5
    elif signal == 'PUT':
        if 'downtrend' in trend: ts = 20 if 'strong' in trend else 12
        elif 'uptrend' in trend: ts = 0
        else: ts = 5
    ts = min(25, ts)
    score += ts
    reasons.append(f"Trend({ts}/25)")
    
    # Support/Resistance (0-20)
    sr = 0
    if signal == 'CALL' and sr_levels.get('near_support'):
        sr = 20
        reasons.append("S/R(20/20 near support)")
    elif signal == 'PUT' and sr_levels.get('near_resistance'):
        sr = 20
        reasons.append("S/R(20/20 near resistance)")
    elif signal == 'CALL' and sr_levels.get('near_resistance'):
        sr = 0
        reasons.append("S/R(0/20 CALL near resistance ⚠️)")
    elif signal == 'PUT' and sr_levels.get('near_support'):
        sr = 0
        reasons.append("S/R(0/20 PUT near support ⚠️)")
    else:
        sr = 10
        reasons.append("S/R(10/20 neutral)")
    score += sr
    
    # RSI confirmation (0-15)
    rs = 0
    if signal == 'CALL':
        if rsi < 30: rs = 15; reasons.append(f"RSI(15/15 oversold {rsi})")
        elif rsi < 45: rs = 10; reasons.append(f"RSI(10/15 low {rsi})")
        elif rsi > 70: rs = 0; reasons.append(f"RSI(0/15 overbought {rsi} ⚠️)")
        else: rs = 5; reasons.append(f"RSI(5/15 neutral {rsi})")
    elif signal == 'PUT':
        if rsi > 70: rs = 15; reasons.append(f"RSI(15/15 overbought {rsi})")
        elif rsi > 55: rs = 10; reasons.append(f"RSI(10/15 high {rsi})")
        elif rsi < 30: rs = 0; reasons.append(f"RSI(0/15 oversold {rsi} ⚠️)")
        else: rs = 5; reasons.append(f"RSI(5/15 neutral {rsi})")
    score += rs
    
    # Multi-pattern agreement (0-10)
    aligned = sum(1 for p in all_patterns.values() if p['signal'] == signal)
    conflicting = sum(1 for p in all_patterns.values() if p['signal'] not in ('NEUTRAL', signal))
    if aligned >= 3 and conflicting == 0: mt = 10
    elif aligned >= 2 and conflicting == 0: mt = 7
    elif conflicting > aligned: mt = 0
    else: mt = 3
    score += mt
    reasons.append(f"MTF({mt}/10 {aligned}agree/{conflicting}conflict)")
    
    return score, reasons


# ============================================================================
# ANALYSIS THREAD
# ============================================================================
def analysis_worker():
    """Background thread: analyze candle data periodically."""
    global last_signal_time
    
    print("🧠 Analysis engine started (candle-based, no warmup)")
    
    while True:
        time.sleep(ANALYSIS_INTERVAL)
        
        n_candles = len(candle_store['candles'])
        if n_candles < MIN_CANDLES_FOR_ANALYSIS:
            continue
        
        try:
            # Build DataFrame from candle store
            df = pd.DataFrame(
                candle_store['candles'],
                columns=['timestamp', 'open', 'high', 'low', 'close', 'volume']
            )
            
            current_price = live_price['price'] if live_price['price'] > 0 else df['close'].iloc[-1]
            symbol = TARGET_PAIR or candle_store['symbol'] or live_price['symbol'] or 'CHART'
            closes = df['close'].values
            
            # ── COMPUTE INDICATORS ──
            rsi = compute_rsi(closes, period=14)
            ema9 = compute_ema(closes, 9)
            ema21 = compute_ema(closes, 21)
            ema_trend = 'bullish' if ema9 > ema21 else 'bearish'
            sr_levels = find_support_resistance(df)
            
            # ── DETECT PATTERNS ──
            tf_name = candle_store.get('timeframe', 'chart')
            patterns = detect_patterns(df, tf_name)
            trend, pct_change = analyze_trend(df, lookback=10)
            
            # Volume analysis
            if len(df) > 5:
                vol_avg = df['volume'].tail(20).mean()
                vol_current = df['volume'].iloc[-1]
                vol_spike = vol_current > vol_avg * 1.5 if vol_avg > 0 else False
            else:
                vol_spike = False
            
            stats['patterns_detected'] += len(patterns)
            
            # ── DETERMINE OVERALL SCENE ──
            now = datetime.now().strftime('%H:%M:%S')
            last_candle_time = datetime.fromtimestamp(df['timestamp'].iloc[-1]).strftime('%H:%M:%S')
            
            scene_bull = (1 if 'uptrend' in trend else 0) + (1 if ema_trend == 'bullish' else 0) + (1 if rsi < 40 else 0)
            scene_bear = (1 if 'downtrend' in trend else 0) + (1 if ema_trend == 'bearish' else 0) + (1 if rsi > 60 else 0)
            if scene_bull > scene_bear + 1:
                scene = "🟢 BULLISH"
            elif scene_bear > scene_bull + 1:
                scene = "🔴 BEARISH"
            else:
                scene = "🟡 MIXED"
            
            # ── ALWAYS PRINT MARKET OVERVIEW ──
            pattern_names = ', '.join(patterns.keys()) if patterns else '—'
            sr = sr_levels
            print(f"\n{'─'*60}")
            print(f"📊 [{now}] {symbol} @ {current_price:.5f} | {scene}")
            print(f"   Trend: {trend} ({pct_change:+.4f}%) | RSI: {rsi} | EMA: {ema_trend}")
            print(f"   S/R: {sr.get('support','?')} — {sr.get('resistance','?')} | {'📈 VOL SPIKE!' if vol_spike else 'Vol: normal'}")
            print(f"   Candles: {n_candles} | Last: {last_candle_time} | Patterns: {pattern_names}")
            
            # ── BUILD SIGNAL from patterns + indicators ──
            signal_type = None   # 'CALL' or 'PUT' or None
            signal_source = ''
            signal_strength = 0
            
            # Check 1: Candlestick pattern found
            best_pattern = None
            for pname, pinfo in patterns.items():
                if pinfo['strength'] > signal_strength and pinfo['signal'] != 'NEUTRAL':
                    signal_strength = pinfo['strength']
                    best_pattern = (pname, pinfo)
                    signal_type = pinfo['signal']
                    signal_source = f"Pattern: {pname}"
            
            # Check 2: RSI extreme zones (strong indicator signal)
            if rsi <= 25:
                if signal_type is None or signal_type == 'CALL':
                    signal_type = 'CALL'
                    signal_source = f"RSI oversold ({rsi})"
                    signal_strength = max(signal_strength, 85)
                    print(f"   ⚡ RSI OVERSOLD at {rsi} — reversal likely!")
            elif rsi >= 75:
                if signal_type is None or signal_type == 'PUT':
                    signal_type = 'PUT'
                    signal_source = f"RSI overbought ({rsi})"
                    signal_strength = max(signal_strength, 85)
                    print(f"   ⚡ RSI OVERBOUGHT at {rsi} — pullback likely!")
            
            # Check 3: EMA crossover (check if it just happened)
            if len(closes) > 22:
                prev_ema9 = compute_ema(closes[:-1], 9)
                prev_ema21 = compute_ema(closes[:-1], 21)
                if prev_ema9 <= prev_ema21 and ema9 > ema21:
                    signal_type = signal_type or 'CALL'
                    signal_source = signal_source or "EMA(9) crossed above EMA(21)"
                    signal_strength = max(signal_strength, 80)
                    print(f"   ⚡ EMA BULLISH CROSSOVER! EMA9 crossed above EMA21")
                elif prev_ema9 >= prev_ema21 and ema9 < ema21:
                    signal_type = signal_type or 'PUT'
                    signal_source = signal_source or "EMA(9) crossed below EMA(21)"
                    signal_strength = max(signal_strength, 80)
                    print(f"   ⚡ EMA BEARISH CROSSOVER! EMA9 crossed below EMA21")
            
            # Check 4: Price at S/R levels
            if sr.get('near_support') and 'uptrend' not in trend:
                print(f"   ⚡ Price near SUPPORT {sr['support']} — possible bounce")
                if signal_type is None:
                    signal_type = 'CALL'
                    signal_source = f"At support {sr['support']}"
                    signal_strength = max(signal_strength, 70)
            elif sr.get('near_resistance') and 'downtrend' not in trend:
                print(f"   ⚡ Price near RESISTANCE {sr['resistance']} — possible rejection")
                if signal_type is None:
                    signal_type = 'PUT'
                    signal_source = f"At resistance {sr['resistance']}"
                    signal_strength = max(signal_strength, 70)
            
            # ── COMPUTE CONVICTION ──
            if signal_type and signal_strength >= 70:
                # Build a pseudo-pattern for conviction scoring
                if best_pattern is None:
                    best_pattern = (signal_source, {'signal': signal_type, 'strength': signal_strength, 'timeframe': tf_name})
                
                conviction, score_reasons = compute_conviction_score(
                    best_pattern, (trend, pct_change), sr_levels, rsi, patterns or {signal_source: best_pattern[1]}
                )
                
                stats['patterns_qualified'] += 1
                print(f"   🎯 Signal: {signal_type} | Source: {signal_source} | Conviction: {conviction}/100")
                print(f"   Score: {' + '.join(score_reasons)}")
                
                # ── COOLDOWN CHECK ──
                if time.time() - last_signal_time < TRADE_COOLDOWN_SECONDS:
                    remaining = int(TRADE_COOLDOWN_SECONDS - (time.time() - last_signal_time))
                    print(f"   ⏸️  Cooldown: {remaining}s remaining")
                    print(f"{'─'*60}")
                    continue
                
                # ── CONVICTION GATE ──
                if conviction < MIN_CONVICTION_FOR_LLM:
                    print(f"   ⏸️  Score {conviction} < {MIN_CONVICTION_FOR_LLM} threshold — holding")
                    print(f"{'─'*60}")
                    continue
                
                # ── SEND TO GROQ ──
                print(f"   🤖 Sending to Groq for AI prediction...")
                
                # Build candle table for LLM (last 20 candles)
                recent = df.tail(20)
                candle_table = "Timestamp | Open | High | Low | Close | Volume\n"
                for _, row in recent.iterrows():
                    ts_str = datetime.fromtimestamp(row['timestamp']).strftime('%H:%M')
                    candle_table += f"{ts_str} | {row['open']:.5f} | {row['high']:.5f} | {row['low']:.5f} | {row['close']:.5f} | {int(row['volume'])}\n"
                
                pname, pinfo = best_pattern
                prompt = f"""PREDICT THE NEXT 3 MINUTES for {symbol}:

CURRENT PRICE: {current_price:.5f}
TIMEFRAME: {tf_name}
CANDLES AVAILABLE: {n_candles}

LAST 20 CANDLES (OHLCV):
{candle_table}

INDICATORS:
  RSI(14): {rsi}
  EMA(9): {ema9:.5f} | EMA(21): {ema21:.5f} → {ema_trend}
  Support: {sr.get('support', '?')} | Resistance: {sr.get('resistance', '?')}
  Near Support: {sr.get('near_support', False)} | Near Resistance: {sr.get('near_resistance', False)}
  Trend (last 10 candles): {trend} ({pct_change:+.4f}%)
  Volume spike: {'YES' if vol_spike else 'No'}

SIGNAL: {signal_source} → {signal_type} (strength: {signal_strength})
CONVICTION SCORE: {conviction}/100 ({', '.join(score_reasons)})

Analyze the candle structure. Is this a genuine move or a fake-out? What do S/R levels, volume, and RSI tell you? EXPLAIN WHY.
Respond ONLY as JSON."""
                
                analysis = {
                    'pair': symbol, 'price': current_price, 'rsi': rsi,
                    'ema_trend': ema_trend, 'sr_levels': sr_levels,
                    'conviction': conviction, 'best_pattern': best_pattern,
                    'trend': trend, 'vol_spike': vol_spike,
                }
                pattern_queue.put((prompt, analysis))
            else:
                print(f"   ℹ️  No actionable signal — watching...")
            print(f"{'─'*60}")
        
        except Exception as e:
            print(f"⚠️  Analysis error: {e}")
            import traceback
            traceback.print_exc()


# ============================================================================
# LLM THREAD
# ============================================================================
def llm_worker():
    """Background thread: calls Groq for qualified patterns."""
    global last_signal_time
    
    print("🤖 LLM engine started (fires only on qualified patterns)")
    
    while True:
        try:
            prompt, analysis = pattern_queue.get(timeout=1)
            
            if not GROQ_API_KEY:
                print("   📊 Pattern qualified but LLM disabled (no API key)")
                continue
            
            stats['llm_queries'] += 1
            
            try:
                response_text = query_groq_api(prompt)
            except Exception as e:
                print(f"   ⚠️  Groq error: {e}")
                last_signal_time = time.time()
                continue
            
            # Parse response
            try:
                clean = response_text.strip()
                if clean.startswith('```'):
                    clean = re.sub(r'^```\w*\n?', '', clean)
                    clean = re.sub(r'\n?```$', '', clean)
                clean = clean.strip()
                
                try:
                    signal_data = json.loads(clean)
                except json.JSONDecodeError:
                    json_match = re.search(r'\{[^{}]*"signal"[^{}]*\}', response_text)
                    if not json_match:
                        json_match = re.search(r'\{\s*"\w+"\s*:.+?\}', response_text, re.DOTALL)
                    if json_match:
                        signal_data = json.loads(json_match.group())
                    else:
                        raise ValueError("No JSON found")
                
                probability = int(signal_data.get('probability', 0))
                signal = signal_data.get('signal', 'NEUTRAL').upper()
                reasoning = signal_data.get('reasoning', '')
                predicted_high = signal_data.get('predicted_high', 0)
                predicted_low = signal_data.get('predicted_low', 0)
                direction = signal_data.get('direction', '?')
                key_level = signal_data.get('key_level', '')
                
            except (json.JSONDecodeError, ValueError) as e:
                print(f"   ⚠️  Parse error: {e}")
                last_signal_time = time.time()
                continue
            
            if probability >= MIN_AI_CONFIDENCE and signal in ('CALL', 'PUT'):
                stats['signals_fired'] += 1
                last_signal_time = time.time()
                
                sig_emoji = "🟢 CALL ↑" if signal == "CALL" else "🔴 PUT ↓"
                dir_emoji = "📈" if direction == 'up' else "📉" if direction == 'down' else "➡️"
                
                print(f"\n{'='*60}")
                print(f"🎯🎯🎯  TRADE SIGNAL #{stats['signals_fired']}  🎯🎯🎯")
                print(f"{'='*60}")
                print(f"   {sig_emoji}  |  Confidence: {probability}%")
                print(f"   Pair: {analysis['pair']}  |  NOW: {analysis['price']:.5f}")
                print(f"   {dir_emoji} NEXT 3 MIN PREDICTION:")
                print(f"      Predicted HIGH: {predicted_high}")
                print(f"      Predicted LOW:  {predicted_low}")
                print(f"      Direction:      {direction}")
                print(f"   Key Level: {key_level}")
                print(f"   RSI: {analysis.get('rsi', '?')} | EMA: {analysis.get('ema_trend', '?')} | Score: {analysis.get('conviction', '?')}/100")
                print(f"   💡 {reasoning}")
                print(f"   ⏱️  Cooldown: {TRADE_COOLDOWN_SECONDS}s")
                print(f"{'='*60}\n")
            else:
                stats['signals_dropped'] += 1
                last_signal_time = time.time()
                print(f"   ❌ {signal} @ {probability}% — {reasoning}")
                print(f"{'─'*60}")
        
        except queue.Empty:
            continue
        except Exception as e:
            print(f"⚠️  LLM error: {e}")


# ============================================================================
# MAIN
# ============================================================================
driver = None

try:
    print("🚀 TRADINGVIEW AI SNIPER v6 (Historical Candle Mode)")
    print("="*60)
    print(f"   Warmup:              NONE — instant analysis from TV candles")
    print(f"   Analysis interval:   Every {ANALYSIS_INTERVAL}s")
    print(f"   Min conviction/LLM:  {MIN_CONVICTION_FOR_LLM}/100")
    print(f"   Min AI confidence:   {MIN_AI_CONFIDENCE}%")
    print(f"   Cooldown:            {TRADE_COOLDOWN_SECONDS}s")
    print(f"   Indicators:          RSI(14), EMA(9/21), S/R, Volume")
    print("="*60)
    
    print("\n🚀 Launching Chrome...")
    options = uc.ChromeOptions()
    options.add_argument('--disable-blink-features=AutomationControlled')
    options.set_capability('goog:loggingPrefs', {'performance': 'ALL'})
    
    driver = uc.Chrome(options=options, version_main=None)
    driver.maximize_window()
    driver.execute_cdp_cmd('Network.enable', {})
    
    print("✓ Browser ready")
    print("\n📍 Opening TradingView...")
    driver.get("https://www.tradingview.com/chart/")
    
    # Inject interceptor BEFORE user interacts — catches historical candle load
    time.sleep(3)  # Give page time to start loading
    print("\n🔧 Injecting interceptor (catches historical candle load)...")
    try:
        driver.execute_script(JS_INTERCEPTOR)
        print("   ✓ Interceptor active")
    except:
        pass
    
    print("\n⏳ Select your chart pair & timeframe, then press ENTER...")
    
    # Re-inject after user is done (in case page navigation reloaded)
    input()
    try:
        driver.execute_script(JS_INTERCEPTOR)
    except:
        pass
    
    # Auto-detect pair
    detected = detect_active_pair(driver)
    if detected:
        TARGET_PAIR = detected
        print(f"\n🎯 Active pair: {TARGET_PAIR}")
        print(f"   Switch pairs/timeframes on TradingView — bot auto-follows!")
    else:
        print("\n🎯 Could not auto-detect. Which pair? (e.g. FX:USDJPY)")
        pair_input = input("   Pair: ").strip()
        TARGET_PAIR = pair_input.upper() if pair_input else ''
    
    # Start threads
    threading.Thread(target=analysis_worker, daemon=True).start()
    threading.Thread(target=llm_worker, daemon=True).start()
    
    print(f"\n📊 LIVE MODE — {TARGET_PAIR}")
    print(f"   Analysis every {ANALYSIS_INTERVAL}s once candles arrive.")
    print()
    
    # ── MAIN LOOP ──
    last_status_time = time.time()
    last_pair_check = time.time()
    first_candle_log = False
    
    while True:
        new_candles, new_ticks = process_ws_data(driver)
        
        # Log first candle batch
        if new_candles > 0 and not first_candle_log:
            first_candle_log = True
            now = datetime.now().strftime('%H:%M:%S')
            print(f"🟢 [{now}] First {new_candles} candles loaded!")
        
        # Auto-detect pair changes every 2 seconds
        if time.time() - last_pair_check > 2:
            last_pair_check = time.time()
            new_pair = detect_active_pair(driver)
            if new_pair and new_pair != TARGET_PAIR:
                old = TARGET_PAIR
                TARGET_PAIR = new_pair
                candle_store['candles'].clear()
                candle_store['symbol'] = ''
                stats['candles_loaded'] = 0
                stats['live_ticks'] = 0
                stats['patterns_detected'] = 0
                stats['patterns_qualified'] = 0
                first_candle_log = False
                
                while not pattern_queue.empty():
                    try: pattern_queue.get_nowait()
                    except: break
                
                now = datetime.now().strftime('%H:%M:%S')
                print(f"\n{'='*60}")
                print(f"🔄 [{now}] PAIR CHANGED: {old} → {TARGET_PAIR}")
                print(f"   Loading new historical candles...")
                print(f"{'='*60}\n")
        
        # Status every 10 seconds
        if time.time() - last_status_time > 10:
            last_status_time = time.time()
            n = len(candle_store['candles'])
            now = datetime.now().strftime('%H:%M:%S')
            lp = f"{live_price['price']:.5f}" if live_price['price'] > 0 else "waiting..."
            
            # Show debug message types on first few status lines
            msg_debug = ' | '.join(f"{k}:{v}" for k, v in sorted(_msg_type_counts.items())[:8])
            
            # Show raw title for debugging pair detection
            try:
                raw_title = driver.title or ''
                short_title = raw_title[:60] + '...' if len(raw_title) > 60 else raw_title
            except:
                short_title = '?'
            
            if n < MIN_CANDLES_FOR_ANALYSIS:
                print(f"📥 [{now}] {TARGET_PAIR}: {n} candles (need {MIN_CANDLES_FOR_ANALYSIS}) | Price: {lp}")
                print(f"   Title: \"{short_title}\" | WS: {msg_debug}")
            else:
                print(f"📡 [{now}] {TARGET_PAIR}: {n} candles | {lp} | Pat: {stats['patterns_qualified']} | Sig: {stats['signals_fired']} | LLM: {stats['llm_queries']}")
        
        time.sleep(0.05)
except KeyboardInterrupt:
    print(f"\n\n⏹ STOPPED")
    print(f"   Candles loaded:      {stats['candles_loaded']}")
    print(f"   Patterns qualified:  {stats['patterns_qualified']}")
    print(f"   LLM queries:         {stats['llm_queries']}")
    print(f"   Signals fired:       {stats['signals_fired']}")
except Exception as e:
    print(f"\n❌ Error: {e}")
    import traceback
    traceback.print_exc()
finally:
    if driver:
        driver.quit()
