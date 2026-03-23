import time
import json
import base64
import struct
import os
import re
import threading
import queue
from collections import deque
from datetime import datetime
import undetected_chromedriver as uc
from dotenv import load_dotenv
import pandas as pd
import numpy as np
import requests

load_dotenv()

# ============================================================================
# CONFIGURATION — SNIPER MODE
# ============================================================================
GROQ_API_KEY = os.getenv('GROQ_API_KEY', '')
GROQ_API_URL = "https://api.groq.com/openai/v1/chat/completions"

# Data collection
TICK_MEMORY_SIZE = 5000           # Store enough ticks for extended analysis
WARMUP_SECONDS = 180              # 3 minutes warmup before any analysis
PATTERN_SCAN_INTERVAL = 10        # Scan for patterns every 10 seconds

# Conviction scoring — LLM is ONLY called when local score >= threshold
MIN_CONVICTION_FOR_LLM = 65       # Multi-factor score 0-100 required to call LLM

# Trading parameters
TRADE_TIMEFRAME = "1min"          # Primary trading timeframe
MIN_PATTERN_STRENGTH = 80         # Only consider patterns with strength >= 80
MIN_AI_CONFIDENCE = 70            # Only show AI signals with confidence >= 70%
TRADE_COOLDOWN_SECONDS = 60       # Cooldown after a signal (match trade expiry)

# Timeframes for candle building
TIMEFRAMES = {
    '30s': '30s',    # 30-second candles (scalp context)
    '1min': '1min',  # 1-minute candles (primary)
    '3min': '3min',  # 3-minute candles (trend context)
    '5min': '5min',  # 5-minute candles (bigger picture)
}

# ============================================================================
# GLOBAL STATE
# ============================================================================
tick_memory = deque(maxlen=TICK_MEMORY_SIZE)
pattern_queue = queue.Queue()
pipeline_start_time = 0
last_signal_time = 0              # Cooldown tracker

stats = {
    'total_ticks': 0,
    'patterns_detected': 0,
    'patterns_qualified': 0,      # Patterns that met strength threshold
    'llm_queries': 0,
    'signals_fired': 0,           # Signals that met 80% confidence
    'signals_dropped': 0,         # Signals below threshold
}

# ============================================================================
# GROQ API
# ============================================================================
if GROQ_API_KEY:
    print("✅ Groq API configured")
else:
    print("⚠️  No GROQ_API_KEY found in .env - LLM analysis disabled")

SYSTEM_PROMPT = """You are an expert binary options trading AI for Quotex. Your job is to PREDICT THE NEXT 3 MINUTES.

CRITICAL RULES:
- Do NOT describe the current state. PREDICT what will happen in the NEXT 3 MINUTES.
- Predict the likely HIGH and LOW price levels within the next 3-minute window.
- Identify the key support level below and resistance level above.
- Determine: will the price be HIGHER or LOWER than the current price after 1-3 minutes?
- Consider: momentum, RSI, S/R levels, pattern completion, and potential reversals.
- If a strong uptrend is near resistance, a pullback is likely — predict it.
- If a downtrend hits support, a bounce is likely — predict it.
- Only signal CALL or PUT when you are confident. Otherwise signal NEUTRAL.

Respond ONLY in this JSON format (no markdown, no extra text):
{"signal": "CALL" or "PUT" or "NEUTRAL", "probability": <int 0-100>, "predicted_high": <float>, "predicted_low": <float>, "direction": "up" or "down" or "sideways", "key_level": "<the most important S/R level and why>", "reasoning": "<1-2 sentence prediction of what will happen in next 3 min>"}"""

def query_groq_api(prompt):
    """Direct HTTP call to Groq API with increased timeout"""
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
    
    result = response.json()
    return result['choices'][0]['message']['content']


# ============================================================================
# JAVASCRIPT INJECTION: WebSocket.prototype Monkey-Patch
# (Proven working interceptor from v2 — DO NOT MODIFY)
# ============================================================================
JS_WEBSOCKET_INTERCEPTOR = """
(function() {
    if (window.__qx_interceptor_v2) return 'ALREADY_INSTALLED';
    window.__qx_interceptor_v2 = true;
    
    window.__qx_buffer = [];
    window.__qx_event_names = {};
    window.__qx_frame_count = 0;
    window.__qx_debug_frames = [];
    
    var OriginalWebSocket = window.WebSocket;
    var originalAddEventListener = EventTarget.prototype.addEventListener;
    
    function interceptMessage(event) {
        window.__qx_frame_count++;
        var data = event.data;
        
        if (window.__qx_debug_frames.length < 50) {
            var preview = '';
            if (typeof data === 'string') {
                preview = data.substring(0, 300);
            } else if (data instanceof ArrayBuffer) {
                var arr = new Uint8Array(data);
                preview = 'BINARY[' + arr.length + ']:' + Array.from(arr.slice(0, 80)).map(function(b) { return b.toString(16).padStart(2, '0'); }).join('');
            } else if (data instanceof Blob) {
                preview = 'BLOB[' + data.size + ']';
            }
            window.__qx_debug_frames.push({n: window.__qx_frame_count, ts: Date.now(), type: typeof data === 'string' ? 'text' : (data instanceof ArrayBuffer ? 'binary' : 'blob'), preview: preview});
        }
        
        if (typeof data === 'string') {
            if (data === '2' || data === '3') return;
            
            if (data.substring(0, 2) === '42') {
                try {
                    var parsed = JSON.parse(data.substring(2));
                    if (Array.isArray(parsed) && parsed.length >= 2) {
                        window.__qx_event_names[parsed[0]] = (window.__qx_event_names[parsed[0]] || 0) + 1;
                        window.__qx_buffer.push({type: 'event', event: parsed[0], data: parsed[1], ts: Date.now()});
                    }
                } catch(e) {}
            }
            else if (data.substring(0, 2) === '45' || /^4[56]\\d*-/.test(data)) {
                try {
                    var dashIdx = data.indexOf('-');
                    if (dashIdx > -1) {
                        var parsed = JSON.parse(data.substring(dashIdx + 1));
                        if (Array.isArray(parsed) && parsed.length >= 1) {
                            window.__qx_event_names[parsed[0]] = (window.__qx_event_names[parsed[0]] || 0) + 1;
                            window.__qx_pending_binary_event = parsed[0];
                            window.__qx_pending_binary_json = parsed.length > 1 ? parsed[1] : null;
                        }
                    }
                } catch(e) {}
            }
        }
        else if (data instanceof ArrayBuffer) {
            var arr = new Uint8Array(data);
            try {
                var text = new TextDecoder('utf-8').decode(arr);
                var jsonData = JSON.parse(text);
                window.__qx_buffer.push({type: 'binary_json', event: window.__qx_pending_binary_event || 'unknown_binary', data: jsonData, ts: Date.now()});
            } catch(e) {
                window.__qx_buffer.push({type: 'binary_raw', event: window.__qx_pending_binary_event || 'unknown_binary', hex: Array.from(arr.slice(0, 200)).map(function(b) { return b.toString(16).padStart(2, '0'); }).join(''), size: arr.length, ts: Date.now()});
            }
            window.__qx_pending_binary_event = null;
        }
        else if (data instanceof Blob) {
            var reader = new FileReader();
            var pendingEvent = window.__qx_pending_binary_event;
            reader.onload = function() {
                var arr = new Uint8Array(reader.result);
                try {
                    var text = new TextDecoder('utf-8').decode(arr);
                    var jsonData = JSON.parse(text);
                    window.__qx_buffer.push({type: 'blob_json', event: pendingEvent || 'unknown_blob', data: jsonData, ts: Date.now()});
                } catch(e) {
                    window.__qx_buffer.push({type: 'blob_raw', event: pendingEvent || 'unknown_blob', hex: Array.from(arr.slice(0, 200)).map(function(b) { return b.toString(16).padStart(2, '0'); }).join(''), size: arr.length, ts: Date.now()});
                }
            };
            reader.readAsArrayBuffer(data);
            window.__qx_pending_binary_event = null;
        }
        
        if (window.__qx_buffer.length > 500) {
            window.__qx_buffer = window.__qx_buffer.slice(-200);
        }
    }
    
    var _origAddListener = EventTarget.prototype.addEventListener;
    EventTarget.prototype.addEventListener = function(type, listener, options) {
        var result = _origAddListener.call(this, type, listener, options);
        if (this instanceof WebSocket && type === 'message' && !this.__qx_hooked) {
            this.__qx_hooked = true;
            _origAddListener.call(this, 'message', interceptMessage);
        }
        return result;
    };
    
    var wsProto = WebSocket.prototype;
    var origOnMsgDesc = Object.getOwnPropertyDescriptor(wsProto, 'onmessage');
    if (origOnMsgDesc) {
        Object.defineProperty(wsProto, 'onmessage', {
            get: function() { return this.__qx_orig_onmessage; },
            set: function(fn) {
                this.__qx_orig_onmessage = fn;
                if (!this.__qx_hooked_onmsg) {
                    this.__qx_hooked_onmsg = true;
                    _origAddListener.call(this, 'message', interceptMessage);
                }
                if (origOnMsgDesc.set) origOnMsgDesc.set.call(this, fn);
            },
            configurable: true
        });
    }
    
    window.WebSocket = function(url, protocols) {
        var ws = protocols !== undefined ? new OriginalWebSocket(url, protocols) : new OriginalWebSocket(url);
        _origAddListener.call(ws, 'message', interceptMessage);
        ws.__qx_hooked = true;
        return ws;
    };
    window.WebSocket.prototype = OriginalWebSocket.prototype;
    window.WebSocket.CONNECTING = OriginalWebSocket.CONNECTING;
    window.WebSocket.OPEN = OriginalWebSocket.OPEN;
    window.WebSocket.CLOSING = OriginalWebSocket.CLOSING;
    window.WebSocket.CLOSED = OriginalWebSocket.CLOSED;
    
    return 'INSTALLED_V2';
})();
"""

# ============================================================================
# DATA EXTRACTION (Proven working — DO NOT MODIFY)
# ============================================================================
def process_js_buffer(driver):
    """Pull data from the JavaScript interceptor buffer"""
    ticks = 0
    try:
        raw = driver.execute_script("var buf=window.__qx_buffer||[];window.__qx_buffer=[];return JSON.stringify(buf);")
        if not raw or raw == '[]':
            return 0
        for item in json.loads(raw):
            tick = extract_tick_from_data(item.get('event', ''), item.get('data'), item.get('type', ''))
            if tick:
                tick_memory.append(list(tick))
                stats['total_ticks'] += 1
                ticks += 1
    except:
        pass
    return ticks


def extract_tick_from_data(event_name, data, msg_type=''):
    """Extract (pair, timestamp, price, direction) from various data formats."""
    if data is None:
        return None
    
    if isinstance(data, dict):
        price = None
        for key in ('price', 'close', 'value', 'c', 'ask', 'bid', 'last'):
            if key in data:
                try:
                    price = float(data[key])
                    break
                except:
                    continue
        
        if price and price > 0:
            timestamp = None
            for key in ('timestamp', 'time', 'ts', 't'):
                if key in data:
                    try:
                        ts_val = data[key]
                        if isinstance(ts_val, (int, float)):
                            timestamp = ts_val / 1000.0 if ts_val > 1e12 else float(ts_val)
                        break
                    except:
                        continue
            if not timestamp:
                timestamp = time.time()
            
            pair = 'UNKNOWN'
            for key in ('pair', 'asset', 'symbol', 'name', 'asset_name', 'id'):
                if key in data and isinstance(data[key], str):
                    pair = data[key]
                    break
            direction = 1 if data.get('direction', data.get('dir', '')) in (1, '1', 'up', 'call', 'buy', True) else 0
            return (pair, timestamp, price, direction)
        
        if 'open' in data and 'close' in data:
            try:
                price = float(data['close'])
                timestamp = data.get('timestamp', data.get('time', time.time()))
                if isinstance(timestamp, (int, float)) and timestamp > 1e12:
                    timestamp = timestamp / 1000.0
                pair = data.get('pair', data.get('asset', 'CANDLE'))
                direction = 1 if data['close'] >= data['open'] else 0
                return (pair, float(timestamp), price, direction)
            except:
                pass
    
    elif isinstance(data, list):
        if len(data) > 0 and isinstance(data[0], list):
            item = data[0]
            if len(item) >= 3:
                try:
                    pair = str(item[0]) if isinstance(item[0], str) else 'UNKNOWN'
                    timestamp = float(item[1])
                    if timestamp > 1e12:
                        timestamp = timestamp / 1000.0
                    price = float(item[2])
                    direction = int(item[3]) if len(item) > 3 else 0
                    if price > 0:
                        return (pair, timestamp, price, direction)
                except:
                    pass
        elif len(data) >= 3 and isinstance(data[0], str):
            try:
                return (str(data[0]), float(data[1]) / 1000.0 if float(data[1]) > 1e12 else float(data[1]), float(data[2]), int(data[3]) if len(data) > 3 else 0)
            except:
                pass
        elif len(data) >= 5:
            try:
                vals = [float(x) for x in data[:5]]
                timestamp, o, h, l, c = vals
                if timestamp > 1e12:
                    timestamp = timestamp / 1000.0
                if c > 0:
                    return ('CANDLE', timestamp, c, 1 if c >= o else 0)
            except:
                pass
        elif len(data) > 0 and isinstance(data[0], dict):
            return extract_tick_from_data(event_name, data[0], msg_type)
    
    return None


# ============================================================================
# CHROME PERFORMANCE LOG PARSER (Proven working — DO NOT MODIFY)
# ============================================================================
def parse_chrome_ws_frame(payload, debug=False):
    """Parse a WebSocket frame from Chrome performance logs."""
    results = []
    if not payload or len(payload) < 2:
        return results
    if payload in ('2', '3', '40', '41'):
        return results
    
    if payload.startswith('42'):
        try:
            json_data = json.loads(payload[2:])
            if isinstance(json_data, list) and len(json_data) >= 2:
                results.append((json_data[0], json_data[1]))
        except:
            try:
                match = re.match(r'^42(/[^,]*),(.+)$', payload)
                if match:
                    json_data = json.loads(match.group(2))
                    if isinstance(json_data, list) and len(json_data) >= 2:
                        results.append((json_data[0], json_data[1]))
            except:
                pass
    
    elif payload.startswith('43'):
        try:
            rest = payload[2:]
            bracket_idx = rest.find('[')
            if bracket_idx >= 0:
                json_data = json.loads(rest[bracket_idx:])
                if isinstance(json_data, list) and len(json_data) >= 1:
                    results.append(('__ack__', json_data[0]))
        except:
            pass
    
    elif re.match(r'^4[56]\d*-', payload):
        try:
            dash_idx = payload.index('-')
            json_data = json.loads(payload[dash_idx + 1:])
            if isinstance(json_data, list) and len(json_data) >= 1:
                results.append(('__binary_header__:' + str(json_data[0]), json_data[1] if len(json_data) > 1 else None))
        except:
            pass
    
    elif len(payload) > 3:
        try:
            padded = payload
            missing = len(padded) % 4
            if missing:
                padded += '=' * (4 - missing)
            decoded = base64.b64decode(padded)
            try:
                text = decoded.decode('utf-8')
                stripped = text.lstrip('\x00\x01\x02\x03\x04\x05\x06')
                if stripped:
                    json_data = json.loads(stripped)
                    results.append(('__base64_json__', json_data))
            except:
                pass
        except:
            pass
    
    return results


# ============================================================================
# CANDLE BUILDING & PATTERN DETECTION
# ============================================================================
def build_candles(df, timeframe):
    """Convert tick data to OHLC candles"""
    if len(df) < 2:
        return None
    candles = df.resample(timeframe).agg({
        'price': ['first', 'max', 'min', 'last', 'count'],
        'direction': 'mean'
    }).dropna()
    if len(candles) < 3:
        return None
    candles.columns = ['open', 'high', 'low', 'close', 'volume', 'buying_pressure']
    candles['buying_pressure'] = candles['buying_pressure'] * 100
    return candles


def detect_patterns(candles, timeframe_name):
    """Detect candlestick patterns. Returns dict of pattern_name -> info."""
    if candles is None or len(candles) < 5:
        return {}
    
    detected = {}
    c1, c2, c3 = candles.iloc[-3], candles.iloc[-2], candles.iloc[-1]
    
    body = abs(c3['close'] - c3['open'])
    lower_shadow = min(c3['open'], c3['close']) - c3['low']
    upper_shadow = c3['high'] - max(c3['open'], c3['close'])
    
    # Bullish Engulfing
    if (c2['close'] < c2['open'] and c3['close'] > c3['open'] and
        c3['open'] < c2['close'] and c3['close'] > c2['open']):
        detected['Bullish Engulfing'] = {'signal': 'CALL', 'strength': 100, 'timeframe': timeframe_name}
    
    # Bearish Engulfing
    if (c2['close'] > c2['open'] and c3['close'] < c3['open'] and
        c3['open'] > c2['close'] and c3['close'] < c2['open']):
        detected['Bearish Engulfing'] = {'signal': 'PUT', 'strength': 100, 'timeframe': timeframe_name}
    
    # Hammer (bullish reversal)
    if body > 0 and lower_shadow > body * 2 and upper_shadow < body * 0.3:
        detected['Hammer'] = {'signal': 'CALL', 'strength': 85, 'timeframe': timeframe_name}
    
    # Hanging Man (bearish reversal)
    if body > 0 and lower_shadow > body * 2 and upper_shadow < body * 0.3 and c3['close'] < c3['open']:
        detected['Hanging Man'] = {'signal': 'PUT', 'strength': 85, 'timeframe': timeframe_name}
    
    # Shooting Star (bearish reversal)
    if body > 0 and upper_shadow > body * 2 and lower_shadow < body * 0.3 and c3['close'] < c3['open']:
        detected['Shooting Star'] = {'signal': 'PUT', 'strength': 85, 'timeframe': timeframe_name}
    
    # Morning Star
    if (c1['close'] < c1['open'] and
        abs(c2['close'] - c2['open']) < body * 0.3 and
        c3['close'] > c3['open'] and
        c3['close'] > (c1['open'] + c1['close']) / 2):
        detected['Morning Star'] = {'signal': 'CALL', 'strength': 92, 'timeframe': timeframe_name}
    
    # Evening Star
    if (c1['close'] > c1['open'] and
        abs(c2['close'] - c2['open']) < body * 0.3 and
        c3['close'] < c3['open'] and
        c3['close'] < (c1['open'] + c1['close']) / 2):
        detected['Evening Star'] = {'signal': 'PUT', 'strength': 92, 'timeframe': timeframe_name}
    
    # Three White Soldiers
    if (c1['close'] > c1['open'] and c2['close'] > c2['open'] and c3['close'] > c3['open'] and
        c2['close'] > c1['close'] and c3['close'] > c2['close']):
        detected['Three White Soldiers'] = {'signal': 'CALL', 'strength': 95, 'timeframe': timeframe_name}
    
    # Three Black Crows
    if (c1['close'] < c1['open'] and c2['close'] < c2['open'] and c3['close'] < c3['open'] and
        c2['close'] < c1['close'] and c3['close'] < c2['close']):
        detected['Three Black Crows'] = {'signal': 'PUT', 'strength': 95, 'timeframe': timeframe_name}
    
    # Doji (indecision — only log, don't trigger)
    if body > 0 and body < (c3['high'] - c3['low']) * 0.1:
        detected['Doji'] = {'signal': 'NEUTRAL', 'strength': 50, 'timeframe': timeframe_name}
    
    return detected


def analyze_trend(candles, lookback=5):
    """Analyze trend direction and strength over last N candles."""
    if candles is None or len(candles) < lookback:
        return "unknown", 0
    
    recent = candles.tail(lookback)
    price_change = recent['close'].iloc[-1] - recent['close'].iloc[0]
    pct_change = (price_change / recent['close'].iloc[0]) * 100 if recent['close'].iloc[0] > 0 else 0
    
    bullish_candles = sum(1 for i in range(len(recent)) if recent.iloc[i]['close'] > recent.iloc[i]['open'])
    bearish_candles = lookback - bullish_candles
    
    if recent['close'].is_monotonic_increasing:
        return "strong_uptrend", round(pct_change, 4)
    elif recent['close'].is_monotonic_decreasing:
        return "strong_downtrend", round(pct_change, 4)
    elif bullish_candles >= 4:
        return "uptrend", round(pct_change, 4)
    elif bearish_candles >= 4:
        return "downtrend", round(pct_change, 4)
    else:
        return "sideways", round(pct_change, 4)


# ============================================================================
# TECHNICAL INDICATORS
# ============================================================================
def compute_rsi(prices, period=14):
    """Compute RSI (Relative Strength Index). Returns 0-100 value."""
    if len(prices) < period + 1:
        return 50.0  # Neutral default
    
    deltas = np.diff(prices)
    gains = np.where(deltas > 0, deltas, 0)
    losses = np.where(deltas < 0, -deltas, 0)
    
    avg_gain = np.mean(gains[-period:])
    avg_loss = np.mean(losses[-period:])
    
    if avg_loss == 0:
        return 100.0
    
    rs = avg_gain / avg_loss
    return round(100 - (100 / (1 + rs)), 1)


def compute_ema(prices, period):
    """Compute Exponential Moving Average."""
    if len(prices) < period:
        return prices[-1] if len(prices) > 0 else 0
    
    multiplier = 2 / (period + 1)
    ema = prices[0]
    for p in prices[1:]:
        ema = (p - ema) * multiplier + ema
    return ema


def find_support_resistance(candles, lookback=20):
    """Find support and resistance levels from recent candle data.
    Returns dict with 'support', 'resistance', 'near_support', 'near_resistance' keys."""
    if candles is None or len(candles) < 5:
        return {'support': 0, 'resistance': 0, 'near_support': False, 'near_resistance': False}
    
    recent = candles.tail(min(lookback, len(candles)))
    highs = recent['high'].values
    lows = recent['low'].values
    current = recent['close'].iloc[-1]
    
    # Support = recent swing lows, Resistance = recent swing highs
    resistance = np.max(highs)
    support = np.min(lows)
    price_range = resistance - support
    
    if price_range == 0:
        return {'support': support, 'resistance': resistance, 'near_support': False, 'near_resistance': False}
    
    # "Near" = within 15% of the S/R level relative to the range
    threshold = price_range * 0.15
    near_support = (current - support) < threshold
    near_resistance = (resistance - current) < threshold
    
    return {
        'support': round(support, 5),
        'resistance': round(resistance, 5),
        'near_support': near_support,
        'near_resistance': near_resistance,
        'pct_from_support': round(((current - support) / price_range) * 100, 1),
        'pct_from_resistance': round(((resistance - current) / price_range) * 100, 1),
    }


def compute_conviction_score(best_pattern, trend_summary, sr_levels, rsi, all_patterns):
    """Multi-factor conviction scoring (0-100). Only high scores go to LLM.
    
    Factors:
      - Pattern strength:       0-30 points
      - Trend alignment:        0-25 points  
      - Support/Resistance:     0-20 points
      - RSI confirmation:       0-15 points
      - Multi-TF agreement:     0-10 points
    """
    score = 0
    reasons = []
    pname, pinfo, tf = best_pattern
    signal = pinfo['signal']  # 'CALL' or 'PUT'
    
    # --- 1. PATTERN STRENGTH (0-30) ---
    pattern_score = min(30, int(pinfo['strength'] * 0.30))
    score += pattern_score
    reasons.append(f"Pattern({pattern_score}/30)")
    
    # --- 2. TREND ALIGNMENT (0-25) ---
    trend_score = 0
    for tf_name, tinfo in trend_summary.items():
        trend = tinfo['trend']
        if signal == 'CALL':
            if 'uptrend' in trend:
                trend_score += 8 if 'strong' in trend else 5
            elif 'downtrend' in trend:
                trend_score -= 3  # Conflicting
        elif signal == 'PUT':
            if 'downtrend' in trend:
                trend_score += 8 if 'strong' in trend else 5
            elif 'uptrend' in trend:
                trend_score -= 3  # Conflicting
    trend_score = max(0, min(25, trend_score))
    score += trend_score
    reasons.append(f"Trend({trend_score}/25)")
    
    # --- 3. SUPPORT/RESISTANCE (0-20) ---
    sr_score = 0
    if signal == 'CALL' and sr_levels.get('near_support'):
        sr_score = 20  # Bouncing off support = strong CALL signal
        reasons.append(f"S/R(20/20 near support)")
    elif signal == 'PUT' and sr_levels.get('near_resistance'):
        sr_score = 20  # Rejected at resistance = strong PUT signal
        reasons.append(f"S/R(20/20 near resistance)")
    elif signal == 'CALL' and sr_levels.get('near_resistance'):
        sr_score = 0  # CALL near resistance = risky
        reasons.append(f"S/R(0/20 CALL near resistance ⚠️)")
    elif signal == 'PUT' and sr_levels.get('near_support'):
        sr_score = 0  # PUT near support = risky
        reasons.append(f"S/R(0/20 PUT near support ⚠️)")
    else:
        sr_score = 10  # Neutral zone
        reasons.append(f"S/R(10/20 neutral)")
    score += sr_score
    
    # --- 4. RSI CONFIRMATION (0-15) ---
    rsi_score = 0
    if signal == 'CALL':
        if rsi < 30:       # Oversold = strong CALL confirmation
            rsi_score = 15
            reasons.append(f"RSI(15/15 oversold {rsi})")
        elif rsi < 45:
            rsi_score = 10
            reasons.append(f"RSI(10/15 low {rsi})")
        elif rsi > 70:     # Overbought = bad for CALL
            rsi_score = 0
            reasons.append(f"RSI(0/15 overbought {rsi} ⚠️)")
        else:
            rsi_score = 5
            reasons.append(f"RSI(5/15 neutral {rsi})")
    elif signal == 'PUT':
        if rsi > 70:       # Overbought = strong PUT confirmation
            rsi_score = 15
            reasons.append(f"RSI(15/15 overbought {rsi})")
        elif rsi > 55:
            rsi_score = 10
            reasons.append(f"RSI(10/15 high {rsi})")
        elif rsi < 30:     # Oversold = bad for PUT
            rsi_score = 0
            reasons.append(f"RSI(0/15 oversold {rsi} ⚠️)")
        else:
            rsi_score = 5
            reasons.append(f"RSI(5/15 neutral {rsi})")
    score += rsi_score
    
    # --- 5. MULTI-TIMEFRAME AGREEMENT (0-10) ---
    aligned = sum(1 for p in all_patterns.values() if p['signal'] == signal)
    conflicting = sum(1 for p in all_patterns.values() if p['signal'] != 'NEUTRAL' and p['signal'] != signal)
    
    if aligned >= 3 and conflicting == 0:
        mt_score = 10
    elif aligned >= 2 and conflicting == 0:
        mt_score = 7
    elif aligned >= 1 and conflicting == 0:
        mt_score = 5
    elif conflicting > aligned:
        mt_score = 0
    else:
        mt_score = 3
    score += mt_score
    reasons.append(f"MTF({mt_score}/10 {aligned}align/{conflicting}conflict)")
    
    return score, reasons


# ============================================================================
# PATTERN DETECTION THREAD (SNIPER MODE + CONVICTION SCORING)
# ============================================================================
def pattern_detection_worker():
    """Background thread: multi-factor analysis → conviction score → LLM only if score >= threshold."""
    global last_signal_time
    
    print("🧠 Pattern engine started (sniper mode + indicators)")
    warmup_logged = False
    
    while True:
        time.sleep(PATTERN_SCAN_INTERVAL)
        
        elapsed = time.time() - pipeline_start_time
        
        # ---- WARMUP PHASE ----
        if elapsed < WARMUP_SECONDS:
            minutes_left = (WARMUP_SECONDS - elapsed) / 60
            if not warmup_logged or int(elapsed) % 30 < PATTERN_SCAN_INTERVAL:
                warmup_logged = True
                print(f"⏳ Warmup: {minutes_left:.1f} min remaining | {stats['total_ticks']} ticks")
            continue
        
        # ---- COOLDOWN CHECK ----
        if time.time() - last_signal_time < TRADE_COOLDOWN_SECONDS:
            continue
        
        if len(tick_memory) < 100:
            continue
        
        try:
            df = pd.DataFrame(list(tick_memory), columns=['pair', 'timestamp', 'price', 'direction'])
            df['datetime'] = pd.to_datetime(df['timestamp'], unit='s')
            df.set_index('datetime', inplace=True)
            
            current_pair = df['pair'].iloc[-1]
            current_price = df['price'].iloc[-1]
            prices = df['price'].values
            
            # ---- COMPUTE INDICATORS ----
            rsi = compute_rsi(prices, period=14)
            ema_fast = compute_ema(prices, 9)
            ema_slow = compute_ema(prices, 21)
            ema_trend = 'bullish' if ema_fast > ema_slow else 'bearish'
            
            # ---- MULTI-TIMEFRAME CANDLE ANALYSIS ----
            all_patterns = {}
            best_pattern = None
            best_strength = 0
            trend_summary = {}
            sr_levels = {}
            
            for tf_name, tf_code in TIMEFRAMES.items():
                candles = build_candles(df.copy(), tf_code)
                if candles is None:
                    continue
                
                patterns = detect_patterns(candles, tf_name)
                trend, pct_change = analyze_trend(candles)
                buying_pressure = round(candles['buying_pressure'].iloc[-1], 1)
                volume_spike = candles['volume'].iloc[-1] > candles['volume'].mean() * 1.5
                
                # Get S/R from the primary trading timeframe
                if tf_name == TRADE_TIMEFRAME:
                    sr_levels = find_support_resistance(candles)
                
                trend_summary[tf_name] = {
                    'trend': trend,
                    'change': pct_change,
                    'pressure': buying_pressure,
                    'vol_spike': volume_spike,
                    'candle_count': len(candles),
                }
                
                for pname, pinfo in patterns.items():
                    stats['patterns_detected'] += 1
                    all_patterns[f"{pname} ({tf_name})"] = pinfo
                    
                    if pinfo['strength'] > best_strength and pinfo['signal'] != 'NEUTRAL':
                        best_strength = pinfo['strength']
                        best_pattern = (pname, pinfo, tf_name)
            
            # ---- NO ACTIONABLE PATTERN ----
            if best_pattern is None or best_strength < MIN_PATTERN_STRENGTH:
                continue
            
            stats['patterns_qualified'] += 1
            
            # ---- COMPUTE CONVICTION SCORE ----
            conviction, score_reasons = compute_conviction_score(
                best_pattern, trend_summary, sr_levels, rsi, all_patterns
            )
            
            pname, pinfo, tf = best_pattern
            now = datetime.now().strftime('%H:%M:%S')
            
            # Log every qualified pattern with its score
            # Determine the overall 3-minute SCENE
            scene_bullish = 0
            scene_bearish = 0
            for tf_name, tinfo in trend_summary.items():
                t = tinfo['trend']
                if 'uptrend' in t:
                    scene_bullish += 2 if 'strong' in t else 1
                elif 'downtrend' in t:
                    scene_bearish += 2 if 'strong' in t else 1
            if ema_trend == 'bullish':
                scene_bullish += 1
            else:
                scene_bearish += 1
            if rsi < 40:
                scene_bullish += 1  # oversold = likely to bounce up
            elif rsi > 60:
                scene_bearish += 1  # overbought = likely to drop
            
            if scene_bullish > scene_bearish + 1:
                scene = "🟢 BULLISH SCENE"
            elif scene_bearish > scene_bullish + 1:
                scene = "🔴 BEARISH SCENE"
            else:
                scene = "🟡 MIXED / CHOPPY"
            
            print(f"\n{'─'*60}")
            print(f"   {scene} (past 3min)  |  RSI: {rsi}  |  EMA: {ema_trend}")
            print(f"📊 [{now}] {pname} ({tf}) | {pinfo['signal']} | Conviction: {conviction}/100")
            print(f"   {current_pair} @ {current_price:.5f}")
            if sr_levels:
                print(f"   S/R: support={sr_levels.get('support', '?')} resistance={sr_levels.get('resistance', '?')}")
            print(f"   Score: {' + '.join(score_reasons)}")
            for tf_name, tinfo in trend_summary.items():
                print(f"   {tf_name:>4s}: {tinfo['trend']:>18s} ({tinfo['change']:+.4f}%) | Pressure: {tinfo['pressure']}%{' 📈' if tinfo['vol_spike'] else ''}")
            
            # ---- CONVICTION GATE: Only call LLM if score is high enough ----
            if conviction < MIN_CONVICTION_FOR_LLM:
                print(f"   ⏸️  Score {conviction} < {MIN_CONVICTION_FOR_LLM} threshold — holding fire")
                print(f"{'─'*60}")
                continue
            
            # ---- SEND TO GROQ (SNIPER SHOT) ----
            print(f"   🤖 Sending to Groq for analysis...")
            
            analysis_result = {
                'pair': current_pair,
                'price': current_price,
                'patterns': all_patterns,
                'trends': trend_summary,
                'best_pattern': {'name': pname, 'signal': pinfo['signal'], 'strength': best_strength, 'timeframe': tf},
                'rsi': rsi,
                'ema_trend': ema_trend,
                'sr_levels': sr_levels,
                'conviction': conviction,
                'score_reasons': score_reasons,
            }
            pattern_queue.put(analysis_result)
        
        except Exception as e:
            print(f"⚠️  Pattern scan error: {e}")


# ============================================================================
# LLM ANALYSIS THREAD (SNIPER MODE)
# ============================================================================
def llm_analysis_worker():
    """Background thread: calls Groq ONLY for qualified patterns, filters by confidence."""
    global last_signal_time
    
    print("🤖 LLM engine started (sniper mode — fires only on qualified patterns)")
    
    while True:
        try:
            analysis = pattern_queue.get(timeout=1)
            
            if not GROQ_API_KEY:
                print("   📊 Pattern qualified but LLM disabled (no API key)")
                continue
            
            # ---- BUILD 3-MINUTE PREDICTION PROMPT ----
            sr = analysis.get('sr_levels', {})
            prompt = f"""PREDICT THE NEXT 3 MINUTES for this pair:

PAIR: {analysis['pair']}
CURRENT PRICE: {analysis['price']:.5f}
TIME NOW: {datetime.now().strftime('%H:%M:%S')}

CURRENT TECHNICAL STATE:
  RSI(14): {analysis.get('rsi', 'N/A')}
  EMA: {analysis.get('ema_trend', 'N/A')} (EMA9 vs EMA21)
  Support: {sr.get('support', 'N/A')} ({sr.get('pct_from_support', '?')}% of range from support)
  Resistance: {sr.get('resistance', 'N/A')} ({sr.get('pct_from_resistance', '?')}% of range from resistance)  
  Near Support: {sr.get('near_support', False)} | Near Resistance: {sr.get('near_resistance', False)}
  Conviction Score: {analysis.get('conviction', 'N/A')}/100

PATTERN DETECTED: {analysis['best_pattern']['name']} ({analysis['best_pattern']['signal']}) — Strength: {analysis['best_pattern']['strength']}
  Timeframe: {analysis['best_pattern']['timeframe']}

MULTI-TIMEFRAME TRENDS:
"""
            for tf, tinfo in analysis['trends'].items():
                prompt += f"  {tf}: {tinfo['trend']} ({tinfo['change']:+.4f}%) | Pressure: {tinfo['pressure']}% | Vol spike: {'Yes' if tinfo['vol_spike'] else 'No'}\n"
            
            if len(analysis['patterns']) > 1:
                prompt += f"\nALL PATTERNS DETECTED:\n"
                for pname, pinfo in analysis['patterns'].items():
                    prompt += f"  - {pname}: {pinfo['signal']} (str: {pinfo['strength']})\n"
            
            prompt += f"""
YOUR TASK — PREDICT THE NEXT 3 MINUTES:
1. Where will price likely go in the next 3 minutes? UP or DOWN?
2. What is the predicted HIGH in the next 3 min? (consider resistance at {sr.get('resistance', '?')})
3. What is the predicted LOW in the next 3 min? (consider support at {sr.get('support', '?')})
4. Is there a gap between current price and the next S/R level? How big?
5. Will the current pattern hold or reverse within 3 minutes?
6. Given all this, should I CALL (price goes up) or PUT (price goes down) on a 1-minute expiry trade placed NOW?

Respond ONLY as JSON: {{"signal": "CALL"/"PUT"/"NEUTRAL", "probability": <0-100>, "predicted_high": <float>, "predicted_low": <float>, "direction": "up"/"down"/"sideways", "key_level": "<most important S/R and why>", "reasoning": "<what will happen next 3 min>"}}"""
            
            # ---- CALL GROQ ----
            stats['llm_queries'] += 1
            
            try:
                response_text = query_groq_api(prompt)
            except Exception as e:
                print(f"   ⚠️  Groq API error: {e}")
                print(f"{'─'*60}")
                continue
            
            # ---- PARSE STRUCTURED RESPONSE ----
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
                        raise ValueError("No JSON found in response")
                
                probability = int(signal_data.get('probability', 0))
                signal = signal_data.get('signal', 'NEUTRAL').upper()
                reasoning = signal_data.get('reasoning', '')
                predicted_high = signal_data.get('predicted_high', 0)
                predicted_low = signal_data.get('predicted_low', 0)
                direction = signal_data.get('direction', '?')
                key_level = signal_data.get('key_level', '')
                
            except (json.JSONDecodeError, ValueError) as parse_err:
                print(f"   ⚠️  Parse error: {parse_err}")
                print(f"   Raw: {response_text[:300]}")
                print(f"{'─'*60}")
                last_signal_time = time.time()
                continue
            
            # ---- CONFIDENCE GATE ----
            if probability >= MIN_AI_CONFIDENCE and signal in ('CALL', 'PUT'):
                stats['signals_fired'] += 1
                last_signal_time = time.time()
                
                signal_emoji = "🟢 CALL ↑" if signal == "CALL" else "🔴 PUT ↓"
                dir_emoji = "📈" if direction == 'up' else "📉" if direction == 'down' else "➡️"
                
                print(f"\n{'='*60}")
                print(f"🎯🎯🎯  TRADE SIGNAL #{stats['signals_fired']}  🎯🎯🎯")
                print(f"{'='*60}")
                print(f"   {signal_emoji}  |  Confidence: {probability}%")
                print(f"   Pair: {analysis['pair']}  |  NOW: {analysis['price']:.5f}")
                print(f"   {dir_emoji} NEXT 3 MIN PREDICTION:")
                print(f"      Predicted HIGH: {predicted_high}")
                print(f"      Predicted LOW:  {predicted_low}")
                print(f"      Direction:      {direction}")
                print(f"   Key Level: {key_level}")
                print(f"   Pattern: {analysis['best_pattern']['name']} ({analysis['best_pattern']['timeframe']})")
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
            print(f"⚠️  LLM worker error: {e}")
            import traceback
            traceback.print_exc()


# ============================================================================
# MAIN: LAUNCH PIPELINE
# ============================================================================
driver = None

try:
    print("🚀 QUOTEX AI SNIPER v5 (3-Min Predictive)")
    print("="*60)
    print(f"   Warmup:              {WARMUP_SECONDS // 60} minutes")
    print(f"   Prediction window:   NEXT 3 MINUTES (high/low/direction)")
    print(f"   Min conviction/LLM:  {MIN_CONVICTION_FOR_LLM}/100")
    print(f"   Min AI confidence:   {MIN_AI_CONFIDENCE}%")
    print(f"   Cooldown:            {TRADE_COOLDOWN_SECONDS}s")
    print(f"   Indicators:          RSI, EMA(9/21), S/R, Vol")
    print("="*60)
    
    print("\n🚀 Launching Chrome...")
    options = uc.ChromeOptions()
    options.add_argument('--disable-blink-features=AutomationControlled')
    options.set_capability('goog:loggingPrefs', {'performance': 'ALL'})
    
    driver = uc.Chrome(options=options, version_main=None)
    driver.maximize_window()
    driver.execute_cdp_cmd('Network.enable', {})
    
    print("✓ Browser ready")
    print("\n📍 Opening Quotex...")
    driver.get("https://qxbroker.com")
    
    print("\n⏳ Login, go to trading page, select your pair, then press ENTER...")
    input()
    
    pipeline_start_time = time.time()
    
    # ---- INJECT WEBSOCKET INTERCEPTOR ----
    print("\n🔧 Injecting interceptor...")
    try:
        driver.execute_script(JS_WEBSOCKET_INTERCEPTOR)
    except:
        pass
    
    # Try to hook existing connections
    hook_js = """
    (function() {
        var hooked = 0;
        for (var key in window) {
            try {
                var obj = window[key];
                if (obj && typeof obj === 'object') {
                    if (obj.engine && obj.engine.transport) {
                        var ws = obj.engine.transport.ws;
                        if (ws && ws instanceof WebSocket && !ws.__qx_direct_hooked) {
                            ws.__qx_direct_hooked = true;
                            ws.addEventListener('message', function(event) {
                                var data = event.data;
                                if (typeof data === 'string' && data !== '2' && data !== '3') {
                                    if (data.substring(0, 2) === '42') {
                                        try {
                                            var p = JSON.parse(data.substring(2));
                                            if (Array.isArray(p) && p.length >= 2) {
                                                window.__qx_buffer = window.__qx_buffer || [];
                                                window.__qx_buffer.push({type:'event',event:p[0],data:p[1],ts:Date.now()});
                                            }
                                        } catch(e){}
                                    }
                                }
                            });
                            hooked++;
                        }
                    }
                    if (obj.io && obj.io.engine && obj.io.engine.transport) {
                        var ws = obj.io.engine.transport.ws;
                        if (ws && !ws.__qx_direct_hooked) {
                            ws.__qx_direct_hooked = true;
                            ws.addEventListener('message', function(event) {
                                var data = event.data;
                                if (typeof data === 'string' && data !== '2' && data !== '3') {
                                    if (data.substring(0, 2) === '42') {
                                        try {
                                            var p = JSON.parse(data.substring(2));
                                            if (Array.isArray(p) && p.length >= 2) {
                                                window.__qx_buffer = window.__qx_buffer || [];
                                                window.__qx_buffer.push({type:'event',event:p[0],data:p[1],ts:Date.now()});
                                            }
                                        } catch(e){}
                                    }
                                }
                            });
                            hooked++;
                        }
                    }
                }
            } catch(e) {}
        }
        return hooked;
    })();
    """
    try:
        driver.execute_script(hook_js)
    except:
        pass
    
    # Start background threads
    threading.Thread(target=pattern_detection_worker, daemon=True).start()
    threading.Thread(target=llm_analysis_worker, daemon=True).start()
    
    warmup_mins = WARMUP_SECONDS // 60
    print(f"\n📊 SNIPER MODE ACTIVE")
    print(f"   Silently collecting ticks for {warmup_mins} minutes...")
    print(f"   Pattern scans begin after warmup completes.")
    print(f"   Only high-confidence (≥{MIN_AI_CONFIDENCE}%) signals will be shown.")
    print()
    
    # ---- MAIN LOOP: Silent tick collection ----
    ws_frame_count = 0
    last_status_time = time.time()
    pending_binary_event = None
    
    while True:
        # Poll JS buffer
        process_js_buffer(driver)
        
        # Parse Chrome performance logs
        try:
            logs = driver.get_log('performance')
        except:
            logs = []
        
        for log in logs:
            try:
                msg = json.loads(log['message'])
                method = msg.get('message', {}).get('method', '')
                
                if method == 'Network.webSocketFrameReceived':
                    ws_frame_count += 1
                    params = msg.get('message', {}).get('params', {})
                    response = params.get('response', {})
                    payload = response.get('payloadData', '')
                    
                    parsed_events = parse_chrome_ws_frame(payload)
                    
                    for event_name, event_data in parsed_events:
                        if event_name.startswith('__binary_header__'):
                            actual_event = event_name.split(':')[1] if ':' in event_name else 'unknown'
                            pending_binary_event = actual_event
                            continue
                        
                        if event_name == '__base64_json__' and pending_binary_event:
                            event_name = pending_binary_event
                            pending_binary_event = None
                        
                        tick = extract_tick_from_data(event_name, event_data)
                        if tick:
                            tick_memory.append(list(tick))
                            stats['total_ticks'] += 1
            except:
                pass
        
        # Periodic status (every 30 seconds, minimal)
        if time.time() - last_status_time > 30:
            elapsed = time.time() - pipeline_start_time
            elapsed_str = f"{int(elapsed//60)}m{int(elapsed%60)}s"
            
            if elapsed < WARMUP_SECONDS:
                remaining = (WARMUP_SECONDS - elapsed) / 60
                print(f"⏳ [{elapsed_str}] Warmup: {remaining:.1f}min left | {stats['total_ticks']} ticks")
            else:
                print(f"📡 [{elapsed_str}] Ticks: {stats['total_ticks']} | Patterns: {stats['patterns_detected']} (qualified: {stats['patterns_qualified']}) | Signals: {stats['signals_fired']} fired, {stats['signals_dropped']} dropped | LLM: {stats['llm_queries']}")
            
            last_status_time = time.time()
        
        time.sleep(0.05)

except KeyboardInterrupt:
    elapsed = time.time() - pipeline_start_time if pipeline_start_time else 0
    print(f"\n\n⏹ PIPELINE STOPPED after {int(elapsed//60)}m{int(elapsed%60)}s")
    print(f"   Ticks collected:     {stats['total_ticks']}")
    print(f"   Patterns detected:   {stats['patterns_detected']}")
    print(f"   Patterns qualified:  {stats['patterns_qualified']}")
    print(f"   LLM queries:         {stats['llm_queries']}")
    print(f"   Signals fired (≥{MIN_AI_CONFIDENCE}%): {stats['signals_fired']}")
    print(f"   Signals dropped:     {stats['signals_dropped']}")
except Exception as e:
    print(f"\n❌ Error: {e}")
    import traceback
    traceback.print_exc()
finally:
    if driver:
        driver.quit()
