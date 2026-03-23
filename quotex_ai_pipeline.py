#!/usr/bin/env python3
"""
Quotex AI Sniper v6 — Historical Candle Architecture
=====================================================
Matches tv_ai_pipeline.py architecture:
- NO warmup — analysis starts instantly from chart history
- Auto-detects active pair from Quotex DOM
- Auto-resets on pair/asset change (no script restart)
- Indicator-based signals (RSI, EMA, S/R, patterns)
- LLM history analysis on first load of each pair
"""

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
# CONFIGURATION
# ============================================================================
GROQ_API_KEY = os.getenv('GROQ_API_KEY', '')
GROQ_API_URL = "https://api.groq.com/openai/v1/chat/completions"

ANALYSIS_INTERVAL = 30            # Run analysis every 30 seconds
MIN_CONVICTION_FOR_LLM = 65       # Multi-factor score 0-100 to call LLM
MIN_PATTERN_STRENGTH = 80         # Only consider patterns with strength >= 80
MIN_AI_CONFIDENCE = 70            # Only show AI signals with confidence >= 70%
TRADE_COOLDOWN_SECONDS = 60       # Cooldown after a signal
MIN_CANDLES_FOR_ANALYSIS = 10     # Minimum candles needed to start analysis
TICK_MEMORY_SIZE = 5000           # Ticks for candle building fallback

# ============================================================================
# GLOBAL STATE
# ============================================================================
candle_store = {
    'candles': [],                # List of [ts, O, H, L, C, vol] lists
    'symbol': '',                 # Active pair name
    'last_update': 0,
}
tick_memory = deque(maxlen=TICK_MEMORY_SIZE)
live_price = {'price': 0, 'time': 0, 'symbol': ''}
pattern_queue = queue.Queue()
last_signal_time = 0
TARGET_PAIR = ''
history_analyzed = False          # Whether we've done LLM history analysis for current pair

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
    print("✅ Groq API configured")
else:
    print("⚠️  No GROQ_API_KEY found in .env - LLM analysis disabled")

SYSTEM_PROMPT = """You are an expert binary options trading AI for Quotex. Your job is to PREDICT THE NEXT 3 MINUTES.

CRITICAL RULES:
- You see REAL candle data (Open, High, Low, Close) — analyze the STRUCTURE.
- Identify: Is price trending or ranging? Near support or resistance? RSI overbought/oversold?
- Look for: breakouts, reversals, engulfing patterns, volume spikes, divergences.
- EXPLAIN WHY you think price will move in that direction. What specific evidence?
- Only signal CALL or PUT when you have clear evidence. Otherwise NEUTRAL.

Respond ONLY in this JSON format (no markdown, no extra text):
{"signal": "CALL" or "PUT" or "NEUTRAL", "probability": <int 0-100>, "predicted_high": <float>, "predicted_low": <float>, "direction": "up" or "down" or "sideways", "key_level": "<most important S/R level and why>", "reasoning": "<2-3 sentence explanation with specific candle/indicator evidence>"}"""

HISTORY_PROMPT = """You are an expert trading analyst. Analyze this pair's recent history and provide a brief market overview.

Given the candle data below, tell me:
1. What has this pair been doing in the last 10-15 minutes?
2. Is it trending or ranging? What direction?
3. Key support and resistance levels visible in the data
4. Current momentum and volatility assessment
5. What to watch for next (potential setups)

Keep your response concise (3-5 sentences). No JSON needed, just plain analysis."""

def query_groq_api(prompt, system_prompt=None):
    """Direct HTTP call to Groq API"""
    headers = {
        "Authorization": f"Bearer {GROQ_API_KEY}",
        "Content-Type": "application/json"
    }
    data = {
        "model": "openai/gpt-oss-20b",
        "messages": [
            {"role": "system", "content": system_prompt or SYSTEM_PROMPT},
            {"role": "user", "content": prompt}
        ],
        "temperature": 0.2,
        "max_tokens": 1024,
    }
    response = requests.post(GROQ_API_URL, headers=headers, json=data, timeout=30)
    response.raise_for_status()
    result = response.json()
    choice = result['choices'][0]
    # Some models return content in 'message.content', others wrap in 'message.reasoning_content'
    content = choice.get('message', {}).get('content', '')
    if not content:
        content = choice.get('message', {}).get('reasoning_content', '')
    if not content:
        # Fallback: stringify the whole message
        content = json.dumps(choice.get('message', {}))
    print(f"   📝 Raw LLM response: {content[:200]}")
    return content


# ============================================================================
# JAVASCRIPT: WebSocket Interceptor + Pair Detection + Chart History
# ============================================================================
JS_WEBSOCKET_INTERCEPTOR = """
(function() {
    if (window.__qx_interceptor_v3) return 'ALREADY_INSTALLED';
    window.__qx_interceptor_v3 = true;
    
    window.__qx_buffer = [];
    window.__qx_event_names = {};
    window.__qx_frame_count = 0;
    
    var OriginalWebSocket = window.WebSocket;
    var _origAddListener = EventTarget.prototype.addEventListener;
    
    function interceptMessage(event) {
        window.__qx_frame_count++;
        var data = event.data;
        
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
            else if (/^4[56]\\d*-/.test(data)) {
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
                window.__qx_buffer.push({type: 'binary_raw', event: window.__qx_pending_binary_event || 'unknown_binary', size: arr.length, ts: Date.now()});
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
                } catch(e) {}
            };
            reader.readAsArrayBuffer(data);
            window.__qx_pending_binary_event = null;
        }
        
        if (window.__qx_buffer.length > 500) {
            window.__qx_buffer = window.__qx_buffer.slice(-200);
        }
    }
    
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
    
    return 'INSTALLED_V3';
})();
"""

# JavaScript to detect the active pair from Quotex DOM
# Excludes generic page text like 'TRADING', 'DEPOSIT', 'ACCOUNT', etc.
JS_DETECT_PAIR = """
(function() {
    var EXCLUDES = ['TRADING', 'DEPOSIT', 'ACCOUNT', 'BALANCE', 'PROFIT', 'SIGNALS', 'LOGOUT', 'SETTINGS', 'HISTORY', 'SUPPORT', 'AMOUNT', 'PAYOUT', 'MARKET', 'DIGITAL', 'INVEST'];
    
    function isValidPair(txt) {
        if (!txt || txt.length < 5 || txt.length > 15) return false;
        txt = txt.toUpperCase().trim();
        if (EXCLUDES.indexOf(txt) > -1) return false;
        // Must contain at least one of these currency codes
        var currencies = ['USD', 'EUR', 'GBP', 'JPY', 'AUD', 'NZD', 'CAD', 'CHF', 'BTC', 'ETH', 'OTC'];
        var hasCurrency = false;
        for (var i = 0; i < currencies.length; i++) {
            if (txt.indexOf(currencies[i]) > -1) { hasCurrency = true; break; }
        }
        if (!hasCurrency) return false;
        // Must match pair pattern: letters, optional separator, letters
        return /^[A-Z]{3,6}[\\\\/_-]?[A-Z]{2,6}(_OTC)?$/.test(txt);
    }
    
    // Strategy 1: Look for active pair in visible top area elements
    var allEls = document.querySelectorAll('span, div, p, a, button');
    for (var i = 0; i < Math.min(allEls.length, 300); i++) {
        var el = allEls[i];
        var txt = el.textContent.trim();
        if (txt && isValidPair(txt)) {
            var rect = el.getBoundingClientRect();
            // Must be visible, in top part of page, and reasonably sized
            if (rect.top > 0 && rect.top < 200 && rect.width > 30 && rect.height > 10 && rect.height < 60) {
                return txt.toUpperCase();
            }
        }
    }
    
    // Strategy 2: Page title
    var title = document.title || '';
    var match = title.match(/([A-Z]{3,6}[\/_-]?[A-Z]{2,6}(_OTC)?)/i);
    if (match) {
        var candidate = match[1].toUpperCase();
        if (isValidPair(candidate)) return candidate;
    }
    
    return null;
})();
"""

# JavaScript to extract candle history from Quotex's chart engine
JS_EXTRACT_CHART_HISTORY = """
(function() {
    // Try to find the chart's internal candle data store
    var candles = [];
    
    // Strategy 1: Look for chart engine on window
    var keys = Object.keys(window);
    for (var i = 0; i < keys.length; i++) {
        try {
            var obj = window[keys[i]];
            if (obj && typeof obj === 'object' && obj.candles && Array.isArray(obj.candles)) {
                for (var j = 0; j < obj.candles.length; j++) {
                    var c = obj.candles[j];
                    if (c.open !== undefined && c.close !== undefined) {
                        candles.push([c.time || c.timestamp || c.ts, c.open, c.high, c.low, c.close, c.volume || 0]);
                    }
                }
                if (candles.length > 0) return JSON.stringify(candles);
            }
        } catch(e) {}
    }
    
    // Strategy 2: Check Vue/React component data stores
    try {
        var chartEls = document.querySelectorAll('canvas, [class*="chart"]');
        for (var i = 0; i < chartEls.length; i++) {
            var el = chartEls[i];
            var vueData = el.__vue__ || el.__vue_app__;
            if (vueData) {
                var data = vueData.$data || vueData.data;
                if (data && data.candles) {
                    return JSON.stringify(data.candles);
                }
            }
        }
    } catch(e) {}
    
    // Strategy 3: Look for TradingView-style datafeed
    try {
        if (window.tvWidget && window.tvWidget.chart) {
            var chart = window.tvWidget.chart();
            if (chart.getSeries) {
                var series = chart.getSeries();
                if (series && series.data) {
                    return JSON.stringify(series.data());
                }
            }
        }
    } catch(e) {}
    
    // Strategy 4: Search for any array with OHLC-like structure
    for (var i = 0; i < keys.length; i++) {
        try {
            var obj = window[keys[i]];
            if (obj && Array.isArray(obj) && obj.length > 10) {
                var sample = obj[0];
                if (sample && typeof sample === 'object' && 
                    (sample.open || sample.o) && (sample.close || sample.c)) {
                    for (var j = 0; j < obj.length; j++) {
                        var c = obj[j];
                        candles.push([
                            c.time || c.timestamp || c.ts || c.t,
                            c.open || c.o,
                            c.high || c.h,
                            c.low || c.l,
                            c.close || c.c,
                            c.volume || c.v || 0
                        ]);
                    }
                    if (candles.length > 0) return JSON.stringify(candles);
                }
            }
        } catch(e) {}
    }
    
    return null;
})();
"""

# JavaScript to poll the live price directly from the DOM UI
JS_GET_LIVE_PRICE = """
(function() {
    // Attempt multiple common class patterns for Quotex price elements
    var selectors = [
        '.current-price-block .price', 
        '.chart-current-price', 
        '.price-val',
        '[class*="current-price"]',
        '[class*="strike-price"]',
        '.call-btn .price',
        '.put-btn .price'
    ];
    for (var i = 0; i < selectors.length; i++) {
        var els = document.querySelectorAll(selectors[i]);
        for (var j = 0; j < els.length; j++) {
            var txt = (els[j].innerText || '').replace(/[^0-9.]/g, '');
            var val = parseFloat(txt);
            if (!isNaN(val) && val > 0 && txt.indexOf('.') > -1) {
                return val;
            }
        }
    }
    return null;
})();
"""

# ============================================================================
# ACTIVE PAIR DETECTION
# ============================================================================
def detect_active_pair(driver):
    """Auto-detect the active trading pair from Quotex's DOM."""
    # Strategy 1: JS DOM query (highly reliable with EXCLUDES)
    try:
        pair = driver.execute_script(JS_DETECT_PAIR)
        if pair and len(pair) >= 3:
            return pair.strip().upper().replace('/', '_')
    except Exception:
        pass
    
    # Strategy 2: Page title
    try:
        title = driver.title or ''
        match = re.search(r'([A-Z]{3,6}[/_-]?[A-Z]{2,6}(_OTC)?)', title.upper())
        if match:
            candidate = match.group(1).replace('/', '_').replace('\\', '_')
            # Don't blindly accept 'TRADING'
            if 'TRADING' not in candidate:
                return candidate
    except Exception:
        pass
        
    # Strategy 3: From candle store
    if candle_store['symbol']:
        return candle_store['symbol']
    
    # Strategy 3: From recent tick data (fallback)
    if tick_memory:
        last_tick = tick_memory[-1]
        if last_tick[0] and last_tick[0] != 'UNKNOWN':
            return str(last_tick[0]).upper()
    
    return None


# ============================================================================
# DATA EXTRACTION (tick-based, builds candles from ticks)
# ============================================================================
def extract_tick_from_data(event_name, data, msg_type=''):
    """Extract (pair, timestamp, price, direction) from various data formats."""
    if data is None:
        return None
    
def extract_ticks_from_data(event_name, data, msg_type=''):
    """Extract list of (pair, timestamp, price, direction) from various data formats."""
    if data is None:
        return []
    
    ticks = []
    
def extract_ticks_from_data(event_name, data, msg_type=''):
    """Extract list of (pair, timestamp, price, direction) from various data formats."""
    if data is None:
        return []
    
    ticks = []
    
    if isinstance(data, dict):
        # Look for nested arrays that could be history
        for list_key in ('history', 'candles', 'data', 'ticks', 'items'):
            if list_key in data and isinstance(data[list_key], list):
                if len(data[list_key]) > 10:  # Valid history array
                    extracted = extract_ticks_from_data(event_name, data[list_key], msg_type)
                    # If the root object had pair info, attach it to items that are missing it
                    pair_name = 'UNKNOWN'
                    for pkey in ('pair', 'asset', 'symbol', 'name', 'asset_name'):
                        if pkey in data and isinstance(data[pkey], str):
                            pair_name = data[pkey]
                            break
                    for t in extracted:
                        if t[0] in ('UNKNOWN', 'CANDLE') and pair_name != 'UNKNOWN':
                            ticks.append((pair_name, t[1], t[2], t[3]))
                        else:
                            ticks.append(t)
        if ticks:
            # We found nested array(s), return them
            return ticks
            
        # Normal single tick extraction
        price = None
        for key in ('price', 'close', 'value', 'c', 'ask', 'bid', 'last'):
            if key in data:
                try: price = float(data[key]); break
                except: continue
        
        if price and price > 0:
            timestamp = None
            for key in ('timestamp', 'time', 'ts', 't'):
                if key in data:
                    try:
                        ts_val = data[key]
                        if isinstance(ts_val, (int, float)):
                            timestamp = ts_val / 1000.0 if ts_val > 1e12 else float(ts_val)
                        break
                    except: continue
            if not timestamp: timestamp = time.time()
            
            pair = 'UNKNOWN'
            for key in ('pair', 'asset', 'symbol', 'name', 'asset_name', 'id'):
                if key in data and isinstance(data[key], str):
                    pair = data[key]; break
            direction = 1 if data.get('direction', data.get('dir', '')) in (1, '1', 'up', 'call', 'buy', True) else 0
            ticks.append((pair, timestamp, price, direction))
        
        elif 'open' in data and 'close' in data:
            try:
                price = float(data['close'])
                timestamp = data.get('timestamp', data.get('time', time.time()))
                if isinstance(timestamp, (int, float)) and timestamp > 1e12:
                    timestamp = timestamp / 1000.0
                pair = data.get('pair', data.get('asset', 'CANDLE'))
                direction = 1 if data['close'] >= data['open'] else 0
                ticks.append((pair, float(timestamp), price, direction))
            except: pass
            
    elif isinstance(data, list):
        if len(data) > 0 and isinstance(data[0], list):
            # It's a list of lists (e.g. array of historical candles)
            loaded_count = 0
            for item in data:
                if len(item) >= 5: # [time, open, high, low, close...]
                    try:
                        vals = [float(x) for x in item[:5]]
                        timestamp, o, h, l, c = vals
                        vol = float(item[5]) if len(item) > 5 else 0
                        if timestamp > 1e12: timestamp = timestamp / 1000.0
                        if c > 0: 
                            ticks.append(('FULL_CANDLE', timestamp, o, h, l, c, vol))
                            loaded_count += 1
                    except: pass
                elif len(item) >= 3: # [pair, time, price...]
                    try:
                        pair = str(item[0]) if isinstance(item[0], str) else 'UNKNOWN'
                        timestamp = float(item[1])
                        if timestamp > 1e12: timestamp = timestamp / 1000.0
                        price = float(item[2])
                        direction = int(item[3]) if len(item) > 3 else 0
                        if price > 0: 
                            ticks.append((pair, timestamp, price, direction))
                            loaded_count += 1
                    except: pass
            if loaded_count > 10:
                print(f"   📥 Extracted WS Array: {loaded_count} ticks/candles!")
        elif len(data) >= 5 and type(data[0]) in (int, float) and type(data[4]) in (int, float):
            # Single candle array [time, open, high, low, close]
            try:
                vals = [float(x) for x in data[:5]]
                timestamp, o, h, l, c = vals
                if timestamp > 1e12: timestamp = timestamp / 1000.0
                if c > 0: ticks.append(('CANDLE', timestamp, c, 1 if c >= o else 0))
            except: pass
        elif len(data) >= 3 and isinstance(data[0], str):
            # Single tick array [pair, time, price...]
            try:
                ticks.append((str(data[0]), float(data[1]) / 1000.0 if float(data[1]) > 1e12 else float(data[1]), float(data[2]), int(data[3]) if len(data) > 3 else 0))
            except: pass
        elif len(data) > 0 and isinstance(data[0], dict):
            # List of dicts
            for item in data:
                ticks.extend(extract_ticks_from_data(event_name, item, msg_type))
    
    return ticks


def process_js_buffer(driver):
    """Pull data from the JavaScript interceptor buffer and build candles from ticks."""
    global TARGET_PAIR
    ticks_count = 0
    try:
        raw = driver.execute_script("var buf=window.__qx_buffer||[];window.__qx_buffer=[];return JSON.stringify(buf);")
        if not raw or raw == '[]': return 0
        for item in json.loads(raw):
            ticks = extract_ticks_from_data(item.get('event', ''), item.get('data'), item.get('type', ''))
            
            # Auto-follow the history array if it's a massive burst
            if len(ticks) > 50:
                for t in ticks:
                    if t[0] and t[0] not in ('UNKNOWN', 'FULL_CANDLE', 'CANDLE'):
                        if TARGET_PAIR != t[0]:
                            print(f"\n🔄 [AUTO-FOLLOW] Massive tick burst detected! Switching pair {TARGET_PAIR} → {t[0]}")
                            TARGET_PAIR = t[0]
                            candle_store['candles'].clear()
                            candle_store['symbol'] = t[0]
                            tick_memory.clear()
                            global history_analyzed
                            history_analyzed = False
                        break
                        
            for tick in ticks:
                if len(tick) == 7 and tick[0] == 'FULL_CANDLE':
                    candle_store['candles'].append([tick[1], tick[2], tick[3], tick[4], tick[5], tick[6]])
                    stats['candles_loaded'] += 1
                    ticks_count += 1
                    continue
                    
                pair_name = str(tick[0]).upper()
                if TARGET_PAIR and pair_name not in ('UNKNOWN', 'CANDLE', TARGET_PAIR):
                    if TARGET_PAIR not in pair_name and pair_name not in TARGET_PAIR:
                        continue
                tick_memory.append(list(tick))
                stats['live_ticks'] += 1
                ticks_count += 1
                live_price['price'] = tick[2]; live_price['time'] = tick[1]; live_price['symbol'] = tick[0]
                
    except: pass
    
    # DOM fallback for Live Price (if WS ticks are encrypted binary structs)
    try:
        dom_price = driver.execute_script(JS_GET_LIVE_PRICE)
        if dom_price and TARGET_PAIR:
            now_ts = time.time()
            if not tick_memory or tick_memory[-1][2] != dom_price or (now_ts - tick_memory[-1][1] > 1.0):
                direction = 1 if not tick_memory or dom_price >= tick_memory[-1][2] else 0
                tick_memory.append([TARGET_PAIR, now_ts, float(dom_price), direction])
                stats['live_ticks'] += 1
                ticks_count += 1
                live_price['price'] = float(dom_price)
                live_price['time'] = now_ts
                live_price['symbol'] = TARGET_PAIR
    except: pass
    
    return ticks_count


def parse_chrome_ws_frame(payload):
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


def build_candles_from_ticks():
    """Build OHLC candles from tick memory (60-second candles)."""
    if len(tick_memory) < 10:
        return
    
    df = pd.DataFrame(list(tick_memory), columns=['pair', 'timestamp', 'price', 'direction'])
    df['datetime'] = pd.to_datetime(df['timestamp'], unit='s')
    df.set_index('datetime', inplace=True)
    
    resampled = df.resample('1min').agg({
        'price': ['first', 'max', 'min', 'last', 'count'],
    }).dropna()
    
    if len(resampled) < 1:
        return
    
    resampled.columns = ['open', 'high', 'low', 'close', 'volume']
    
    existing_ts = {c[0] for c in candle_store['candles']}
    added = 0
    for idx, row in resampled.iterrows():
        ts = idx.timestamp()
        if ts not in existing_ts and row['high'] >= row['low']:
            candle_store['candles'].append([ts, row['open'], row['high'], row['low'], row['close'], row['volume']])
            added += 1
    
    if added > 0:
        candle_store['candles'].sort(key=lambda x: x[0])
        candle_store['last_update'] = time.time()
        if len(candle_store['candles']) > 500:
            candle_store['candles'] = candle_store['candles'][-500:]
        stats['candles_loaded'] += added


def try_extract_chart_history(driver):
    """Try to extract pre-rendered candle history from Quotex's chart engine."""
    try:
        raw = driver.execute_script(JS_EXTRACT_CHART_HISTORY)
        if raw:
            candles = json.loads(raw)
            added = 0
            existing_ts = {c[0] for c in candle_store['candles']}
            for c in candles:
                if isinstance(c, list) and len(c) >= 5:
                    ts = float(c[0])
                    if ts > 1_000_000_000 and ts not in existing_ts:
                        candle_store['candles'].append([ts, float(c[1]), float(c[2]), float(c[3]), float(c[4]), float(c[5]) if len(c) > 5 else 0])
                        added += 1
            if added > 0:
                candle_store['candles'].sort(key=lambda x: x[0])
                candle_store['last_update'] = time.time()
                stats['candles_loaded'] += added
                return added
            elif len(candles) > 0:
                # Even if no new candles, update last_update to show we're connected
                candle_store['last_update'] = time.time()
                return 0
    except Exception as e:
        print(f"   ⚠️  Chart history extraction error: {e}")
    return 0


# ============================================================================
# TECHNICAL INDICATORS
# ============================================================================
def compute_rsi(closes, period=14):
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
    if len(prices) < period:
        return prices[-1] if len(prices) > 0 else 0
    multiplier = 2 / (period + 1)
    ema = prices[0]
    for p in prices[1:]:
        ema = (p - ema) * multiplier + ema
    return ema


def find_support_resistance(candle_df, lookback=20):
    if candle_df is None or len(candle_df) < 5:
        return {'support': 0, 'resistance': 0, 'near_support': False, 'near_resistance': False}
    recent = candle_df.tail(min(lookback, len(candle_df)))
    highs, lows = recent['high'].values, recent['low'].values
    current = recent['close'].iloc[-1]
    resistance, support = np.max(highs), np.min(lows)
    price_range = resistance - support
    if price_range == 0:
        return {'support': support, 'resistance': resistance, 'near_support': False, 'near_resistance': False}
    threshold = price_range * 0.15
    return {
        'support': round(support, 5), 'resistance': round(resistance, 5),
        'near_support': (current - support) < threshold,
        'near_resistance': (resistance - current) < threshold,
        'pct_from_support': round(((current - support) / price_range) * 100, 1),
        'pct_from_resistance': round(((resistance - current) / price_range) * 100, 1),
    }


# ============================================================================
# PATTERN DETECTION
# ============================================================================
def detect_patterns(candle_df, timeframe_name):
    if candle_df is None or len(candle_df) < 5:
        return {}
    detected = {}
    c1, c2, c3 = candle_df.iloc[-3], candle_df.iloc[-2], candle_df.iloc[-1]
    body = abs(c3['close'] - c3['open'])
    lower_shadow = min(c3['open'], c3['close']) - c3['low']
    upper_shadow = c3['high'] - max(c3['open'], c3['close'])
    if (c2['close'] < c2['open'] and c3['close'] > c3['open'] and c3['open'] < c2['close'] and c3['close'] > c2['open']):
        detected['Bullish Engulfing'] = {'signal': 'CALL', 'strength': 100, 'timeframe': timeframe_name}
    if (c2['close'] > c2['open'] and c3['close'] < c3['open'] and c3['open'] > c2['close'] and c3['close'] < c2['open']):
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
    return "sideways", round(pct_change, 4)


def compute_conviction_score(best_pattern, trend_info, sr_levels, rsi, all_patterns):
    score, reasons = 0, []
    pname, pinfo = best_pattern
    signal = pinfo['signal']
    ps = min(30, int(pinfo['strength'] * 0.30)); score += ps; reasons.append(f"Pattern({ps}/30)")
    ts = 0; trend, pct = trend_info
    if signal == 'CALL':
        if 'uptrend' in trend: ts = 20 if 'strong' in trend else 12
        elif 'downtrend' in trend: ts = 0
        else: ts = 5
    elif signal == 'PUT':
        if 'downtrend' in trend: ts = 20 if 'strong' in trend else 12
        elif 'uptrend' in trend: ts = 0
        else: ts = 5
    ts = min(25, ts); score += ts; reasons.append(f"Trend({ts}/25)")
    sr = 0
    if signal == 'CALL' and sr_levels.get('near_support'): sr = 20; reasons.append("S/R(20/20 near support)")
    elif signal == 'PUT' and sr_levels.get('near_resistance'): sr = 20; reasons.append("S/R(20/20 near resistance)")
    elif signal == 'CALL' and sr_levels.get('near_resistance'): sr = 0; reasons.append("S/R(0/20 CALL near resistance ⚠️)")
    elif signal == 'PUT' and sr_levels.get('near_support'): sr = 0; reasons.append("S/R(0/20 PUT near support ⚠️)")
    else: sr = 10; reasons.append("S/R(10/20 neutral)")
    score += sr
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
    aligned = sum(1 for p in all_patterns.values() if p['signal'] == signal)
    conflicting = sum(1 for p in all_patterns.values() if p['signal'] not in ('NEUTRAL', signal))
    if aligned >= 3 and conflicting == 0: mt = 10
    elif aligned >= 2 and conflicting == 0: mt = 7
    elif conflicting > aligned: mt = 0
    else: mt = 3
    score += mt; reasons.append(f"MTF({mt}/10 {aligned}agree/{conflicting}conflict)")
    return score, reasons


# ============================================================================
# LLM HISTORY ANALYSIS (runs once per pair change)
# ============================================================================
def run_history_analysis(symbol, df):
    global history_analyzed
    if not GROQ_API_KEY or history_analyzed:
        return
    try:
        recent = df.tail(30)
        candle_table = "Time | Open | High | Low | Close\n"
        for _, row in recent.iterrows():
            ts_str = datetime.fromtimestamp(row['timestamp']).strftime('%H:%M')
            candle_table += f"{ts_str} | {row['open']:.5f} | {row['high']:.5f} | {row['low']:.5f} | {row['close']:.5f}\n"
        prompt = f"Pair: {symbol}\n\nLast {len(recent)} candles:\n{candle_table}"
        print(f"\n{'='*60}")
        print(f"📋 HISTORY ANALYSIS — {symbol}")
        print(f"{'='*60}")
        response = query_groq_api(prompt, system_prompt=HISTORY_PROMPT)
        print(f"   {response}")
        print(f"{'='*60}\n")
        history_analyzed = True
        stats['llm_queries'] += 1
    except Exception as e:
        print(f"   ⚠️  History analysis error: {e}")


# ============================================================================
# ANALYSIS THREAD (indicator-based, like TV pipeline)
# ============================================================================
def analysis_worker():
    global last_signal_time
    print("🧠 Analysis engine started (candle-based, no warmup)")
    while True:
        time.sleep(ANALYSIS_INTERVAL)
        n_candles = len(candle_store['candles'])
        if n_candles < MIN_CANDLES_FOR_ANALYSIS:
            continue
        try:
            df = pd.DataFrame(candle_store['candles'], columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
            current_price = live_price['price'] if live_price['price'] > 0 else df['close'].iloc[-1]
            symbol = TARGET_PAIR or candle_store['symbol'] or live_price['symbol'] or 'CHART'
            closes = df['close'].values
            if not history_analyzed and n_candles >= 15:
                run_history_analysis(symbol, df)
            rsi = compute_rsi(closes, period=14)
            ema9 = compute_ema(closes, 9)
            ema21 = compute_ema(closes, 21)
            ema_trend = 'bullish' if ema9 > ema21 else 'bearish'
            sr_levels = find_support_resistance(df)
            tf_name = '1min'
            patterns = detect_patterns(df, tf_name)
            trend, pct_change = analyze_trend(df, lookback=10)
            vol_spike = False
            if len(df) > 5:
                vol_avg = df['volume'].tail(20).mean()
                vol_current = df['volume'].iloc[-1]
                vol_spike = vol_current > vol_avg * 1.5 if vol_avg > 0 else False
            stats['patterns_detected'] += len(patterns)
            now = datetime.now().strftime('%H:%M:%S')
            last_candle_time = datetime.fromtimestamp(df['timestamp'].iloc[-1]).strftime('%H:%M:%S')
            scene_bull = (1 if 'uptrend' in trend else 0) + (1 if ema_trend == 'bullish' else 0) + (1 if rsi < 40 else 0)
            scene_bear = (1 if 'downtrend' in trend else 0) + (1 if ema_trend == 'bearish' else 0) + (1 if rsi > 60 else 0)
            scene = "🟢 BULLISH" if scene_bull > scene_bear + 1 else "🔴 BEARISH" if scene_bear > scene_bull + 1 else "🟡 MIXED"
            pattern_names = ', '.join(patterns.keys()) if patterns else '—'
            sr = sr_levels
            print(f"\n{'─'*60}")
            print(f"📊 [{now}] {symbol} @ {current_price:.5f} | {scene}")
            print(f"   Trend: {trend} ({pct_change:+.4f}%) | RSI: {rsi} | EMA: {ema_trend}")
            print(f"   S/R: {sr.get('support','?')} — {sr.get('resistance','?')} | {'📈 VOL SPIKE!' if vol_spike else 'Vol: normal'}")
            print(f"   Candles: {n_candles} | Last: {last_candle_time} | Patterns: {pattern_names}")
            signal_type, signal_source, signal_strength, best_pattern = None, '', 0, None
            for pname, pinfo in patterns.items():
                if pinfo['strength'] > signal_strength and pinfo['signal'] != 'NEUTRAL':
                    signal_strength = pinfo['strength']
                    best_pattern = (pname, pinfo)
                    signal_type = pinfo['signal']
                    signal_source = f"Pattern: {pname}"
            if rsi <= 25:
                if signal_type is None or signal_type == 'CALL':
                    signal_type = 'CALL'; signal_source = f"RSI oversold ({rsi})"; signal_strength = max(signal_strength, 85)
                    print(f"   ⚡ RSI OVERSOLD at {rsi} — reversal likely!")
            elif rsi >= 75:
                if signal_type is None or signal_type == 'PUT':
                    signal_type = 'PUT'; signal_source = f"RSI overbought ({rsi})"; signal_strength = max(signal_strength, 85)
                    print(f"   ⚡ RSI OVERBOUGHT at {rsi} — pullback likely!")
            if len(closes) > 22:
                prev_ema9, prev_ema21 = compute_ema(closes[:-1], 9), compute_ema(closes[:-1], 21)
                if prev_ema9 <= prev_ema21 and ema9 > ema21:
                    signal_type = signal_type or 'CALL'; signal_source = signal_source or "EMA(9) crossed above EMA(21)"
                    signal_strength = max(signal_strength, 80); print(f"   ⚡ EMA BULLISH CROSSOVER!")
                elif prev_ema9 >= prev_ema21 and ema9 < ema21:
                    signal_type = signal_type or 'PUT'; signal_source = signal_source or "EMA(9) crossed below EMA(21)"
                    signal_strength = max(signal_strength, 80); print(f"   ⚡ EMA BEARISH CROSSOVER!")
            if sr.get('near_support') and 'uptrend' not in trend:
                print(f"   ⚡ Price near SUPPORT {sr['support']} — possible bounce")
                if signal_type is None: signal_type = 'CALL'; signal_source = f"At support {sr['support']}"; signal_strength = max(signal_strength, 70)
            elif sr.get('near_resistance') and 'downtrend' not in trend:
                print(f"   ⚡ Price near RESISTANCE {sr['resistance']} — possible rejection")
                if signal_type is None: signal_type = 'PUT'; signal_source = f"At resistance {sr['resistance']}"; signal_strength = max(signal_strength, 70)
            if signal_type and signal_strength >= 70:
                if best_pattern is None:
                    best_pattern = (signal_source, {'signal': signal_type, 'strength': signal_strength, 'timeframe': tf_name})
                conviction, score_reasons = compute_conviction_score(best_pattern, (trend, pct_change), sr_levels, rsi, patterns or {signal_source: best_pattern[1]})
                stats['patterns_qualified'] += 1
                print(f"   🎯 Signal: {signal_type} | Source: {signal_source} | Conviction: {conviction}/100")
                print(f"   Score: {' + '.join(score_reasons)}")
                if time.time() - last_signal_time < TRADE_COOLDOWN_SECONDS:
                    remaining = int(TRADE_COOLDOWN_SECONDS - (time.time() - last_signal_time))
                    print(f"   ⏸️  Cooldown: {remaining}s remaining"); print(f"{'─'*60}"); continue
                if conviction < MIN_CONVICTION_FOR_LLM:
                    print(f"   ⏸️  Score {conviction} < {MIN_CONVICTION_FOR_LLM} threshold — holding"); print(f"{'─'*60}"); continue
                print(f"   🤖 Sending to Groq for AI prediction...")
                recent = df.tail(20)
                candle_table = "Time | Open | High | Low | Close | Volume\n"
                for _, row in recent.iterrows():
                    ts_str = datetime.fromtimestamp(row['timestamp']).strftime('%H:%M')
                    candle_table += f"{ts_str} | {row['open']:.5f} | {row['high']:.5f} | {row['low']:.5f} | {row['close']:.5f} | {int(row['volume'])}\n"
                pname, pinfo = best_pattern
                prompt = f"""PREDICT THE NEXT 3 MINUTES for {symbol}:
CURRENT PRICE: {current_price:.5f} | CANDLES: {n_candles}

LAST 20 CANDLES (OHLCV):
{candle_table}
INDICATORS: RSI(14): {rsi} | EMA(9): {ema9:.5f} | EMA(21): {ema21:.5f} → {ema_trend}
  Support: {sr.get('support', '?')} | Resistance: {sr.get('resistance', '?')}
  Near Support: {sr.get('near_support', False)} | Near Resistance: {sr.get('near_resistance', False)}
  Trend: {trend} ({pct_change:+.4f}%) | Vol spike: {'YES' if vol_spike else 'No'}
SIGNAL: {signal_source} → {signal_type} (strength: {signal_strength})
CONVICTION: {conviction}/100 ({', '.join(score_reasons)})
Analyze the candle structure. Genuine move or fake-out? EXPLAIN WHY. Respond ONLY as JSON."""
                analysis = {'pair': symbol, 'price': current_price, 'rsi': rsi, 'ema_trend': ema_trend, 'sr_levels': sr_levels, 'conviction': conviction, 'best_pattern': best_pattern, 'trend': trend, 'vol_spike': vol_spike}
                pattern_queue.put((prompt, analysis))
            else:
                print(f"   ℹ️  No actionable signal — watching...")
            print(f"{'─'*60}")
        except Exception as e:
            print(f"⚠️  Analysis error: {e}")
            import traceback; traceback.print_exc()


# ============================================================================
# LLM THREAD
# ============================================================================
def llm_worker():
    global last_signal_time
    print("🤖 LLM engine started (fires only on qualified patterns)")
    while True:
        try:
            prompt, analysis = pattern_queue.get(timeout=1)
            if not GROQ_API_KEY:
                print("   📊 Pattern qualified but LLM disabled (no API key)"); continue
            stats['llm_queries'] += 1
            try:
                response_text = query_groq_api(prompt)
            except Exception as e:
                print(f"   ⚠️  Groq error: {e}"); last_signal_time = time.time(); continue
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
                    if json_match: signal_data = json.loads(json_match.group())
                    else: raise ValueError("No JSON found")
                probability = int(signal_data.get('probability', 0))
                signal = signal_data.get('signal', 'NEUTRAL').upper()
                reasoning = signal_data.get('reasoning', '')
                predicted_high = signal_data.get('predicted_high', 0)
                predicted_low = signal_data.get('predicted_low', 0)
                direction = signal_data.get('direction', '?')
                key_level = signal_data.get('key_level', '')
            except (json.JSONDecodeError, ValueError) as e:
                print(f"   ⚠️  Parse error: {e}"); last_signal_time = time.time(); continue
            if probability >= MIN_AI_CONFIDENCE and signal in ('CALL', 'PUT'):
                stats['signals_fired'] += 1; last_signal_time = time.time()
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
                stats['signals_dropped'] += 1; last_signal_time = time.time()
                print(f"   ❌ {signal} @ {probability}% — {reasoning}")
                print(f"{'─'*60}")
        except queue.Empty: continue
        except Exception as e: print(f"⚠️  LLM error: {e}")


# ============================================================================
# MAIN
# ============================================================================
driver = None

try:
    print("🚀 QUOTEX AI SNIPER v6 (Historical Candle Mode)")
    print("="*60)
    print(f"   Warmup:              NONE — instant analysis from candles")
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
    
    print("\n📍 Opening Quotex...")
    driver.get("https://qxbroker.com")
    print("\n⏳ Login, go to trading page, select your pair, then press ENTER...")
    input()
    
    # Inject interceptor
    print("\n🔧 Injecting interceptor...")
    try:
        driver.execute_script(JS_WEBSOCKET_INTERCEPTOR)
        print("   ✓ Interceptor active")
    except: pass
    
    # Diagnostic: Check what's available on the page
    print("\n🔍 Running diagnostics...")
    try:
        diag = driver.execute_script("""
        (function() {
            var info = {
                hasWebSocket: false,
                wsCount: 0,
                hasChartCanvas: false,
                hasPriceElement: false,
                windowKeys: Object.keys(window).length,
                socketIOFound: false
            };
            
            // Check for WebSocket
            for (var key in window) {
                try {
                    var obj = window[key];
                    if (obj && obj.engine && obj.engine.transport && obj.engine.transport.ws) {
                        info.hasWebSocket = true;
                        info.wsCount++;
                        info.socketIOFound = true;
                    }
                } catch(e) {}
            }
            
            // Check for chart canvas
            info.hasChartCanvas = document.querySelectorAll('canvas').length > 0;
            
            // Check for price element
            var priceSelectors = ['.current-price-block .price', '.chart-current-price', '.price-val'];
            for (var i = 0; i < priceSelectors.length; i++) {
                if (document.querySelector(priceSelectors[i])) {
                    info.hasPriceElement = true;
                    break;
                }
            }
            
            return info;
        })();
        """)
        print(f"   WebSocket found: {diag.get('hasWebSocket')} (count: {diag.get('wsCount')})")
        print(f"   Socket.IO found: {diag.get('socketIOFound')}")
        print(f"   Chart canvas: {diag.get('hasChartCanvas')}")
        print(f"   Price element: {diag.get('hasPriceElement')}")
        print(f"   Window objects: {diag.get('windowKeys')}")
    except Exception as e:
        print(f"   ⚠️  Diagnostic error: {e}")
    
    # Hook existing connections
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
                }
            } catch(e) {}
        }
        return hooked;
    })();
    """
    try: driver.execute_script(hook_js)
    except: pass
    
    # Auto-detect pair will happen in the main loop
    detected = detect_active_pair(driver)
    if detected:
        TARGET_PAIR = detected
        print(f"\n🎯 Active pair: {TARGET_PAIR}")
        print(f"   Switch pairs on Quotex — bot auto-follows!")
    else:
        print("\n🎯 Waiting for Quotex trading page to finish loading...")
        TARGET_PAIR = ''
    
    # Try to extract chart history
    print("\n📥 Attempting to load chart history...")
    hist_count = try_extract_chart_history(driver)
    if hist_count > 0:
        print(f"   ✓ Loaded {hist_count} historical candles from chart!")
    else:
        print(f"   ℹ️  No chart history extracted — will build candles from live ticks")
    
    # Start threads
    threading.Thread(target=analysis_worker, daemon=True).start()
    threading.Thread(target=llm_worker, daemon=True).start()
    
    print(f"\n📊 LIVE MODE — {TARGET_PAIR}")
    print(f"   Analysis every {ANALYSIS_INTERVAL}s once {MIN_CANDLES_FOR_ANALYSIS}+ candles available.")
    print()
    
    # Main loop state
    last_status_time = time.time()
    last_pair_check = time.time()
    last_candle_build = time.time()
    last_history_refresh = time.time()
    first_candle_log = False
    pending_binary_event = None
    
    while True:
        new_ticks = process_js_buffer(driver)
        
        # Periodically refresh chart history if no new ticks (every 30 seconds)
        if time.time() - last_history_refresh > 30:
            last_history_refresh = time.time()
            if new_ticks == 0 and len(tick_memory) < 10:
                hist_count = try_extract_chart_history(driver)
                if hist_count > 0:
                    print(f"   🔄 Refreshed {hist_count} candles from chart")
        
        # Parse Chrome performance logs for WebSocket frames
        try: logs = driver.get_log('performance')
        except: logs = []
        
        ws_frame_count = 0
        pending_binary_event = None
        
        for log in logs:
            try:
                msg = json.loads(log['message'])
                method = msg.get('message', {}).get('method', '')
                if method == 'Network.webSocketFrameReceived':
                    ws_frame_count += 1
                    params = msg.get('message', {}).get('params', {})
                    response = params.get('response', {})
                    payload = response.get('payloadData', '')
                    
                    # Skip heartbeats
                    if payload in ('2', '3', '40', '41'):
                        continue
                    
                    # Handle Socket.IO binary event header (451-)
                    if payload.startswith('451-'):
                        try:
                            json_data = json.loads(payload[4:])
                            if isinstance(json_data, list) and len(json_data) >= 1:
                                pending_binary_event = json_data[0]
                        except:
                            pass
                        continue
                    
                    # Handle base64-encoded binary data (live ticks!)
                    if pending_binary_event and len(payload) > 10 and not payload.startswith('4'):
                        try:
                            decoded = base64.b64decode(payload)
                            if decoded[0] == 0x04:
                                decoded = decoded[1:]
                            json_str = decoded.decode('utf-8')
                            tick_data = json.loads(json_str)
                            
                            if isinstance(tick_data, list) and len(tick_data) > 0:
                                for tick_array in tick_data:
                                    if isinstance(tick_array, list) and len(tick_array) >= 3:
                                        pair = str(tick_array[0])
                                        timestamp = float(tick_array[1])
                                        price = float(tick_array[2])
                                        direction = int(tick_array[3]) if len(tick_array) > 3 else 0
                                        
                                        # Normalize pair names for comparison (EURAUD_OTC vs EURAUD_otc)
                                        pair_normalized = pair.upper().replace('_', '').replace('-', '')
                                        target_normalized = TARGET_PAIR.upper().replace('_', '').replace('-', '') if TARGET_PAIR else ''
                                        
                                        # Skip if we have a target pair and this doesn't match
                                        if TARGET_PAIR and pair_normalized not in ('UNKNOWN', 'CANDLE'):
                                            if target_normalized not in pair_normalized and pair_normalized not in target_normalized:
                                                continue
                                        
                                        tick_memory.append([pair, timestamp, price, direction])
                                        stats['live_ticks'] += 1
                                        live_price['price'] = price
                                        live_price['time'] = timestamp
                                        live_price['symbol'] = pair
                            
                            pending_binary_event = None
                        except:
                            pass
                        continue
                    
                    # Handle regular Socket.IO events (42[...])
                    parsed_events = parse_chrome_ws_frame(payload)
                    
                    # Debug: Log ALL events to see what's coming through
                    for ev_name, ev_data in parsed_events:
                        # Skip heartbeats
                        if ev_name in ('2', '3', '40', '41'):
                            continue
                        # Log everything else
                        data_preview = str(ev_data)[:150] if ev_data else "None"
                        print(f"   🔍 [WS] {ev_name} | {data_preview}")
                    
                    for event_name, event_data in parsed_events:
                        if event_name.startswith('__binary_header__'):
                            actual_event = event_name.split(':')[1] if ':' in event_name else 'unknown'
                            pending_binary_event = actual_event; continue
                        if event_name == '__base64_json__' and pending_binary_event:
                            event_name = pending_binary_event; pending_binary_event = None
                        ticks = extract_ticks_from_data(event_name, event_data)
                        
                        # DEBUG for live ticks
                        if "instruments" in event_name.lower() or "tick" in event_name.lower() or "quote" in event_name.lower() or "update" in event_name.lower():
                            if not ticks:
                                print(f"   🔍 [DEBUG WS MISSED] Event: {event_name} | Data: {str(event_data)[:300]}")
                        
                        # Auto-follow the history array if it's a massive burst
                        if len(ticks) > 50:
                            for t in ticks:
                                if t[0] and t[0] not in ('UNKNOWN', 'FULL_CANDLE', 'CANDLE'):
                                    if TARGET_PAIR != t[0]:
                                        print(f"\n🔄 [AUTO-FOLLOW] Massive WS array detected! Switching pair {TARGET_PAIR} → {t[0]}")
                                        TARGET_PAIR = t[0]
                                        candle_store['candles'].clear()
                                        candle_store['symbol'] = t[0]
                                        tick_memory.clear()
                                        history_analyzed = False
                                    break
                                    
                        for tick in ticks:
                            if len(tick) == 7 and tick[0] == 'FULL_CANDLE':
                                candle_store['candles'].append([tick[1], tick[2], tick[3], tick[4], tick[5], tick[6]])
                                stats['candles_loaded'] += 1
                                continue
                                
                            pair_name = str(tick[0]).upper()
                            if TARGET_PAIR and pair_name not in ('UNKNOWN', 'CANDLE', TARGET_PAIR):
                                if TARGET_PAIR not in pair_name and pair_name not in TARGET_PAIR:
                                    continue
                            tick_memory.append(list(tick)); stats['live_ticks'] += 1
                            live_price['price'] = tick[2]; live_price['time'] = tick[1]; live_price['symbol'] = tick[0]
            except: pass
        
        # Build candles from ticks every 10 seconds
        if time.time() - last_candle_build > 10:
            last_candle_build = time.time()
            build_candles_from_ticks()
        
        # Status report every 10 seconds
        if time.time() - last_status_time > 10:
            last_status_time = time.time()
            n = len(candle_store['candles'])
            ticks = len(tick_memory)
            patterns = stats['patterns_detected']
            signals = stats['signals_fired']
            llm_calls = stats['llm_queries']
            
            # Debug: Show WebSocket activity
            if ws_frame_count > 0:
                print(f"   🔍 [DEBUG] Captured {ws_frame_count} WS frames in last 10s")
            
            # Check if data is stale
            if n > 0:
                last_candle_ts = candle_store['candles'][-1][0]
                age_seconds = time.time() - last_candle_ts
                age_minutes = int(age_seconds / 60)
                
                if age_minutes > 2:
                    print(f"📡 [{datetime.now().strftime('%H:%M:%S')}] {TARGET_PAIR}: {n} candles | ⚠️ DATA STALE ({age_minutes}m old) | Ticks: {ticks} | Pat: {patterns} | Sig: {signals} | LLM: {llm_calls}")
                else:
                    print(f"📡 [{datetime.now().strftime('%H:%M:%S')}] {TARGET_PAIR}: {n} candles | waiting... | Pat: {patterns} | Sig: {signals} | LLM: {llm_calls}")
            else:
                print(f"📡 [{datetime.now().strftime('%H:%M:%S')}] {TARGET_PAIR}: No candles yet | Ticks: {ticks}")
        
        # Log first candle batch
        n = len(candle_store['candles'])
        if n >= MIN_CANDLES_FOR_ANALYSIS and not first_candle_log:
            first_candle_log = True
            now = datetime.now().strftime('%H:%M:%S')
            print(f"🟢 [{now}] {n} candles ready — analysis will begin!")
        
        # Auto-detect pair changes every 2 seconds
        if time.time() - last_pair_check > 2:
            last_pair_check = time.time()
            new_pair = detect_active_pair(driver)
            if new_pair and new_pair != TARGET_PAIR:
                old = TARGET_PAIR; TARGET_PAIR = new_pair
                candle_store['symbol'] = new_pair
                
                # Only reset history if this is an actual pair switch, not initial detection
                if old:
                    candle_store['candles'].clear()
                    tick_memory.clear(); history_analyzed = False
                    stats['candles_loaded'] = 0; stats['live_ticks'] = 0
                    stats['patterns_detected'] = 0; stats['patterns_qualified'] = 0
                    first_candle_log = False
                    while not pattern_queue.empty():
                        try: pattern_queue.get_nowait()
                        except: break
                    now = datetime.now().strftime('%H:%M:%S')
                    print(f"\n{'='*60}")
                    print(f"🔄 [{now}] PAIR CHANGED: {old} → {TARGET_PAIR}")
                    print(f"   Loading new data...")
                    print(f"{'='*60}\n")
                else:
                    now = datetime.now().strftime('%H:%M:%S')
                    print(f"\n🎯 [{now}] Initial auto-detect locked onto: {TARGET_PAIR}")
                    hist_count = try_extract_chart_history(driver)
                    if hist_count > 0:
                        print(f"   ✓ Loaded {hist_count} historical candles for {TARGET_PAIR}")
        
        # Status every 10 seconds
        if time.time() - last_status_time > 10:
            last_status_time = time.time()
            n = len(candle_store['candles'])
            now = datetime.now().strftime('%H:%M:%S')
            lp = f"{live_price['price']:.5f}" if live_price['price'] > 0 else "waiting..."
            if n < MIN_CANDLES_FOR_ANALYSIS:
                print(f"📥 [{now}] {TARGET_PAIR}: {n} candles (need {MIN_CANDLES_FOR_ANALYSIS}) | Ticks: {stats['live_ticks']} | Price: {lp}")
            else:
                print(f"📡 [{now}] {TARGET_PAIR}: {n} candles | {lp} | Pat: {stats['patterns_qualified']} | Sig: {stats['signals_fired']} | LLM: {stats['llm_queries']}")
        
        time.sleep(0.05)

except KeyboardInterrupt:
    print(f"\n\n⏹ STOPPED")
    print(f"   Candles loaded:      {stats['candles_loaded']}")
    print(f"   Live ticks:          {stats['live_ticks']}")
    print(f"   Patterns qualified:  {stats['patterns_qualified']}")
    print(f"   LLM queries:         {stats['llm_queries']}")
    print(f"   Signals fired:       {stats['signals_fired']}")
except Exception as e:
    print(f"\n❌ Error: {e}")
    import traceback; traceback.print_exc()
finally:
    if driver: driver.quit()
