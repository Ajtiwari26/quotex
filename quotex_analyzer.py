#!/usr/bin/env python3
"""
Quotex Analyzer v7 — Full Analysis Pipeline (Persistent Browser)
================================================================
Connects to existing Chrome (chrome_launcher.py) and runs full analysis:
- Multi-timeframe candle building (30s, 1min, 3min, 5min)
- Pattern detection & conviction scoring
- RSI, EMA, S/R technical indicators
- LLM-powered trade signals & history analysis
- Rich output matching old pipeline format
"""

import time, json, base64, os, re, threading, queue, sys
from collections import deque
from datetime import datetime
from selenium import webdriver
from selenium.webdriver.chrome.options import Options as ChromeOptions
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
DEBUGGER_PORT = 9222

ANALYSIS_INTERVAL = 30
MIN_CONVICTION_FOR_LLM = 65
MIN_PATTERN_STRENGTH = 80
MIN_AI_CONFIDENCE = 70
TRADE_COOLDOWN_SECONDS = 60
MIN_CANDLES_FOR_ANALYSIS = 3
TICK_MEMORY_SIZE = 5000
WARMUP_SECONDS = 0  # No warmup — instant from candles
PATTERN_SCAN_INTERVAL = 10

TIMEFRAMES = {'30s': '30s', '1min': '1min', '3min': '3min', '5min': '5min'}
TRADE_TIMEFRAME = '1min'

# ============================================================================
# GLOBAL STATE
# ============================================================================
candle_store = {'candles': [], 'symbol': '', 'last_update': 0}
tick_memory = deque(maxlen=TICK_MEMORY_SIZE)
live_price = {'price': 0, 'time': 0, 'symbol': ''}
pattern_queue = queue.Queue()
last_signal_time = 0
TARGET_PAIR = ''
history_analyzed = False
pipeline_start_time = 0

stats = {
    'candles_loaded': 0, 'live_ticks': 0, 'total_ticks': 0,
    'patterns_detected': 0, 'patterns_qualified': 0,
    'llm_queries': 0, 'signals_fired': 0, 'signals_dropped': 0,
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
1. What has this pair been doing in the last 30-60 minutes?
2. Is it trending or ranging? What direction?
3. Key support and resistance levels visible in the data
4. Current momentum and volatility assessment
5. What to watch for next (potential setups)
6. What should happen in the next 5 minutes and 3 minutes based on this data?

Keep your response concise (5-7 sentences). No JSON needed, just plain analysis."""

def query_groq_api(prompt, system_prompt=None):
    headers = {"Authorization": f"Bearer {GROQ_API_KEY}", "Content-Type": "application/json"}
    data = {
        "model": "openai/gpt-oss-20b",
        "messages": [
            {"role": "system", "content": system_prompt or SYSTEM_PROMPT},
            {"role": "user", "content": prompt}
        ],
        "temperature": 0.2, "max_tokens": 1024,
    }
    response = requests.post(GROQ_API_URL, headers=headers, json=data, timeout=30)
    response.raise_for_status()
    result = response.json()
    choice = result['choices'][0]
    content = choice.get('message', {}).get('content', '')
    if not content:
        content = choice.get('message', {}).get('reasoning_content', '')
    if not content:
        content = json.dumps(choice.get('message', {}))
    print(f"   📝 Raw LLM response: {content[:200]}")
    return content

# ============================================================================
# JAVASCRIPT INJECTION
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

JS_DETECT_PAIR = """
(function() {
    var EXCLUDES = ['TRADING', 'DEPOSIT', 'ACCOUNT', 'BALANCE', 'PROFIT', 'SIGNALS', 'LOGOUT', 'SETTINGS', 'HISTORY', 'SUPPORT', 'AMOUNT', 'PAYOUT', 'MARKET', 'DIGITAL', 'INVEST'];
    function isValidPair(txt) {
        if (!txt || txt.length < 5 || txt.length > 15) return false;
        txt = txt.toUpperCase().trim();
        if (EXCLUDES.indexOf(txt) > -1) return false;
        var currencies = ['USD', 'EUR', 'GBP', 'JPY', 'AUD', 'NZD', 'CAD', 'CHF', 'BTC', 'ETH', 'OTC'];
        var hasCurrency = false;
        for (var i = 0; i < currencies.length; i++) {
            if (txt.indexOf(currencies[i]) > -1) { hasCurrency = true; break; }
        }
        if (!hasCurrency) return false;
        return /^[A-Z]{3,6}[\\\\/_-]?[A-Z]{2,6}(_OTC)?$/.test(txt);
    }
    var allEls = document.querySelectorAll('span, div, p, a, button');
    for (var i = 0; i < Math.min(allEls.length, 300); i++) {
        var el = allEls[i];
        var txt = el.textContent.trim();
        if (txt && isValidPair(txt)) {
            var rect = el.getBoundingClientRect();
            if (rect.top > 0 && rect.top < 200 && rect.width > 30 && rect.height > 10 && rect.height < 60) {
                return txt.toUpperCase();
            }
        }
    }
    var title = document.title || '';
    var match = title.match(/([A-Z]{3,6}[\\/_ -]?[A-Z]{2,6}(_OTC)?)/i);
    if (match) { var c = match[1].toUpperCase(); if (isValidPair(c)) return c; }
    return null;
})();
"""

JS_EXTRACT_CHART_HISTORY = """
(function() {
    var candles = [];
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
    try {
        var chartEls = document.querySelectorAll('canvas, [class*="chart"]');
        for (var i = 0; i < chartEls.length; i++) {
            var el = chartEls[i];
            var vueData = el.__vue__ || el.__vue_app__;
            if (vueData) {
                var data = vueData.$data || vueData.data;
                if (data && data.candles) return JSON.stringify(data.candles);
            }
        }
    } catch(e) {}
    for (var i = 0; i < keys.length; i++) {
        try {
            var obj = window[keys[i]];
            if (obj && Array.isArray(obj) && obj.length > 10) {
                var sample = obj[0];
                if (sample && typeof sample === 'object' && (sample.open || sample.o) && (sample.close || sample.c)) {
                    for (var j = 0; j < obj.length; j++) {
                        var c = obj[j];
                        candles.push([c.time||c.timestamp||c.ts||c.t, c.open||c.o, c.high||c.h, c.low||c.l, c.close||c.c, c.volume||c.v||0]);
                    }
                    if (candles.length > 0) return JSON.stringify(candles);
                }
            }
        } catch(e) {}
    }
    return null;
})();
"""

JS_GET_LIVE_PRICE = """
(function() {
    var selectors = ['.current-price-block .price', '.chart-current-price', '.price-val',
        '[class*="current-price"]', '[class*="strike-price"]', '.call-btn .price', '.put-btn .price'];
    for (var i = 0; i < selectors.length; i++) {
        var els = document.querySelectorAll(selectors[i]);
        for (var j = 0; j < els.length; j++) {
            var txt = (els[j].innerText || '').replace(/[^0-9.]/g, '');
            var val = parseFloat(txt);
            if (!isNaN(val) && val > 0 && txt.indexOf('.') > -1) return val;
        }
    }
    return null;
})();
"""

HOOK_JS = """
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

# ============================================================================
# DATA EXTRACTION
# ============================================================================
def detect_active_pair(driver):
    try:
        pair = driver.execute_script(JS_DETECT_PAIR)
        if pair and len(pair) >= 3:
            return pair.strip().upper().replace('/', '_')
    except: pass
    try:
        title = driver.title or ''
        match = re.search(r'([A-Z]{3,6}[/_-]?[A-Z]{2,6}(_OTC)?)', title.upper())
        if match:
            candidate = match.group(1).replace('/', '_').replace('\\', '_')
            if 'TRADING' not in candidate: return candidate
    except: pass
    if candle_store['symbol']: return candle_store['symbol']
    if tick_memory:
        last_tick = tick_memory[-1]
        if last_tick[0] and last_tick[0] != 'UNKNOWN': return str(last_tick[0]).upper()
    return None


def extract_tick_from_data(event_name, data, msg_type=''):
    if data is None: return None
    if isinstance(data, dict):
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
                if key in data and isinstance(data[key], str): pair = data[key]; break
            direction = 1 if data.get('direction', data.get('dir', '')) in (1, '1', 'up', 'call', 'buy', True) else 0
            return (pair, timestamp, price, direction)
        if 'open' in data and 'close' in data:
            try:
                price = float(data['close'])
                timestamp = data.get('timestamp', data.get('time', time.time()))
                if isinstance(timestamp, (int, float)) and timestamp > 1e12: timestamp = timestamp / 1000.0
                pair = data.get('pair', data.get('asset', 'CANDLE'))
                direction = 1 if data['close'] >= data['open'] else 0
                return (pair, float(timestamp), price, direction)
            except: pass
    elif isinstance(data, list):
        if len(data) > 0 and isinstance(data[0], list):
            item = data[0]
            if len(item) >= 3:
                try:
                    pair = str(item[0]) if isinstance(item[0], str) else 'UNKNOWN'
                    ts = float(item[1])
                    if ts > 1e12: ts = ts / 1000.0
                    price = float(item[2])
                    d = int(item[3]) if len(item) > 3 else 0
                    if price > 0: return (pair, ts, price, d)
                except: pass
        elif len(data) >= 3 and isinstance(data[0], str):
            try: return (str(data[0]), float(data[1]) / 1000.0 if float(data[1]) > 1e12 else float(data[1]), float(data[2]), int(data[3]) if len(data) > 3 else 0)
            except: pass
        elif len(data) >= 5:
            try:
                vals = [float(x) for x in data[:5]]
                ts, o, h, l, c = vals
                if ts > 1e12: ts = ts / 1000.0
                if c > 0: return ('CANDLE', ts, c, 1 if c >= o else 0)
            except: pass
        elif len(data) > 0 and isinstance(data[0], dict):
            return extract_tick_from_data(event_name, data[0], msg_type)
    return None


def extract_ticks_from_data(event_name, data, msg_type=''):
    if data is None: return []
    ticks = []
    if isinstance(data, dict):
        for list_key in ('history', 'candles', 'data', 'ticks', 'items'):
            if list_key in data and isinstance(data[list_key], list) and len(data[list_key]) > 10:
                extracted = extract_ticks_from_data(event_name, data[list_key], msg_type)
                pair_name = 'UNKNOWN'
                for pkey in ('pair', 'asset', 'symbol', 'name', 'asset_name'):
                    if pkey in data and isinstance(data[pkey], str): pair_name = data[pkey]; break
                for t in extracted:
                    if t[0] in ('UNKNOWN', 'CANDLE') and pair_name != 'UNKNOWN':
                        ticks.append((pair_name, t[1], t[2], t[3]))
                    else: ticks.append(t)
        if ticks: return ticks
        tick = extract_tick_from_data(event_name, data, msg_type)
        if tick: ticks.append(tick)
    elif isinstance(data, list):
        if len(data) > 0 and isinstance(data[0], list):
            loaded = 0
            for item in data:
                if len(item) >= 5:
                    try:
                        vals = [float(x) for x in item[:5]]
                        ts, o, h, l, c = vals
                        vol = float(item[5]) if len(item) > 5 else 0
                        if ts > 1e12: ts = ts / 1000.0
                        if c > 0: ticks.append(('FULL_CANDLE', ts, o, h, l, c, vol)); loaded += 1
                    except: pass
                elif len(item) >= 3:
                    try:
                        pair = str(item[0]) if isinstance(item[0], str) else 'UNKNOWN'
                        ts = float(item[1])
                        if ts > 1e12: ts = ts / 1000.0
                        price = float(item[2])
                        d = int(item[3]) if len(item) > 3 else 0
                        if price > 0: ticks.append((pair, ts, price, d)); loaded += 1
                    except: pass
            if loaded > 10: print(f"   📥 Extracted WS Array: {loaded} ticks/candles!")
        elif len(data) >= 5 and type(data[0]) in (int, float):
            try:
                vals = [float(x) for x in data[:5]]
                ts, o, h, l, c = vals
                if ts > 1e12: ts = ts / 1000.0
                if c > 0: ticks.append(('CANDLE', ts, c, 1 if c >= o else 0))
            except: pass
        elif len(data) >= 3 and isinstance(data[0], str):
            try: ticks.append((str(data[0]), float(data[1]) / 1000.0 if float(data[1]) > 1e12 else float(data[1]), float(data[2]), int(data[3]) if len(data) > 3 else 0))
            except: pass
        elif len(data) > 0 and isinstance(data[0], dict):
            for item in data: ticks.extend(extract_ticks_from_data(event_name, item, msg_type))
    return ticks


def process_js_buffer(driver):
    global TARGET_PAIR, history_analyzed
    ticks_count = 0
    try:
        raw = driver.execute_script("var buf=window.__qx_buffer||[];window.__qx_buffer=[];return JSON.stringify(buf);")
        if not raw or raw == '[]': return 0
        for item in json.loads(raw):
            ticks = extract_ticks_from_data(item.get('event', ''), item.get('data'), item.get('type', ''))
            if len(ticks) > 50:
                for t in ticks:
                    if t[0] and t[0] not in ('UNKNOWN', 'FULL_CANDLE', 'CANDLE'):
                        if TARGET_PAIR != t[0]:
                            print(f"\n🔄 [AUTO-FOLLOW] Tick burst! Switching {TARGET_PAIR} → {t[0]}")
                            TARGET_PAIR = t[0]; candle_store['candles'].clear()
                            candle_store['symbol'] = t[0]; tick_memory.clear(); history_analyzed = False
                        break
            for tick in ticks:
                if len(tick) == 7 and tick[0] == 'FULL_CANDLE':
                    candle_store['candles'].append([tick[1], tick[2], tick[3], tick[4], tick[5], tick[6]])
                    stats['candles_loaded'] += 1; ticks_count += 1; continue
                pair_name = str(tick[0]).upper()
                if TARGET_PAIR and pair_name not in ('UNKNOWN', 'CANDLE', TARGET_PAIR):
                    if TARGET_PAIR not in pair_name and pair_name not in TARGET_PAIR: continue
                tick_memory.append(list(tick))
                stats['live_ticks'] += 1; stats['total_ticks'] += 1; ticks_count += 1
                live_price['price'] = tick[2]; live_price['time'] = tick[1]; live_price['symbol'] = tick[0]
    except: pass
    try:
        dom_price = driver.execute_script(JS_GET_LIVE_PRICE)
        if dom_price and TARGET_PAIR:
            now_ts = time.time()
            if not tick_memory or tick_memory[-1][2] != dom_price or (now_ts - tick_memory[-1][1] > 1.0):
                direction = 1 if not tick_memory or dom_price >= tick_memory[-1][2] else 0
                tick_memory.append([TARGET_PAIR, now_ts, float(dom_price), direction])
                stats['live_ticks'] += 1; stats['total_ticks'] += 1; ticks_count += 1
                live_price['price'] = float(dom_price); live_price['time'] = now_ts; live_price['symbol'] = TARGET_PAIR
    except: pass
    return ticks_count


def parse_chrome_ws_frame(payload):
    results = []
    if not payload or len(payload) < 2: return results
    if payload in ('2', '3', '40', '41'): return results
    if payload.startswith('42'):
        try:
            json_data = json.loads(payload[2:])
            if isinstance(json_data, list) and len(json_data) >= 2: results.append((json_data[0], json_data[1]))
        except:
            try:
                match = re.match(r'^42(/[^,]*),(.+)$', payload)
                if match:
                    json_data = json.loads(match.group(2))
                    if isinstance(json_data, list) and len(json_data) >= 2: results.append((json_data[0], json_data[1]))
            except: pass
    elif payload.startswith('43'):
        try:
            rest = payload[2:]; bracket_idx = rest.find('[')
            if bracket_idx >= 0:
                json_data = json.loads(rest[bracket_idx:])
                if isinstance(json_data, list) and len(json_data) >= 1: results.append(('__ack__', json_data[0]))
        except: pass
    elif re.match(r'^4[56]\d*-', payload):
        try:
            dash_idx = payload.index('-'); json_data = json.loads(payload[dash_idx + 1:])
            if isinstance(json_data, list) and len(json_data) >= 1:
                results.append(('__binary_header__:' + str(json_data[0]), json_data[1] if len(json_data) > 1 else None))
        except: pass
    elif len(payload) > 3:
        try:
            padded = payload; missing = len(padded) % 4
            if missing: padded += '=' * (4 - missing)
            decoded = base64.b64decode(padded)
            try:
                text = decoded.decode('utf-8')
                stripped = text.lstrip('\x00\x01\x02\x03\x04\x05\x06')
                if stripped:
                    json_data = json.loads(stripped); results.append(('__base64_json__', json_data))
            except: pass
        except: pass
    return results

# ============================================================================
# CANDLE BUILDING & TECHNICAL INDICATORS
# ============================================================================
def build_candles(df, timeframe):
    if len(df) < 2: return None
    candles = df.resample(timeframe).agg({'price': ['first', 'max', 'min', 'last', 'count'], 'direction': 'mean'}).dropna()
    if len(candles) < 2: return None
    candles.columns = ['open', 'high', 'low', 'close', 'volume', 'buying_pressure']
    candles['buying_pressure'] = candles['buying_pressure'] * 100
    return candles

def build_candles_from_ticks():
    if len(tick_memory) < 10: return
    df = pd.DataFrame(list(tick_memory), columns=['pair', 'timestamp', 'price', 'direction'])
    df['datetime'] = pd.to_datetime(df['timestamp'], unit='s')
    df.set_index('datetime', inplace=True)
    # Build both 15s and 1min candles for faster accumulation
    added = 0
    existing_ts = {c[0] for c in candle_store['candles']}
    for interval in ['15s', '1min']:
        resampled = df.resample(interval).agg({'price': ['first', 'max', 'min', 'last', 'count']}).dropna()
        if len(resampled) < 1: continue
        resampled.columns = ['open', 'high', 'low', 'close', 'volume']
        for idx, row in resampled.iterrows():
            ts = idx.timestamp()
            # Use a combined key to avoid dups between intervals
            key = round(ts, 1)
            if key not in existing_ts and row['high'] >= row['low']:
                candle_store['candles'].append([ts, row['open'], row['high'], row['low'], row['close'], row['volume']])
                existing_ts.add(key); added += 1
    if added > 0:
        candle_store['candles'].sort(key=lambda x: x[0]); candle_store['last_update'] = time.time()
        if len(candle_store['candles']) > 500: candle_store['candles'] = candle_store['candles'][-500:]
        stats['candles_loaded'] += added

def try_extract_chart_history(driver):
    try:
        raw = driver.execute_script(JS_EXTRACT_CHART_HISTORY)
        if raw:
            candles = json.loads(raw); added = 0
            existing_ts = {c[0] for c in candle_store['candles']}
            for c in candles:
                if isinstance(c, list) and len(c) >= 5:
                    ts = float(c[0])
                    if ts > 1_000_000_000 and ts not in existing_ts:
                        candle_store['candles'].append([ts, float(c[1]), float(c[2]), float(c[3]), float(c[4]), float(c[5]) if len(c) > 5 else 0]); added += 1
            if added > 0:
                candle_store['candles'].sort(key=lambda x: x[0]); candle_store['last_update'] = time.time()
                stats['candles_loaded'] += added; return added
    except Exception as e: print(f"   ⚠️  Chart history error: {e}")
    return 0

def compute_rsi(prices, period=14):
    if len(prices) < period + 1: return 50.0
    deltas = np.diff(prices); gains = np.where(deltas > 0, deltas, 0); losses = np.where(deltas < 0, -deltas, 0)
    avg_gain = np.mean(gains[-period:]); avg_loss = np.mean(losses[-period:])
    if avg_loss == 0: return 100.0
    return round(100 - (100 / (1 + avg_gain / avg_loss)), 1)

def compute_ema(prices, period):
    if len(prices) < period: return prices[-1] if len(prices) > 0 else 0
    multiplier = 2 / (period + 1); ema = prices[0]
    for p in prices[1:]: ema = (p - ema) * multiplier + ema
    return ema

def find_support_resistance(candles, lookback=20):
    if candles is None or len(candles) < 2:
        return {'support': 0, 'resistance': 0, 'near_support': False, 'near_resistance': False}
    recent = candles.tail(min(lookback, len(candles)))
    highs, lows = recent['high'].values, recent['low'].values
    current = recent['close'].iloc[-1]
    resistance, support = np.max(highs), np.min(lows)
    price_range = resistance - support
    if price_range == 0: return {'support': support, 'resistance': resistance, 'near_support': False, 'near_resistance': False}
    threshold = price_range * 0.15
    return {'support': round(support, 5), 'resistance': round(resistance, 5),
        'near_support': (current - support) < threshold, 'near_resistance': (resistance - current) < threshold,
        'pct_from_support': round(((current - support) / price_range) * 100, 1),
        'pct_from_resistance': round(((resistance - current) / price_range) * 100, 1)}

def detect_patterns(candles, timeframe_name):
    if candles is None or len(candles) < 3: return {}
    detected = {}; c1, c2, c3 = candles.iloc[-3], candles.iloc[-2], candles.iloc[-1]
    body = abs(c3['close'] - c3['open'])
    lower_shadow = min(c3['open'], c3['close']) - c3['low']
    upper_shadow = c3['high'] - max(c3['open'], c3['close'])
    if c2['close'] < c2['open'] and c3['close'] > c3['open'] and c3['open'] < c2['close'] and c3['close'] > c2['open']:
        detected['Bullish Engulfing'] = {'signal': 'CALL', 'strength': 100, 'timeframe': timeframe_name}
    if c2['close'] > c2['open'] and c3['close'] < c3['open'] and c3['open'] > c2['close'] and c3['close'] < c2['open']:
        detected['Bearish Engulfing'] = {'signal': 'PUT', 'strength': 100, 'timeframe': timeframe_name}
    if body > 0 and lower_shadow > body * 2 and upper_shadow < body * 0.3:
        detected['Hammer'] = {'signal': 'CALL', 'strength': 85, 'timeframe': timeframe_name}
    if body > 0 and lower_shadow > body * 2 and upper_shadow < body * 0.3 and c3['close'] < c3['open']:
        detected['Hanging Man'] = {'signal': 'PUT', 'strength': 85, 'timeframe': timeframe_name}
    if body > 0 and upper_shadow > body * 2 and lower_shadow < body * 0.3 and c3['close'] < c3['open']:
        detected['Shooting Star'] = {'signal': 'PUT', 'strength': 85, 'timeframe': timeframe_name}
    if c1['close'] < c1['open'] and abs(c2['close'] - c2['open']) < body * 0.3 and c3['close'] > c3['open'] and c3['close'] > (c1['open'] + c1['close']) / 2:
        detected['Morning Star'] = {'signal': 'CALL', 'strength': 92, 'timeframe': timeframe_name}
    if c1['close'] > c1['open'] and abs(c2['close'] - c2['open']) < body * 0.3 and c3['close'] < c3['open'] and c3['close'] < (c1['open'] + c1['close']) / 2:
        detected['Evening Star'] = {'signal': 'PUT', 'strength': 92, 'timeframe': timeframe_name}
    if c1['close'] > c1['open'] and c2['close'] > c2['open'] and c3['close'] > c3['open'] and c2['close'] > c1['close'] and c3['close'] > c2['close']:
        detected['Three White Soldiers'] = {'signal': 'CALL', 'strength': 95, 'timeframe': timeframe_name}
    if c1['close'] < c1['open'] and c2['close'] < c2['open'] and c3['close'] < c3['open'] and c2['close'] < c1['close'] and c3['close'] < c2['close']:
        detected['Three Black Crows'] = {'signal': 'PUT', 'strength': 95, 'timeframe': timeframe_name}
    if body > 0 and body < (c3['high'] - c3['low']) * 0.1:
        detected['Doji'] = {'signal': 'NEUTRAL', 'strength': 50, 'timeframe': timeframe_name}
    return detected

def analyze_trend(candles, lookback=5):
    if candles is None or len(candles) < 2: return "unknown", 0
    actual_lookback = min(lookback, len(candles))
    recent = candles.tail(actual_lookback)
    price_change = recent['close'].iloc[-1] - recent['close'].iloc[0]
    pct_change = (price_change / recent['close'].iloc[0]) * 100 if recent['close'].iloc[0] > 0 else 0
    bullish = sum(1 for i in range(len(recent)) if recent.iloc[i]['close'] > recent.iloc[i]['open'])
    bearish = actual_lookback - bullish
    if actual_lookback >= 3 and recent['close'].is_monotonic_increasing: return "strong_uptrend", round(pct_change, 4)
    elif actual_lookback >= 3 and recent['close'].is_monotonic_decreasing: return "strong_downtrend", round(pct_change, 4)
    elif bullish > bearish + 1: return "uptrend", round(pct_change, 4)
    elif bearish > bullish + 1: return "downtrend", round(pct_change, 4)
    return "sideways", round(pct_change, 4)

def compute_conviction_score(best_pattern, trend_summary, sr_levels, rsi, all_patterns):
    score, reasons = 0, []; pname, pinfo, tf = best_pattern; signal = pinfo['signal']
    ps = min(30, int(pinfo['strength'] * 0.30)); score += ps; reasons.append(f"Pattern({ps}/30)")
    ts = 0
    for tf_name, tinfo in trend_summary.items():
        trend = tinfo['trend']
        if signal == 'CALL':
            if 'uptrend' in trend: ts += 8 if 'strong' in trend else 5
            elif 'downtrend' in trend: ts -= 3
        elif signal == 'PUT':
            if 'downtrend' in trend: ts += 8 if 'strong' in trend else 5
            elif 'uptrend' in trend: ts -= 3
    ts = max(0, min(25, ts)); score += ts; reasons.append(f"Trend({ts}/25)")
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
    conflicting = sum(1 for p in all_patterns.values() if p['signal'] != 'NEUTRAL' and p['signal'] != signal)
    if aligned >= 3 and conflicting == 0: mt = 10
    elif aligned >= 2 and conflicting == 0: mt = 7
    elif aligned >= 1 and conflicting == 0: mt = 5
    elif conflicting > aligned: mt = 0
    else: mt = 3
    score += mt; reasons.append(f"MTF({mt}/10 {aligned}align/{conflicting}conflict)")
    return score, reasons

# ============================================================================
# LLM HISTORY ANALYSIS
# ============================================================================
def run_history_analysis(symbol, df):
    global history_analyzed
    if not GROQ_API_KEY or history_analyzed: return
    try:
        recent = df.tail(30)
        candle_table = "Time | Open | High | Low | Close\n"
        for _, row in recent.iterrows():
            ts_str = datetime.fromtimestamp(row['timestamp']).strftime('%H:%M')
            candle_table += f"{ts_str} | {row['open']:.5f} | {row['high']:.5f} | {row['low']:.5f} | {row['close']:.5f}\n"
        prompt = f"Pair: {symbol}\n\nLast {len(recent)} candles (1-min):\n{candle_table}"
        print(f"\n{'='*60}")
        print(f"📋 HISTORY ANALYSIS — {symbol}")
        print(f"{'='*60}")
        response = query_groq_api(prompt, system_prompt=HISTORY_PROMPT)
        print(f"   {response}")
        print(f"{'='*60}\n")
        history_analyzed = True; stats['llm_queries'] += 1
    except Exception as e: print(f"   ⚠️  History analysis error: {e}")


# ============================================================================
# PATTERN DETECTION THREAD
# ============================================================================
def pattern_detection_worker():
    global last_signal_time
    print("🧠 Pattern engine started (sniper mode + multi-TF indicators)")
    while True:
        time.sleep(PATTERN_SCAN_INTERVAL)
        if time.time() - last_signal_time < TRADE_COOLDOWN_SECONDS: continue
        if len(tick_memory) < 100: continue
        try:
            df = pd.DataFrame(list(tick_memory), columns=['pair', 'timestamp', 'price', 'direction'])
            df['datetime'] = pd.to_datetime(df['timestamp'], unit='s')
            df.set_index('datetime', inplace=True)
            current_pair = df['pair'].iloc[-1]; current_price = df['price'].iloc[-1]; prices = df['price'].values
            rsi = compute_rsi(prices, period=14)
            ema_fast = compute_ema(prices, 9); ema_slow = compute_ema(prices, 21)
            ema_trend = 'bullish' if ema_fast > ema_slow else 'bearish'
            # History analysis from candle_store
            n_candles = len(candle_store['candles'])
            if not history_analyzed and n_candles >= 5:
                cdf = pd.DataFrame(candle_store['candles'], columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
                run_history_analysis(TARGET_PAIR or candle_store['symbol'] or current_pair, cdf)
            all_patterns = {}; best_pattern = None; best_strength = 0; trend_summary = {}; sr_levels = {}
            for tf_name, tf_code in TIMEFRAMES.items():
                candles = build_candles(df.copy(), tf_code)
                if candles is None: continue
                patterns = detect_patterns(candles, tf_name)
                trend, pct_change = analyze_trend(candles)
                buying_pressure = round(candles['buying_pressure'].iloc[-1], 1)
                volume_spike = candles['volume'].iloc[-1] > candles['volume'].mean() * 1.5
                if tf_name == TRADE_TIMEFRAME: sr_levels = find_support_resistance(candles)
                trend_summary[tf_name] = {'trend': trend, 'change': pct_change, 'pressure': buying_pressure, 'vol_spike': volume_spike, 'candle_count': len(candles)}
                for pname, pinfo in patterns.items():
                    stats['patterns_detected'] += 1
                    all_patterns[f"{pname} ({tf_name})"] = pinfo
                    if pinfo['strength'] > best_strength and pinfo['signal'] != 'NEUTRAL':
                        best_strength = pinfo['strength']; best_pattern = (pname, pinfo, tf_name)
            # Scene computation
            scene_bull = (1 if ema_trend == 'bullish' else 0) + (1 if rsi < 40 else 0)
            scene_bear = (1 if ema_trend == 'bearish' else 0) + (1 if rsi > 60 else 0)
            for tf_name, tinfo in trend_summary.items():
                t = tinfo['trend']
                if 'uptrend' in t: scene_bull += 2 if 'strong' in t else 1
                elif 'downtrend' in t: scene_bear += 2 if 'strong' in t else 1
            scene = "🟢 BULLISH SCENE" if scene_bull > scene_bear + 1 else "🔴 BEARISH SCENE" if scene_bear > scene_bull + 1 else "🟡 MIXED / CHOPPY"
            symbol = TARGET_PAIR or current_pair; now = datetime.now().strftime('%H:%M:%S')
            if best_pattern is None or best_strength < MIN_PATTERN_STRENGTH:
                print(f"\n{'─'*60}")
                print(f"   {scene}  |  RSI: {rsi}  |  EMA: {ema_trend}")
                print(f"📊 [{now}] {symbol} @ {current_price:.5f}")
                if sr_levels: print(f"   S/R: support={sr_levels.get('support','?')} resistance={sr_levels.get('resistance','?')}")
                for tf_name, tinfo in trend_summary.items():
                    print(f"   {tf_name:>4s}: {tinfo['trend']:>18s} ({tinfo['change']:+.4f}%) | Pressure: {tinfo['pressure']}%{' 📈' if tinfo['vol_spike'] else ''}")
                print(f"   ℹ️  No actionable pattern — watching...")
                print(f"{'─'*60}"); continue
            stats['patterns_qualified'] += 1
            conviction, score_reasons = compute_conviction_score(best_pattern, trend_summary, sr_levels, rsi, all_patterns)
            pname, pinfo, tf = best_pattern
            print(f"\n{'─'*60}")
            print(f"   {scene} (past 3min)  |  RSI: {rsi}  |  EMA: {ema_trend}")
            print(f"📊 [{now}] {pname} ({tf}) | {pinfo['signal']} | Conviction: {conviction}/100")
            print(f"   {symbol} @ {current_price:.5f}")
            if sr_levels: print(f"   S/R: support={sr_levels.get('support', '?')} resistance={sr_levels.get('resistance', '?')}")
            print(f"   Score: {' + '.join(score_reasons)}")
            for tf_name, tinfo in trend_summary.items():
                print(f"   {tf_name:>4s}: {tinfo['trend']:>18s} ({tinfo['change']:+.4f}%) | Pressure: {tinfo['pressure']}%{' 📈' if tinfo['vol_spike'] else ''}")
            if conviction < MIN_CONVICTION_FOR_LLM:
                print(f"   ⏸️  Score {conviction} < {MIN_CONVICTION_FOR_LLM} threshold — holding fire")
                print(f"{'─'*60}"); continue
            print(f"   🤖 Sending to Groq for analysis...")
            analysis_result = {'pair': symbol, 'price': current_price, 'patterns': all_patterns, 'trends': trend_summary,
                'best_pattern': {'name': pname, 'signal': pinfo['signal'], 'strength': best_strength, 'timeframe': tf},
                'rsi': rsi, 'ema_trend': ema_trend, 'sr_levels': sr_levels, 'conviction': conviction, 'score_reasons': score_reasons}
            pattern_queue.put(analysis_result)
        except Exception as e:
            print(f"⚠️  Pattern scan error: {e}"); import traceback; traceback.print_exc()


# ============================================================================
# LLM ANALYSIS THREAD
# ============================================================================
def llm_analysis_worker():
    global last_signal_time
    print("🤖 LLM engine started (fires only on qualified patterns)")
    while True:
        try:
            analysis = pattern_queue.get(timeout=1)
            if not GROQ_API_KEY: print("   📊 Pattern qualified but LLM disabled"); continue
            sr = analysis.get('sr_levels', {})
            candle_table = ""
            if len(candle_store['candles']) >= 5:
                cdf = pd.DataFrame(candle_store['candles'][-20:], columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
                candle_table = "LAST 20 CANDLES (OHLCV):\nTime | Open | High | Low | Close | Volume\n"
                for _, row in cdf.iterrows():
                    ts_str = datetime.fromtimestamp(row['timestamp']).strftime('%H:%M')
                    candle_table += f"{ts_str} | {row['open']:.5f} | {row['high']:.5f} | {row['low']:.5f} | {row['close']:.5f} | {int(row['volume'])}\n"
            prompt = f"PREDICT THE NEXT 3 MINUTES for this pair:\n\nPAIR: {analysis['pair']}\nCURRENT PRICE: {analysis['price']:.5f}\nTIME NOW: {datetime.now().strftime('%H:%M:%S')}\n\n{candle_table}\nTECHNICAL STATE:\n  RSI(14): {analysis.get('rsi', 'N/A')}\n  EMA: {analysis.get('ema_trend', 'N/A')} (EMA9 vs EMA21)\n  Support: {sr.get('support', 'N/A')} ({sr.get('pct_from_support', '?')}% from support)\n  Resistance: {sr.get('resistance', 'N/A')} ({sr.get('pct_from_resistance', '?')}% from resistance)\n  Near Support: {sr.get('near_support', False)} | Near Resistance: {sr.get('near_resistance', False)}\n  Conviction: {analysis.get('conviction', 'N/A')}/100\n\nPATTERN: {analysis['best_pattern']['name']} ({analysis['best_pattern']['signal']}) Strength: {analysis['best_pattern']['strength']}\n  Timeframe: {analysis['best_pattern']['timeframe']}\n\nMULTI-TF TRENDS:\n"
            for tf, tinfo in analysis['trends'].items():
                prompt += f"  {tf}: {tinfo['trend']} ({tinfo['change']:+.4f}%) | Pressure: {tinfo['pressure']}% | Vol spike: {'Yes' if tinfo['vol_spike'] else 'No'}\n"
            if len(analysis['patterns']) > 1:
                prompt += "\nALL PATTERNS:\n"
                for pn, pi in analysis['patterns'].items(): prompt += f"  - {pn}: {pi['signal']} (str: {pi['strength']})\n"
            prompt += f"\nPREDICT: Where will price go next 3 min? Predicted HIGH/LOW? Should I CALL or PUT? Respond ONLY as JSON."
            stats['llm_queries'] += 1
            try: response_text = query_groq_api(prompt)
            except Exception as e: print(f"   ⚠️  Groq API error: {e}"); last_signal_time = time.time(); continue
            try:
                clean = response_text.strip()
                if clean.startswith('```'): clean = re.sub(r'^```\w*\n?', '', clean); clean = re.sub(r'\n?```$', '', clean)
                clean = clean.strip()
                try: signal_data = json.loads(clean)
                except json.JSONDecodeError:
                    json_match = re.search(r'\{[^{}]*"signal"[^{}]*\}', response_text)
                    if not json_match: json_match = re.search(r'\{\s*"\w+"\s*:.+?\}', response_text, re.DOTALL)
                    if json_match: signal_data = json.loads(json_match.group())
                    else: raise ValueError("No JSON found")
                probability = int(signal_data.get('probability', 0)); signal = signal_data.get('signal', 'NEUTRAL').upper()
                reasoning = signal_data.get('reasoning', ''); predicted_high = signal_data.get('predicted_high', 0)
                predicted_low = signal_data.get('predicted_low', 0); direction = signal_data.get('direction', '?')
                key_level = signal_data.get('key_level', '')
            except (json.JSONDecodeError, ValueError) as e: print(f"   ⚠️  Parse error: {e}"); last_signal_time = time.time(); continue
            if probability >= MIN_AI_CONFIDENCE and signal in ('CALL', 'PUT'):
                stats['signals_fired'] += 1; last_signal_time = time.time()
                sig_emoji = "🟢 CALL ↑" if signal == "CALL" else "🔴 PUT ↓"
                dir_emoji = "📈" if direction == 'up' else "📉" if direction == 'down' else "➡️"
                print(f"\n{'='*60}"); print(f"🎯🎯🎯  TRADE SIGNAL #{stats['signals_fired']}  🎯🎯🎯"); print(f"{'='*60}")
                print(f"   {sig_emoji}  |  Confidence: {probability}%")
                print(f"   Pair: {analysis['pair']}  |  NOW: {analysis['price']:.5f}")
                print(f"   {dir_emoji} NEXT 3 MIN PREDICTION:")
                print(f"      Predicted HIGH: {predicted_high}"); print(f"      Predicted LOW:  {predicted_low}"); print(f"      Direction:      {direction}")
                print(f"   Key Level: {key_level}")
                print(f"   Pattern: {analysis['best_pattern']['name']} ({analysis['best_pattern']['timeframe']})")
                print(f"   RSI: {analysis.get('rsi', '?')} | EMA: {analysis.get('ema_trend', '?')} | Score: {analysis.get('conviction', '?')}/100")
                print(f"   💡 {reasoning}"); print(f"   ⏱️  Cooldown: {TRADE_COOLDOWN_SECONDS}s"); print(f"{'='*60}\n")
            else:
                stats['signals_dropped'] += 1; last_signal_time = time.time()
                print(f"   ❌ {signal} @ {probability}% — {reasoning}"); print(f"{'─'*60}")
        except queue.Empty: continue
        except Exception as e: print(f"⚠️  LLM worker error: {e}"); import traceback; traceback.print_exc()


# ============================================================================
# ENSURE DATA CAPTURE
# ============================================================================
def ensure_data_capture(driver):
    is_active = False
    try: is_active = driver.execute_script("return window.__qx_interceptor_v3;")
    except: pass
    if not is_active:
        print("\n🔧 Interceptor not detected — injecting...")
        candle_store['candles'].clear(); tick_memory.clear()
        stats['live_ticks'] = 0; stats['candles_loaded'] = 0
        driver.execute_script(JS_WEBSOCKET_INTERCEPTOR); print("   ✓ Interceptor activated")
        try:
            hooked = driver.execute_script(HOOK_JS); print(f"   ✓ Hooked {hooked} existing WebSocket(s)")
        except: pass
        print("📥 Loading history from chart engine...")
        hist_count = try_extract_chart_history(driver)
        if hist_count > 0: print(f"   ✓ Loaded {hist_count} historical candles for {TARGET_PAIR or 'chart'}")


# ============================================================================
# MAIN — PERSISTENT BROWSER CONNECTION
# ============================================================================
driver = None

try:
    print("🚀 QUOTEX AI SNIPER v7 (Persistent Browser Mode)")
    print("="*60)
    print(f"   Warmup:              NONE — instant analysis from candles")
    print(f"   Pattern scan:        Every {PATTERN_SCAN_INTERVAL}s")
    print(f"   Min conviction/LLM:  {MIN_CONVICTION_FOR_LLM}/100")
    print(f"   Min AI confidence:   {MIN_AI_CONFIDENCE}%")
    print(f"   Cooldown:            {TRADE_COOLDOWN_SECONDS}s")
    print(f"   Indicators:          RSI(14), EMA(9/21), S/R, Volume")
    print(f"   Timeframes:          {', '.join(TIMEFRAMES.keys())}")
    print("="*60)

    print("\n🚀 Connecting to Chrome on port 9222...")
    print("   (Make sure chrome_launcher.py is running!)")
    try:
        chrome_options = ChromeOptions()
        chrome_options.add_experimental_option("debuggerAddress", f"127.0.0.1:{DEBUGGER_PORT}")
        chrome_options.set_capability('goog:loggingPrefs', {'performance': 'ALL'})
        driver = webdriver.Chrome(options=chrome_options)
        print("✓ Connected to persistent Chrome")
        print(f"   URL: {driver.current_url}")
        print(f"   Title: {driver.title}")
    except Exception as e:
        print(f"❌ Failed to connect: {e}")
        print("\n1. Did you run chrome_launcher.py?")
        print("2. Is Chrome open on the Quotex trading page?")
        print("3. No other script using port 9222?")
        sys.exit(1)

    driver.execute_cdp_cmd('Network.enable', {})
    pipeline_start_time = time.time()
    ensure_data_capture(driver)

    detected = detect_active_pair(driver)
    if detected:
        TARGET_PAIR = detected
        print(f"\n🎯 Active pair: {TARGET_PAIR}")
        print(f"   Switch pairs on Quotex — bot auto-follows!")
    else:
        print("\n🎯 Waiting for Quotex trading page to finish loading...")
        TARGET_PAIR = ''

    print("\n📥 Attempting to load chart history...")
    hist_count = try_extract_chart_history(driver)
    if hist_count > 0: print(f"   ✓ Loaded {hist_count} historical candles from chart!")
    else: print(f"   ℹ️  No chart history — will build candles from live ticks")

    threading.Thread(target=pattern_detection_worker, daemon=True).start()
    threading.Thread(target=llm_analysis_worker, daemon=True).start()

    print(f"\n📊 LIVE MODE — {TARGET_PAIR}")
    print(f"   Pattern scans every {PATTERN_SCAN_INTERVAL}s once 100+ ticks available.")
    print(f"   Press Ctrl+C to stop (Chrome stays open)\n")

    last_status_time = time.time()
    last_pair_check = time.time()
    last_candle_build = time.time()
    last_history_refresh = time.time()
    last_js_check_time = time.time()
    first_candle_log = False
    pending_binary_event = None

    while True:
        new_ticks = process_js_buffer(driver)

        if time.time() - last_history_refresh > 30:
            last_history_refresh = time.time()
            if new_ticks == 0 and len(tick_memory) < 10:
                hc = try_extract_chart_history(driver)
                if hc > 0: print(f"   🔄 Refreshed {hc} candles from chart")

        if time.time() - last_js_check_time > 5:
            last_js_check_time = time.time()
            ensure_data_capture(driver)

        try: logs = driver.get_log('performance')
        except: logs = []

        for log in logs:
            try:
                msg = json.loads(log['message'])
                method = msg.get('message', {}).get('method', '')
                if method == 'Network.webSocketFrameReceived':
                    params = msg.get('message', {}).get('params', {})
                    response = params.get('response', {})
                    payload = response.get('payloadData', '')
                    if payload in ('2', '3', '40', '41'): continue
                    if payload.startswith('451-'):
                        try:
                            jd = json.loads(payload[4:])
                            if isinstance(jd, list) and len(jd) >= 1: pending_binary_event = jd[0]
                        except: pass
                        continue
                    if pending_binary_event and len(payload) > 10 and not payload.startswith('4'):
                        try:
                            decoded = base64.b64decode(payload)
                            if decoded[0] == 0x04: decoded = decoded[1:]
                            tick_data = json.loads(decoded.decode('utf-8'))
                            if isinstance(tick_data, list):
                                for ta in tick_data:
                                    if isinstance(ta, list) and len(ta) >= 3:
                                        pair = str(ta[0]); ts = float(ta[1]); price = float(ta[2])
                                        d = int(ta[3]) if len(ta) > 3 else 0
                                        pn = pair.upper().replace('_', '').replace('-', '')
                                        tn = TARGET_PAIR.upper().replace('_', '').replace('-', '') if TARGET_PAIR else ''
                                        if TARGET_PAIR and pn not in ('UNKNOWN', 'CANDLE') and tn not in pn and pn not in tn: continue
                                        tick_memory.append([pair, ts, price, d])
                                        stats['live_ticks'] += 1; stats['total_ticks'] += 1
                                        live_price['price'] = price; live_price['time'] = ts; live_price['symbol'] = pair
                            pending_binary_event = None
                        except: pass
                        continue
                    parsed_events = parse_chrome_ws_frame(payload)
                    for event_name, event_data in parsed_events:
                        if event_name.startswith('__binary_header__'):
                            pending_binary_event = event_name.split(':')[1] if ':' in event_name else 'unknown'; continue
                        if event_name == '__base64_json__' and pending_binary_event:
                            event_name = pending_binary_event; pending_binary_event = None
                        ticks = extract_ticks_from_data(event_name, event_data)
                        if len(ticks) > 50:
                            for t in ticks:
                                if t[0] and t[0] not in ('UNKNOWN', 'FULL_CANDLE', 'CANDLE'):
                                    if TARGET_PAIR != t[0]:
                                        print(f"\n🔄 [AUTO-FOLLOW] WS array! {TARGET_PAIR} → {t[0]}")
                                        TARGET_PAIR = t[0]; candle_store['candles'].clear()
                                        candle_store['symbol'] = t[0]; tick_memory.clear(); history_analyzed = False
                                    break
                        for tick in ticks:
                            if len(tick) == 7 and tick[0] == 'FULL_CANDLE':
                                candle_store['candles'].append([tick[1], tick[2], tick[3], tick[4], tick[5], tick[6]])
                                stats['candles_loaded'] += 1; continue
                            pair_name = str(tick[0]).upper()
                            if TARGET_PAIR and pair_name not in ('UNKNOWN', 'CANDLE', TARGET_PAIR):
                                if TARGET_PAIR not in pair_name and pair_name not in TARGET_PAIR: continue
                            tick_memory.append(list(tick))
                            stats['live_ticks'] += 1; stats['total_ticks'] += 1
                            live_price['price'] = tick[2]; live_price['time'] = tick[1]; live_price['symbol'] = tick[0]
            except: pass

        if time.time() - last_candle_build > 10:
            last_candle_build = time.time(); build_candles_from_ticks()

        if time.time() - last_pair_check > 2:
            last_pair_check = time.time()
            new_pair = detect_active_pair(driver)
            if new_pair and new_pair != TARGET_PAIR:
                old = TARGET_PAIR; TARGET_PAIR = new_pair; candle_store['symbol'] = new_pair
                if old:
                    candle_store['candles'].clear(); tick_memory.clear(); history_analyzed = False
                    stats['candles_loaded'] = 0; stats['live_ticks'] = 0
                    stats['patterns_detected'] = 0; stats['patterns_qualified'] = 0; first_candle_log = False
                    while not pattern_queue.empty():
                        try: pattern_queue.get_nowait()
                        except: break
                    now = datetime.now().strftime('%H:%M:%S')
                    print(f"\n{'='*60}"); print(f"🔄 [{now}] PAIR CHANGED: {old} → {TARGET_PAIR}")
                    print(f"   Loading new data..."); print(f"{'='*60}\n")
                else:
                    now = datetime.now().strftime('%H:%M:%S')
                    print(f"\n🎯 [{now}] Initial auto-detect: {TARGET_PAIR}")
                    hc = try_extract_chart_history(driver)
                    if hc > 0: print(f"   ✓ Loaded {hc} historical candles for {TARGET_PAIR}")

        if time.time() - last_status_time > 10:
            last_status_time = time.time()
            n = len(candle_store['candles']); now = datetime.now().strftime('%H:%M:%S')
            lp = f"{live_price['price']:.5f}" if live_price['price'] > 0 else "waiting..."
            elapsed = time.time() - pipeline_start_time
            es = f"{int(elapsed//60)}m{int(elapsed%60)}s"
            if n < MIN_CANDLES_FOR_ANALYSIS:
                print(f"📥 [{now}] [{es}] {TARGET_PAIR}: {n} candles | Ticks: {stats['total_ticks']} | Price: {lp}")
            else:
                print(f"📡 [{now}] [{es}] {TARGET_PAIR}: {n} candles | {lp} | Pat: {stats['patterns_qualified']} | Sig: {stats['signals_fired']} | LLM: {stats['llm_queries']}")

        n = len(candle_store['candles'])
        if n >= MIN_CANDLES_FOR_ANALYSIS and not first_candle_log:
            first_candle_log = True; print(f"🟢 [{datetime.now().strftime('%H:%M:%S')}] {n} candles ready — analysis will begin!")

        time.sleep(0.05)

except KeyboardInterrupt:
    elapsed = time.time() - pipeline_start_time if pipeline_start_time else 0
    print(f"\n\n⏹ ANALYZER STOPPED after {int(elapsed//60)}m{int(elapsed%60)}s")
    print(f"   Candles loaded:      {stats['candles_loaded']}")
    print(f"   Live ticks:          {stats['live_ticks']}")
    print(f"   Patterns detected:   {stats['patterns_detected']}")
    print(f"   Patterns qualified:  {stats['patterns_qualified']}")
    print(f"   LLM queries:         {stats['llm_queries']}")
    print(f"   Signals fired (≥{MIN_AI_CONFIDENCE}%): {stats['signals_fired']}")
    print(f"   Signals dropped:     {stats['signals_dropped']}")
except Exception as e:
    print(f"\n❌ Error: {e}"); import traceback; traceback.print_exc()
finally:
    print("\n✓ Chrome window remains open for next run")
