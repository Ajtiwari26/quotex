#!/usr/bin/env python3
"""
Quotex Analyzer v7 - Persistent Browser Mode
=============================================
Connects to existing Chrome instance (launched by chrome_launcher.py)
Allows rapid iteration without re-login.
"""

import time
import json
import os
import threading
import queue
from collections import deque
from datetime import datetime
from selenium import webdriver
from selenium.webdriver.chrome.options import Options as ChromeOptions
from dotenv import load_dotenv
import pandas as pd
import numpy as np
import requests
import sys

load_dotenv()

# ============================================================================
# CONFIGURATION
# ============================================================================
GROQ_API_KEY = os.getenv('GROQ_API_KEY', '')
GROQ_API_URL = "https://api.groq.com/openai/v1/chat/completions"
DEBUGGER_PORT = 9222

ANALYSIS_INTERVAL = 30
MIN_CONVICTION_FOR_LLM = 65
MIN_AI_CONFIDENCE = 70
TRADE_COOLDOWN_SECONDS = 60
MIN_CANDLES_FOR_ANALYSIS = 10
TICK_MEMORY_SIZE = 5000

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

stats = {
    'candles_loaded': 0,
    'live_ticks': 0,
    'patterns_detected': 0,
    'patterns_qualified': 0,
    'llm_queries': 0,
    'signals_fired': 0,
    'signals_dropped': 0,
    'ws_frames_captured': 0,
    'js_buffer_reads': 0,
}

# ============================================================================
# WEBSOCKET INTERCEPTOR (from working v2)
# ============================================================================
JS_WEBSOCKET_INTERCEPTOR = """
(function() {
    if (window.__qx_interceptor_v2) return 'ALREADY_INSTALLED';
    window.__qx_interceptor_v2 = true;
    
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
    
    window.WebSocket = function(url, protocols) {
        var ws = protocols !== undefined ? new OriginalWebSocket(url, protocols) : new OriginalWebSocket(url);
        _origAddListener.call(ws, 'message', interceptMessage);
        ws.__qx_hooked = true;
        return ws;
    };
    window.WebSocket.prototype = OriginalWebSocket.prototype;
    
    return 'INSTALLED_V2';
})();
"""

# ============================================================================
# DATA EXTRACTION - SIMPLIFIED FOR DEBUGGING
# ============================================================================
def extract_tick_from_data(event_name, data):
    """Extract single tick from data - simplified version from old working code"""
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
    
    return None

def process_js_buffer(driver):
    """Pull data from JavaScript interceptor buffer"""
    ticks = 0
    try:
        raw = driver.execute_script("var buf=window.__qx_buffer||[];window.__qx_buffer=[];return JSON.stringify(buf);")
        if not raw or raw == '[]':
            return 0
        
        stats['js_buffer_reads'] += 1
        for item in json.loads(raw):
            tick = extract_tick_from_data(item.get('event', ''), item.get('data'))
            if tick:
                tick_memory.append(list(tick))
                stats['live_ticks'] += 1
                ticks += 1
                live_price['price'] = tick[2]
                live_price['time'] = tick[1]
                live_price['symbol'] = tick[0]
    except:
        pass
    return ticks

def ensure_data_capture(driver):
    """Check if JS interceptor is running; inject if not"""
    is_active = False
    try:
        is_active = driver.execute_script("return window.__qx_interceptor_v2;")
    except:
        pass
        
    if not is_active:
        print("\n🔧 Interceptor not detected - injecting...")
        candle_store['candles'].clear()
        tick_memory.clear()
        
        driver.execute_script(JS_WEBSOCKET_INTERCEPTOR)
        print("   ✓ Interceptor activated")
        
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
        try:
            hooked = driver.execute_script(hook_js)
            print(f"   ✓ Hooked {hooked} existing WebSocket(s)")
        except:
            pass

    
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
    }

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
    if body > 0 and upper_shadow > body * 2 and lower_shadow < body * 0.3 and c3['close'] < c3['open']:
        detected['Shooting Star'] = {'signal': 'PUT', 'strength': 85, 'timeframe': timeframe_name}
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
    if bullish >= lookback * 0.7:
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
    if signal == 'CALL' and sr_levels.get('near_support'): sr = 20
    elif signal == 'PUT' and sr_levels.get('near_resistance'): sr = 20
    else: sr = 10
    score += sr; reasons.append(f"S/R({sr}/20)")
    rs = 0
    if signal == 'CALL':
        if rsi < 30: rs = 15
        elif rsi < 45: rs = 10
        else: rs = 5
    elif signal == 'PUT':
        if rsi > 70: rs = 15
        elif rsi > 55: rs = 10
        else: rs = 5
    score += rs; reasons.append(f"RSI({rs}/15)")
    return score, reasons

# ============================================================================
# GROQ API
# ============================================================================
def query_groq_api(prompt, system_prompt=None):
    if not GROQ_API_KEY:
        return "Groq API key not configured"
    try:
        response = requests.post(
            GROQ_API_URL,
            headers={"Authorization": f"Bearer {GROQ_API_KEY}", "Content-Type": "application/json"},
            json={
                "model": "llama-3.3-70b-versatile",
                "messages": [
                    {"role": "system", "content": system_prompt or "You are a trading analyst."},
                    {"role": "user", "content": prompt}
                ],
                "temperature": 0.7,
                "max_tokens": 500
            },
            timeout=30
        )
        if response.status_code == 200:
            return response.json()['choices'][0]['message']['content']
        return f"API Error: {response.status_code}"
    except Exception as e:
        return f"Error: {e}"

SYSTEM_PROMPT = """You are an expert binary options trading AI. Analyze the candle data and predict the NEXT 3 MINUTES.

Respond ONLY in JSON format:
{"signal": "CALL" or "PUT" or "NEUTRAL", "probability": <int 0-100>, "predicted_high": <float>, "predicted_low": <float>, "direction": "up" or "down" or "sideways", "key_level": "<S/R level>", "reasoning": "<2-3 sentence explanation>"}"""

# ============================================================================
# ANALYSIS WORKER
# ============================================================================
def analysis_worker():
    global last_signal_time
    print("🧠 Analysis engine started")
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
            rsi = compute_rsi(closes, period=14)
            ema9 = compute_ema(closes, 9)
            ema21 = compute_ema(closes, 21)
            ema_trend = 'bullish' if ema9 > ema21 else 'bearish'
            sr_levels = find_support_resistance(df)
            patterns = detect_patterns(df, '1min')
            trend, pct_change = analyze_trend(df, lookback=10)
            
            stats['patterns_detected'] += len(patterns)
            now = datetime.now().strftime('%H:%M:%S')
            
            scene_bull = (1 if 'uptrend' in trend else 0) + (1 if ema_trend == 'bullish' else 0) + (1 if rsi < 40 else 0)
            scene_bear = (1 if 'downtrend' in trend else 0) + (1 if ema_trend == 'bearish' else 0) + (1 if rsi > 60 else 0)
            scene = "🟢 BULLISH" if scene_bull > scene_bear + 1 else "🔴 BEARISH" if scene_bear > scene_bull + 1 else "🟡 MIXED"
            
            print(f"\n{'─'*60}")
            print(f"📊 [{now}] {symbol} @ {current_price:.5f} | {scene}")
            print(f"   Trend: {trend} ({pct_change:+.4f}%) | RSI: {rsi} | EMA: {ema_trend}")
            print(f"   S/R: {sr_levels.get('support','?')} — {sr_levels.get('resistance','?')}")
            print(f"   Candles: {n_candles} | Patterns: {', '.join(patterns.keys()) if patterns else '—'}")
            
            signal_type, signal_source, signal_strength, best_pattern = None, '', 0, None
            for pname, pinfo in patterns.items():
                if pinfo['strength'] > signal_strength and pinfo['signal'] != 'NEUTRAL':
                    signal_strength = pinfo['strength']
                    best_pattern = (pname, pinfo)
                    signal_type = pinfo['signal']
                    signal_source = f"Pattern: {pname}"
            
            if signal_type and signal_strength >= 70:
                conviction, score_reasons = compute_conviction_score(best_pattern, (trend, pct_change), sr_levels, rsi, patterns)
                stats['patterns_qualified'] += 1
                print(f"   🎯 Signal: {signal_type} | Source: {signal_source} | Conviction: {conviction}/100")
                
                if time.time() - last_signal_time < TRADE_COOLDOWN_SECONDS:
                    remaining = int(TRADE_COOLDOWN_SECONDS - (time.time() - last_signal_time))
                    print(f"   ⏸️  Cooldown: {remaining}s remaining")
                    print(f"{'─'*60}")
                    continue
                
                if conviction >= MIN_CONVICTION_FOR_LLM:
                    print(f"   🤖 Sending to Groq for AI prediction...")
                    recent = df.tail(20)
                    candle_table = "Time | Open | High | Low | Close\n"
                    for _, row in recent.iterrows():
                        ts_str = datetime.fromtimestamp(row['timestamp']).strftime('%H:%M')
                        candle_table += f"{ts_str} | {row['open']:.5f} | {row['high']:.5f} | {row['low']:.5f} | {row['close']:.5f}\n"
                    
                    prompt = f"""PREDICT NEXT 3 MIN for {symbol}:
CURRENT: {current_price:.5f} | CANDLES: {n_candles}

LAST 20 CANDLES:
{candle_table}
INDICATORS: RSI: {rsi} | EMA: {ema_trend} | Trend: {trend} ({pct_change:+.4f}%)
S/R: {sr_levels.get('support')} — {sr_levels.get('resistance')}
SIGNAL: {signal_source} → {signal_type} (strength: {signal_strength})
CONVICTION: {conviction}/100"""
                    
                    pattern_queue.put((prompt, {'pair': symbol, 'price': current_price, 'conviction': conviction}))
            print(f"{'─'*60}")
        except Exception as e:
            print(f"⚠️  Analysis error: {e}")

# ============================================================================
# LLM WORKER
# ============================================================================
def llm_worker():
    global last_signal_time
    print("🤖 LLM engine started")
    while True:
        try:
            prompt, analysis = pattern_queue.get(timeout=1)
            stats['llm_queries'] += 1
            response = query_groq_api(prompt, system_prompt=SYSTEM_PROMPT)
            
            try:
                signal_data = json.loads(response)
                signal = signal_data.get('signal', 'NEUTRAL')
                probability = signal_data.get('probability', 0)
                reasoning = signal_data.get('reasoning', '')
                
                if probability >= MIN_AI_CONFIDENCE and signal in ('CALL', 'PUT'):
                    stats['signals_fired'] += 1
                    last_signal_time = time.time()
                    signal_emoji = "🟢 CALL ↑" if signal == "CALL" else "🔴 PUT ↓"
                    print(f"\n{'='*60}")
                    print(f"🎯 TRADE SIGNAL #{stats['signals_fired']}")
                    print(f"{'='*60}")
                    print(f"   {signal_emoji}  |  Confidence: {probability}%")
                    print(f"   Pair: {analysis['pair']}  |  Price: {analysis['price']:.5f}")
                    print(f"   💡 {reasoning}")
                    print(f"{'='*60}\n")
                else:
                    stats['signals_dropped'] += 1
                    last_signal_time = time.time()
                    print(f"   ❌ {signal} @ {probability}% — {reasoning}")
            except:
                print(f"   ⚠️  Parse error: {response[:200]}")
        except queue.Empty:
            continue
        except Exception as e:
            print(f"⚠️  LLM error: {e}")
# ============================================================================
# MAIN - PERSISTENT BROWSER CONNECTION
# ============================================================================
driver = None

try:
    print("🚀 QUOTEX ANALYZER v7 (Persistent Browser Mode)")
    print("="*60)
    print(f"   Analysis interval:   Every {ANALYSIS_INTERVAL}s")
    print(f"   Min conviction/LLM:  {MIN_CONVICTION_FOR_LLM}/100")
    print(f"   Min AI confidence:   {MIN_AI_CONFIDENCE}%")
    print("="*60)
    
    print("\n🚀 Connecting to Chrome on port 9222...")
    print("   (Make sure chrome_launcher.py is running!)")
    
    try:
        # Use Selenium's remote connection instead of UC's debugger_address
        from selenium import webdriver
        from selenium.webdriver.chrome.options import Options as ChromeOptions
        
        chrome_options = ChromeOptions()
        chrome_options.add_experimental_option("debuggerAddress", f"127.0.0.1:{DEBUGGER_PORT}")
        
        # Add performance logging
        chrome_options.set_capability('goog:loggingPrefs', {'performance': 'ALL'})
        
        driver = webdriver.Chrome(options=chrome_options)
        print("✓ Connected to persistent Chrome")
        print(f"   Current URL: {driver.current_url}")
        print(f"   Title: {driver.title}")
    except Exception as e:
        print(f"❌ Failed to connect: {e}")
        print("\n1. Did you run chrome_launcher.py?")
        print("2. Is Chrome open and on the Quotex trading page?")
        print("3. Make sure no other script is using port 9222")
        sys.exit(1)

    driver.execute_cdp_cmd('Network.enable', {})
    
    print(f"\n📍 Connected to: {driver.current_url}")
    
    # Initial injection
    ensure_data_capture(driver)
    
    # Check what's on the page
    print("\n🔍 Checking page state...")
    try:
        page_info = driver.execute_script("""
        return {
            url: window.location.href,
            title: document.title,
            hasBuffer: !!window.__qx_buffer,
            bufferSize: (window.__qx_buffer || []).length,
            frameCount: window.__qx_frame_count || 0,
            eventNames: Object.keys(window.__qx_event_names || {})
        };
        """)
        print(f"   URL: {page_info['url']}")
        print(f"   Title: {page_info['title']}")
        print(f"   Buffer exists: {page_info['hasBuffer']}")
        print(f"   Buffer size: {page_info['bufferSize']}")
        print(f"   Frame count: {page_info['frameCount']}")
        if page_info['eventNames']:
            print(f"   Events in buffer: {page_info['eventNames']}")
    except Exception as e:
        print(f"   ⚠️ Error checking page: {e}")
    
    # Check for WebSocket connections
    print("\n🔍 Checking WebSocket connections...")
    try:
        ws_info = driver.execute_script("""
        var found = [];
        for (var key in window) {
            try {
                var obj = window[key];
                if (obj && typeof obj === 'object') {
                    if (obj.engine && obj.engine.transport && obj.engine.transport.ws) {
                        var ws = obj.engine.transport.ws;
                        found.push({
                            key: key,
                            readyState: ws.readyState,
                            url: ws.url,
                            hooked: !!ws.__qx_direct_hooked
                        });
                    }
                }
            } catch(e) {}
        }
        return found;
        """)
        if ws_info:
            print(f"   ✓ Found {len(ws_info)} WebSocket connection(s):")
            for ws in ws_info:
                state = {0: 'CONNECTING', 1: 'OPEN', 2: 'CLOSING', 3: 'CLOSED'}.get(ws['readyState'], 'UNKNOWN')
                print(f"      - {ws['key']}: {state} (hooked: {ws['hooked']})")
                print(f"        URL: {ws['url']}")
        else:
            print("   ⚠️ No WebSocket connections found!")
            print("   ACTION REQUIRED:")
            print("      → In the Chrome window, navigate to the Quotex TRADING page")
            print("      → Select a pair and wait for the chart to load")
            print("      → This script will auto-detect when ready")
            print(f"      → Current URL: {page_info.get('url', 'unknown')}")
    except Exception as e:
        print(f"   ⚠️ Error checking WebSockets: {e}")
    
    print("\n📊 LIVE TRADING MODE")
    print("   Analysis every 30s | Signals sent to LLM when conviction ≥65")
    print("   Press Ctrl+C to stop (Chrome stays open)")
    print()
    
    # Start analysis threads
    threading.Thread(target=analysis_worker, daemon=True).start()
    threading.Thread(target=llm_worker, daemon=True).start()
    
    last_js_check_time = time.time()
    last_status_time = time.time()
    last_buffer_check = time.time()
    last_ws_check = time.time()
    last_candle_build = time.time()
    event_log = {}
    ws_found = False
    
    while True:
        # Check for WebSocket every 3 seconds if not found yet
        if not ws_found and time.time() - last_ws_check > 3:
            last_ws_check = time.time()
            try:
                ws_info = driver.execute_script("""
                var found = [];
                for (var key in window) {
                    try {
                        var obj = window[key];
                        if (obj && typeof obj === 'object') {
                            if (obj.engine && obj.engine.transport && obj.engine.transport.ws) {
                                found.push({key: key, readyState: obj.engine.transport.ws.readyState});
                            }
                        }
                    } catch(e) {}
                }
                return found;
                """)
                if ws_info and not ws_found:
                    ws_found = True
                    print(f"\n🎉 WebSocket FOUND! {len(ws_info)} connection(s)")
                    for ws in ws_info:
                        state = {0: 'CONNECTING', 1: 'OPEN', 2: 'CLOSING', 3: 'CLOSED'}.get(ws['readyState'], 'UNKNOWN')
                        print(f"   - {ws['key']}: {state}")
                    print("   Re-injecting to hook the connection...")
                    ensure_data_capture(driver)
            except:
                pass
        
        # Re-injection check every 5 seconds
        if time.time() - last_js_check_time > 5:
            last_js_check_time = time.time()
            ensure_data_capture(driver)
        
        # Check JS buffer more frequently (every 0.5 seconds)
        if time.time() - last_buffer_check > 0.5:
            last_buffer_check = time.time()
            
            # Check buffer status
            try:
                buffer_info = driver.execute_script("""
                return {
                    size: (window.__qx_buffer || []).length,
                    frameCount: window.__qx_frame_count || 0,
                    eventNames: Object.keys(window.__qx_event_names || {}),
                    eventCounts: window.__qx_event_names || {}
                };
                """)
                
                if buffer_info['size'] > 0:
                    print(f"   📦 Buffer has {buffer_info['size']} items, frame count: {buffer_info['frameCount']}")
                    print(f"   Events: {buffer_info['eventCounts']}")
                
                # Process JS buffer
                new_ticks = process_js_buffer(driver)
                if new_ticks > 0:
                    print(f"   ✅ JS Buffer: {new_ticks} ticks captured")
            except Exception as e:
                print(f"   ⚠️ Buffer check error: {e}")
        
        # Process JS buffer
        new_ticks = process_js_buffer(driver)
        if new_ticks > 0:
            print(f"   ✅ JS Buffer: {new_ticks} ticks captured")
        
        # Parse Chrome performance logs
        try:
            logs = driver.get_log('performance')
        except:
            logs = []
        
        ws_frames_this_cycle = 0
        pending_binary_event = None
        
        for log in logs:
            try:
                msg = json.loads(log['message'])
                method = msg.get('message', {}).get('method', '')
                
                if method == 'Network.webSocketFrameReceived':
                    ws_frames_this_cycle += 1
                    stats['ws_frames_captured'] += 1
                    params = msg.get('message', {}).get('params', {})
                    response = params.get('response', {})
                    payload = response.get('payloadData', '')
                    
                    # Skip heartbeats
                    if payload in ('2', '3', '40', '41'):
                        continue
                    
                    # Handle Socket.IO binary event header (451-)
                    if payload.startswith('451-'):
                        try:
                            json_data = json.loads(payload[4:])  # Skip "451-"
                            if isinstance(json_data, list) and len(json_data) >= 1:
                                pending_binary_event = json_data[0]  # Event name like "quotes/stream"
                        except:
                            pass
                        continue
                    
                    # Handle base64-encoded binary data
                    if pending_binary_event and len(payload) > 10 and not payload.startswith('4'):
                        try:
                            import base64
                            # Decode base64
                            decoded = base64.b64decode(payload)
                            
                            # Socket.IO binary format: first byte is 0x04, skip it
                            if decoded[0] == 0x04:
                                decoded = decoded[1:]
                            
                            # Try to parse as JSON
                            json_str = decoded.decode('utf-8')
                            tick_data = json.loads(json_str)
                            
                            # tick_data should be like [["EURAUD_otc", 1774136689.669, 1.63265, 0]]
                            if isinstance(tick_data, list) and len(tick_data) > 0:
                                for tick_array in tick_data:
                                    if isinstance(tick_array, list) and len(tick_array) >= 3:
                                        pair = str(tick_array[0])
                                        timestamp = float(tick_array[1])
                                        price = float(tick_array[2])
                                        direction = int(tick_array[3]) if len(tick_array) > 3 else 0
                                        
                                        tick = (pair, timestamp, price, direction)
                                        tick_memory.append(list(tick))
                                        stats['live_ticks'] += 1
                                        live_price['price'] = price
                                        live_price['time'] = timestamp
                                        live_price['symbol'] = pair
                                        
                                        print(f"   ✅ TICK: {pair} @ {price:.5f} (event: {pending_binary_event})")
                                        
                                        # Log to event log
                                        if pending_binary_event not in event_log:
                                            event_log[pending_binary_event] = 0
                                        event_log[pending_binary_event] += 1
                            
                            pending_binary_event = None
                        except Exception as e:
                            if ws_frames_this_cycle <= 2:
                                # Debug: show what we got
                                try:
                                    decoded_preview = decoded[:50] if 'decoded' in locals() else payload[:50]
                                    print(f"   ⚠️ Binary decode error: {e}")
                                    print(f"      Decoded preview: {decoded_preview}")
                                except:
                                    print(f"   ⚠️ Binary decode error: {e}")
                        continue
                    
                    # Handle regular Socket.IO events (42[...])
                    if payload.startswith('42'):
                        try:
                            json_data = json.loads(payload[2:])
                            if isinstance(json_data, list) and len(json_data) >= 2:
                                event_name = json_data[0]
                                event_data = json_data[1]
                                
                                if event_name not in event_log:
                                    event_log[event_name] = 0
                                event_log[event_name] += 1
                                
                                if event_log[event_name] == 1:
                                    data_preview = str(event_data)[:200]
                                    print(f"\n🔍 NEW EVENT: {event_name}")
                                    print(f"   Data: {data_preview}")
                        except Exception as e:
                            if ws_frames_this_cycle <= 2:
                                print(f"   ⚠️ Parse error: {e}")
            except:
                pass
        
        # Build candles from ticks every 10 seconds
        if time.time() - last_candle_build > 10:
            last_candle_build = time.time()
            build_candles_from_ticks()
        
        # Status every 10 seconds
        if time.time() - last_status_time > 10:
            last_status_time = time.time()
            n_candles = len(candle_store['candles'])
            print(f"\n📊 [{datetime.now().strftime('%H:%M:%S')}] STATUS")
            print(f"   WS Frames: {stats['ws_frames_captured']} | Live ticks: {stats['live_ticks']} | Candles: {n_candles}")
            print(f"   Patterns: {stats['patterns_detected']} | Signals: {stats['signals_fired']} | LLM: {stats['llm_queries']}")
            if live_price['price'] > 0:
                age = time.time() - live_price['time']
                print(f"   Last price: {live_price['symbol']} @ {live_price['price']:.5f} ({age:.1f}s ago)")
            print()
            if live_price['price'] > 0:
                age = time.time() - live_price['time']
                print(f"   Last price: {live_price['symbol']} @ {live_price['price']:.5f} ({age:.1f}s ago)")
            print()
        
        time.sleep(0.05)

except KeyboardInterrupt:
    print(f"\n\n⏹ ANALYZER STOPPED")
    print(f"   WS Frames captured:  {stats['ws_frames_captured']}")
    print(f"   Live ticks:          {stats['live_ticks']}")
    print(f"   Unique events:       {len(event_log)}")
    if event_log:
        print(f"\n   Event breakdown:")
        for event, count in sorted(event_log.items(), key=lambda x: x[1], reverse=True)[:10]:
            print(f"      {event}: {count}")
except Exception as e:
    print(f"\n❌ Error: {e}")
    import traceback
    traceback.print_exc()
finally:
    print("\n✓ Chrome window remains open for next run")


# ============================================================================
# CANDLE BUILDING
# ============================================================================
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
