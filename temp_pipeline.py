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

# ============================================================================
