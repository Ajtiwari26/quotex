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
    
    print("\n📊 LIVE DEBUG MODE")
    print("   Watching for WebSocket events...")
    print("   Press Ctrl+C to stop (Chrome stays open)")
    print()
    
    last_js_check_time = time.time()
    last_status_time = time.time()
    last_buffer_check = time.time()
    last_ws_check = time.time()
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
        
        # Status every 10 seconds
        if time.time() - last_status_time > 10:
            last_status_time = time.time()
            print(f"\n📊 [{datetime.now().strftime('%H:%M:%S')}] STATUS")
            print(f"   WS Frames: {stats['ws_frames_captured']} total ({ws_frames_this_cycle} this cycle)")
            print(f"   JS Buffer reads: {stats['js_buffer_reads']}")
            print(f"   Live ticks: {stats['live_ticks']}")
            print(f"   Tick memory: {len(tick_memory)}")
            print(f"   Unique events seen: {len(event_log)}")
            if event_log:
                print(f"   Event counts: {dict(list(event_log.items())[:5])}")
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
