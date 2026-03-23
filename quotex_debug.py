#!/usr/bin/env python3
"""
Quotex Data Diagnostic Tool
============================
This script helps diagnose why data isn't updating in the main pipeline.
"""

import time
import json
import undetected_chromedriver as uc
from datetime import datetime

print("🔍 QUOTEX DATA DIAGNOSTIC TOOL")
print("="*60)

# Launch browser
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
print("\n⏳ Login, select your pair, then press ENTER to start diagnostics...")
input()

print("\n" + "="*60)
print("RUNNING DIAGNOSTICS")
print("="*60)

# Test 1: Check page structure
print("\n[1] Page Structure Check:")
try:
    result = driver.execute_script("""
    return {
        hasCanvas: document.querySelectorAll('canvas').length,
        hasPriceElements: document.querySelectorAll('[class*="price"]').length,
        windowKeys: Object.keys(window).length,
        url: window.location.href
    };
    """)
    print(f"   Canvas elements: {result['hasCanvas']}")
    print(f"   Price elements: {result['hasPriceElements']}")
    print(f"   Window objects: {result['windowKeys']}")
    print(f"   Current URL: {result['url']}")
except Exception as e:
    print(f"   ❌ Error: {e}")

# Test 2: Try to find WebSocket connections
print("\n[2] WebSocket Detection:")
try:
    result = driver.execute_script("""
    var found = [];
    for (var key in window) {
        try {
            var obj = window[key];
            if (obj && typeof obj === 'object') {
                if (obj.engine && obj.engine.transport) {
                    found.push({
                        key: key,
                        hasWS: !!obj.engine.transport.ws,
                        readyState: obj.engine.transport.ws ? obj.engine.transport.ws.readyState : null
                    });
                }
            }
        } catch(e) {}
    }
    return found;
    """)
    if result:
        print(f"   ✓ Found {len(result)} Socket.IO connection(s):")
        for ws in result:
            state = {0: 'CONNECTING', 1: 'OPEN', 2: 'CLOSING', 3: 'CLOSED'}.get(ws['readyState'], 'UNKNOWN')
            print(f"      - {ws['key']}: {state}")
    else:
        print("   ❌ No Socket.IO connections found")
except Exception as e:
    print(f"   ❌ Error: {e}")

# Test 3: Try to extract chart data
print("\n[3] Chart Data Extraction:")
try:
    result = driver.execute_script("""
    var candles = [];
    var keys = Object.keys(window);
    
    // Look for any array with OHLC structure
    for (var i = 0; i < keys.length; i++) {
        try {
            var obj = window[keys[i]];
            if (obj && Array.isArray(obj) && obj.length > 5) {
                var sample = obj[0];
                if (sample && typeof sample === 'object') {
                    if ((sample.open || sample.o) && (sample.close || sample.c)) {
                        return {
                            found: true,
                            key: keys[i],
                            count: obj.length,
                            sample: {
                                time: sample.time || sample.timestamp || sample.ts || sample.t,
                                open: sample.open || sample.o,
                                high: sample.high || sample.h,
                                low: sample.low || sample.l,
                                close: sample.close || sample.c
                            }
                        };
                    }
                }
            }
        } catch(e) {}
    }
    return {found: false};
    """)
    if result.get('found'):
        print(f"   ✓ Found candle data in window.{result['key']}")
        print(f"      Count: {result['count']} candles")
        print(f"      Sample: {result['sample']}")
    else:
        print("   ❌ No candle data found in window objects")
except Exception as e:
    print(f"   ❌ Error: {e}")

# Test 4: Try to get live price
print("\n[4] Live Price Extraction:")
try:
    result = driver.execute_script("""
    var selectors = [
        '.current-price-block .price',
        '.chart-current-price',
        '.price-val',
        '[class*="current-price"]',
        '[class*="strike-price"]'
    ];
    
    for (var i = 0; i < selectors.length; i++) {
        var els = document.querySelectorAll(selectors[i]);
        for (var j = 0; j < els.length; j++) {
            var txt = (els[j].innerText || '').replace(/[^0-9.]/g, '');
            var val = parseFloat(txt);
            if (!isNaN(val) && val > 0 && txt.indexOf('.') > -1) {
                return {
                    found: true,
                    selector: selectors[i],
                    price: val,
                    text: els[j].innerText
                };
            }
        }
    }
    return {found: false};
    """)
    if result.get('found'):
        print(f"   ✓ Found live price: {result['price']}")
        print(f"      Selector: {result['selector']}")
        print(f"      Raw text: {result['text']}")
    else:
        print("   ❌ No live price found")
except Exception as e:
    print(f"   ❌ Error: {e}")

# Test 5: Monitor WebSocket messages for 10 seconds
print("\n[5] WebSocket Message Monitor (10 seconds):")
print("   Watching for incoming messages...")

# Inject message logger
driver.execute_script("""
window.__qx_debug_messages = [];
for (var key in window) {
    try {
        var obj = window[key];
        if (obj && obj.engine && obj.engine.transport && obj.engine.transport.ws) {
            var ws = obj.engine.transport.ws;
            ws.addEventListener('message', function(event) {
                var data = event.data;
                if (typeof data === 'string' && data.length < 500) {
                    window.__qx_debug_messages.push({
                        time: Date.now(),
                        data: data.substring(0, 200)
                    });
                }
            });
        }
    } catch(e) {}
}
""")

time.sleep(10)

try:
    messages = driver.execute_script("return window.__qx_debug_messages || [];")
    if messages:
        print(f"   ✓ Captured {len(messages)} messages")
        print("   Recent messages:")
        for msg in messages[-5:]:
            ts = datetime.fromtimestamp(msg['time']/1000).strftime('%H:%M:%S')
            print(f"      [{ts}] {msg['data'][:100]}")
    else:
        print("   ❌ No messages captured")
except Exception as e:
    print(f"   ❌ Error: {e}")

# Test 6: Check Chrome DevTools Network logs
print("\n[6] Chrome Performance Logs (WebSocket frames):")
try:
    logs = driver.get_log('performance')
    ws_frames = 0
    for log in logs[-50:]:  # Check last 50 logs
        try:
            msg = json.loads(log['message'])
            method = msg.get('message', {}).get('method', '')
            if 'webSocket' in method.lower():
                ws_frames += 1
        except:
            pass
    print(f"   WebSocket frames in last 50 logs: {ws_frames}")
    if ws_frames == 0:
        print("   ⚠️  No WebSocket activity detected in performance logs")
except Exception as e:
    print(f"   ❌ Error: {e}")

print("\n" + "="*60)
print("DIAGNOSTIC COMPLETE")
print("="*60)
print("\nPress ENTER to close browser...")
input()

driver.quit()
