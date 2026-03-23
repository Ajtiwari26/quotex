#!/usr/bin/env python3
"""
TradingView Data Ingestion Test
================================
Validates that we can:
  1. Connect to TradingView via Chrome
  2. Inject the WebSocket interceptor
  3. Parse ~m~[len]~m~[JSON] frames
  4. Extract live price ticks (pair, price, timestamp)
  5. Build OHLC candles from the tick stream

Run: python3 tv_data_test.py
"""

import time
import json
import re
import sys
from collections import deque
from datetime import datetime

import undetected_chromedriver as uc
import pandas as pd
import numpy as np

# ── CONFIG ──────────────────────────────────────────────────
TEST_DURATION = 60          # seconds to capture data
TICK_MEMORY = deque(maxlen=5000)

# ── TV MESSAGE PARSER ───────────────────────────────────────
def parse_tv_messages(payload):
    """Parse TradingView ~m~[len]~m~ framing into JSON objects."""
    messages = []
    while payload:
        match = re.match(r'~m~(\d+)~m~', payload)
        if not match:
            break
        length = int(match.group(1))
        prefix_len = len(match.group(0))
        json_str = payload[prefix_len : prefix_len + length]
        try:
            messages.append(json.loads(json_str))
        except json.JSONDecodeError:
            pass
        payload = payload[prefix_len + length:]
    return messages

# ── JS INTERCEPTOR (same as pipeline) ──────────────────────
JS_INTERCEPTOR = """
(function() {
    if (window.__tv_test) return 'ALREADY';
    window.__tv_test = true;
    window.__tv_buf = [];
    var Orig = window.WebSocket;
    var _add = EventTarget.prototype.addEventListener;

    function hook(event) {
        if (typeof event.data === 'string') {
            window.__tv_buf.push({ts: Date.now(), data: event.data});
        }
        if (window.__tv_buf.length > 500) window.__tv_buf = window.__tv_buf.slice(-200);
    }

    EventTarget.prototype.addEventListener = function(type, fn, opts) {
        var r = _add.call(this, type, fn, opts);
        if (this instanceof WebSocket && type === 'message' && !this.__tv_h) {
            this.__tv_h = true;
            _add.call(this, 'message', hook);
        }
        return r;
    };

    var proto = WebSocket.prototype;
    var desc = Object.getOwnPropertyDescriptor(proto, 'onmessage');
    if (desc) {
        Object.defineProperty(proto, 'onmessage', {
            get: function() { return this.__tv_omsg; },
            set: function(fn) {
                this.__tv_omsg = fn;
                if (!this.__tv_hm) { this.__tv_hm = true; _add.call(this, 'message', hook); }
                if (desc.set) desc.set.call(this, fn);
            },
            configurable: true
        });
    }

    window.WebSocket = function(url, protocols) {
        var ws = protocols !== undefined ? new Orig(url, protocols) : new Orig(url);
        _add.call(ws, 'message', hook);
        ws.__tv_h = true;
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

# ── EXTRACT TICKS ───────────────────────────────────────────
def pull_ticks(driver):
    """Pull buffered WS frames from the browser and extract price ticks."""
    ticks = 0
    try:
        raw = driver.execute_script(
            "var b=window.__tv_buf||[];window.__tv_buf=[];return JSON.stringify(b);"
        )
        if not raw or raw == '[]':
            return 0
        for item in json.loads(raw):
            payload = item.get('data', '')
            for msg in parse_tv_messages(payload):
                if isinstance(msg, dict) and msg.get('m') == 'qsd':
                    p = msg.get('p', [])
                    if len(p) >= 2 and isinstance(p[1], dict):
                        pair = p[1].get('n', 'UNKNOWN')
                        v = p[1].get('v', {})
                        if 'lp' in v:
                            TICK_MEMORY.append([pair, time.time(), float(v['lp']), 0])
                            ticks += 1
    except Exception as e:
        print(f"  ⚠️  pull error: {e}")
    return ticks

def pull_perf_ticks(driver):
    """Fallback: Chrome performance log extraction."""
    ticks = 0
    try:
        for log in driver.get_log('performance'):
            msg = json.loads(log['message'])
            if msg.get('message', {}).get('method') == 'Network.webSocketFrameReceived':
                payload = msg['message']['params'].get('response', {}).get('payloadData', '')
                if payload:
                    for m in parse_tv_messages(payload):
                        if isinstance(m, dict) and m.get('m') == 'qsd':
                            p = m.get('p', [])
                            if len(p) >= 2 and isinstance(p[1], dict):
                                pair = p[1].get('n', 'UNKNOWN')
                                v = p[1].get('v', {})
                                if 'lp' in v:
                                    TICK_MEMORY.append([pair, time.time(), float(v['lp']), 0])
                                    ticks += 1
    except Exception:
        pass
    return ticks

# ── MAIN TEST ───────────────────────────────────────────────
def main():
    print("=" * 60)
    print("🧪 TRADINGVIEW DATA INGESTION TEST")
    print("=" * 60)

    # 1. Launch browser
    print("\n[1/6] 🚀 Launching Chrome...")
    options = uc.ChromeOptions()
    options.add_argument('--disable-blink-features=AutomationControlled')
    options.set_capability('goog:loggingPrefs', {'performance': 'ALL'})
    driver = uc.Chrome(options=options, version_main=None)
    driver.maximize_window()
    driver.execute_cdp_cmd('Network.enable', {})
    print("  ✅ Chrome launched")

    # 2. Open TradingView
    print("\n[2/6] 📍 Opening TradingView...")
    driver.get("https://www.tradingview.com/chart/")
    print("  ✅ Page loaded")

    print("\n⏳  Log in, select your pair (e.g. FX:USDJPY), then press ENTER...")
    input()

    # 3. Inject interceptor
    print("\n[3/6] 🔧 Injecting WebSocket interceptor...")
    result = driver.execute_script(JS_INTERCEPTOR)
    print(f"  ✅ Interceptor: {result}")

    # 4. Capture ticks for TEST_DURATION seconds
    print(f"\n[4/6] 📡 Capturing data for {TEST_DURATION} seconds...")
    start = time.time()
    total_js = 0
    total_perf = 0

    while time.time() - start < TEST_DURATION:
        js = pull_ticks(driver)
        perf = pull_perf_ticks(driver)
        total_js += js
        total_perf += perf

        elapsed = int(time.time() - start)
        if elapsed % 10 == 0 and elapsed > 0:
            print(f"  ⏱  {elapsed}s | JS: {total_js} ticks | PerfLog: {total_perf} ticks | Memory: {len(TICK_MEMORY)}")

        time.sleep(0.1)

    total_ticks = len(TICK_MEMORY)
    print(f"\n  📊 Capture complete: {total_ticks} total ticks")

    # 5. Validate tick data
    print(f"\n[5/6] 🔍 Validating tick data...")
    errors = []

    if total_ticks == 0:
        errors.append("❌ ZERO ticks captured — interceptor may not be hooking the WS")
        print(f"  {errors[-1]}")
    else:
        print(f"  ✅ {total_ticks} ticks captured")

        df = pd.DataFrame(list(TICK_MEMORY), columns=['pair', 'timestamp', 'price', 'direction'])

        # Check pairs
        pairs = df['pair'].unique()
        print(f"  ✅ Pairs seen: {', '.join(pairs[:10])}{'...' if len(pairs)>10 else ''}")

        # Check prices are reasonable numbers
        zero_prices = (df['price'] == 0).sum()
        if zero_prices > 0:
            errors.append(f"❌ {zero_prices} ticks have price=0")
            print(f"  {errors[-1]}")
        else:
            print(f"  ✅ All prices are non-zero (range: {df['price'].min():.5f} — {df['price'].max():.5f})")

        # Check timestamps are recent
        now = time.time()
        stale = (df['timestamp'] < now - 120).sum()
        if stale > total_ticks * 0.5:
            errors.append(f"⚠️  {stale}/{total_ticks} ticks have stale timestamps")
            print(f"  {errors[-1]}")
        else:
            print(f"  ✅ Timestamps look fresh")

        # Show sample ticks
        print(f"\n  📋 Sample ticks (last 5):")
        for _, row in df.tail(5).iterrows():
            ts = datetime.fromtimestamp(row['timestamp']).strftime('%H:%M:%S')
            print(f"     [{ts}] {row['pair']:>20s} @ {row['price']:.5f}")

    # 6. Build candles test
    print(f"\n[6/6] 🕯️  Testing candle building...")

    if total_ticks < 10:
        errors.append("❌ Not enough ticks to build candles")
        print(f"  {errors[-1]}")
    else:
        df = pd.DataFrame(list(TICK_MEMORY), columns=['pair', 'timestamp', 'price', 'direction'])
        df['datetime'] = pd.to_datetime(df['timestamp'], unit='s')
        df.set_index('datetime', inplace=True)

        try:
            candles = df.resample('30s').agg({
                'price': ['first', 'max', 'min', 'last', 'count'],
                'direction': 'mean'
            }).dropna()
            candles.columns = ['open', 'high', 'low', 'close', 'volume', 'buying_pressure']

            if len(candles) == 0:
                errors.append("❌ Candle building produced 0 candles")
                print(f"  {errors[-1]}")
            else:
                print(f"  ✅ Built {len(candles)} candles (30-second)")
                print(f"\n  📋 Last 3 candles:")
                for idx, row in candles.tail(3).iterrows():
                    print(f"     [{idx.strftime('%H:%M:%S')}] O={row['open']:.5f} H={row['high']:.5f} L={row['low']:.5f} C={row['close']:.5f} Vol={int(row['volume'])}")
        except Exception as e:
            errors.append(f"❌ Candle building error: {e}")
            print(f"  {errors[-1]}")

    # ── RESULT ──
    print("\n" + "=" * 60)
    if errors:
        print(f"⚠️  TEST COMPLETED WITH {len(errors)} ISSUE(S):")
        for e in errors:
            print(f"   {e}")
    else:
        print("✅ ALL TESTS PASSED — TradingView data pipeline is healthy!")
        print("   You can now run: python3 tv_ai_pipeline.py")
    print("=" * 60)

    driver.quit()

if __name__ == '__main__':
    main()
