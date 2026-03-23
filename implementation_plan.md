# Fix Quotex WebSocket Candlestick Data Decoding

## Problem
The pipeline opens Quotex in Selenium, intercepts WebSocket traffic via Chrome performance logs, but **never successfully decodes candlestick/quote data**. The code sees frames but gets 0 ticks.

### Root Cause Analysis

The current code has **three critical bugs** in how it parses Socket.IO messages:

1. **Wrong `451-` handling** — `451-` is Socket.IO's `BINARY_EVENT` prefix (Engine.IO type `4` + Socket.IO type `5` + `1` binary attachment). The payload after `451-` is a JSON array with `_placeholder` markers — **not** base64-encoded data. The actual binary data arrives in the **next** WebSocket frame as raw bytes. The code tries to base64-decode subsequent text frames, which will always fail.

2. **`42` events not parsed broadly enough** — `42` is a standard Socket.IO EVENT (Engine.IO `4` + Socket.IO `2`). The current [quotex_final_working.py](file:///Users/ajay/Desktop/quotex/quotex_final_working.py) only looks for `"candles"` events but Quotex sends real-time price ticks under event names like `"signal"`, `"asset"`, `"candle-generated"`, or similar. The main [quotex_ai_pipeline.py](file:///Users/ajay/Desktop/quotex/quotex_ai_pipeline.py) doesn't parse `42` events at all.

3. **No JavaScript-level WebSocket interception** — Chrome's performance log captures WS frames, but Quotex uses Socket.IO's binary protocol extensively. A much more reliable approach is to **inject JavaScript** into the page that hooks into the Socket.IO client instance already running in the browser and emits the decoded data back to us via `console.log` or a custom element.

## Proposed Changes

### Strategy: Dual-approach for maximum reliability

We will implement **two complementary data capture methods**:
- **Method A (Primary)**: Inject JavaScript into the page to tap into Quotex's own Socket.IO client and extract already-decoded candle/tick data.
- **Method B (Fallback)**: Improved Chrome performance log parsing that correctly handles all Socket.IO message types.

---

### Main Pipeline

#### [MODIFY] [quotex_ai_pipeline.py](file:///Users/ajay/Desktop/quotex/quotex_ai_pipeline.py)

**1. Add JavaScript injection for data capture (primary method):**
- After user logs in and presses ENTER, inject a JS script via `driver.execute_script()` that:
  - Finds the active Socket.IO `socket` object on the page (typically `window.io` or accessible via the Socket.IO manager)
  - Hooks into events like `candle-generated`, `signal`, `asset`, [candles](file:///Users/ajay/Desktop/quotex/quotex_ai_pipeline.py#109-126), `tick`, `quotes/generated` etc.
  - Writes decoded data into a hidden DOM element (`<div id="__quotex_feed__">`) as JSON
- Python side polls this DOM element via `driver.execute_script("return document.getElementById('__quotex_feed__').textContent")` and clears it

**2. Fix Chrome performance log parsing (fallback method):**
- Parse `42[...]` messages — strip the `42` prefix and `json.loads()` the rest. Handle ALL event names, not just `"candles"`.
- Parse `451-[...]` messages correctly — extract the event name from the JSON, then mark that the **next binary frame** contains the actual data. Use `struct` or `msgpack` to decode it.
- Parse `452-[...]` (BINARY_ACK) similarly.
- Add proper debug logging: dump first 20 frames with their raw content, type classification, and decode attempts.

**3. Add a robust event name discovery phase:**
- For the first 30 seconds, log ALL unique Socket.IO event names received, so the user can see exactly what Quotex sends.

---

#### [MODIFY] [quotex_final_working.py](file:///Users/ajay/Desktop/quotex/quotex_final_working.py)

Apply the same dual-approach fixes (JS injection + improved log parsing).

---

#### [NEW] [ws_debug.py](file:///Users/ajay/Desktop/quotex/ws_debug.py)

A standalone diagnostic script that:
- Opens Chrome, navigates to Quotex
- After login, dumps ALL WebSocket frames for 60 seconds with full hex/text content
- Classifies each by Socket.IO type
- Shows a summary of event names and data structures found
- This makes future debugging trivial

## Verification Plan

### Manual Verification (User Required)

Since this connects to a live trading platform requiring login credentials, automated testing is not possible for the WebSocket capture itself.

**Steps to verify:**
1. Run `python3 ws_debug.py` from the `/Users/ajay/Desktop/quotex` directory
2. Log into Quotex in the browser that opens, and navigate to a trading pair
3. Press ENTER in the terminal
4. The script should dump all WebSocket frames for ~60 seconds
5. **Expected**: You should see event names like `candle-generated`, `asset`, `signal`, etc. with decoded JSON data containing price information (open, high, low, close, timestamp)
6. After debug verification, run the main pipeline: `python3 launch.py`
7. After login and ENTER, the pipeline should show live tick data with prices updating in real-time
8. Wait 30+ seconds to confirm ticks accumulate (check the tick counter)
9. Wait ~2 minutes to see pattern detection kick in
