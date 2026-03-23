# Quotex Pipeline Troubleshooting Guide

## Problem: Data Not Updating (Stuck Candles/Price)

### Symptoms
- Same number of candles repeating (e.g., "198 candles")
- Timestamp not changing (e.g., "Last: 01:03:00")
- Price frozen at same value
- "No chart history detected" message

### Root Causes

1. **WebSocket not connected** - The interceptor isn't hooking into Quotex's real-time data stream
2. **Chart data not accessible** - JavaScript can't find Quotex's internal candle storage
3. **DOM price element changed** - Quotex updated their HTML structure
4. **Page not fully loaded** - Trading interface didn't finish initializing

### Diagnostic Steps

#### Step 1: Run the diagnostic tool
```bash
python quotex_debug.py
```

This will check:
- WebSocket connections
- Chart data availability
- Live price elements
- Message flow

#### Step 2: Check the status messages

Look for these indicators in the main pipeline:

**Good signs:**
```
📡 [04:23:17] EURAUD_otc: 198 candles | waiting... | Pat: 2 | Sig: 0 | LLM: 1
```

**Bad signs:**
```
📡 [04:23:17] EURAUD_otc: 198 candles | ⚠️ DATA STALE (5m old) | Ticks: 0 | Pat: 2 | Sig: 0 | LLM: 1
```

If you see "DATA STALE", it means:
- No new candles in 2+ minutes
- WebSocket isn't delivering data
- Need to investigate connection

#### Step 3: Check tick memory

If `Ticks: 0` in the status, no live ticks are being captured. This means:
- WebSocket interceptor failed
- Need to manually inspect the page

### Solutions

#### Solution 1: Refresh chart history periodically

The updated pipeline now automatically refreshes chart data every 30 seconds if no ticks are coming in. You should see:
```
🔄 Refreshed 5 candles from chart
```

#### Solution 2: Verify WebSocket connection

After pressing ENTER in the main script, check the diagnostics output:
```
🔍 Running diagnostics...
   WebSocket found: True (count: 1)
   Socket.IO found: True
   Chart canvas: True
   Price element: True
```

If any are False, the page isn't ready.

#### Solution 3: Manual inspection

Open Chrome DevTools (F12) and run:
```javascript
// Check for Socket.IO
for (var key in window) {
    var obj = window[key];
    if (obj && obj.engine && obj.engine.transport) {
        console.log("Found Socket.IO:", key, obj.engine.transport.ws.readyState);
    }
}

// Check for candle data
Object.keys(window).forEach(key => {
    var obj = window[key];
    if (Array.isArray(obj) && obj.length > 10 && obj[0].open) {
        console.log("Found candles:", key, obj.length);
    }
});
```

#### Solution 4: Restart with fresh session

Sometimes Quotex's WebSocket doesn't initialize properly:

1. Close the browser completely
2. Clear browser cache
3. Restart the script
4. Wait for the trading page to fully load (all charts visible)
5. Press ENTER

### Understanding the Data Flow

```
Quotex WebSocket → Interceptor → tick_memory → build_candles_from_ticks() → candle_store
                                                                                    ↓
                                                                            analysis_worker()
```

If data is stuck, the break is usually at:
1. **WebSocket → Interceptor**: Connection not hooked
2. **Interceptor → tick_memory**: Events not being parsed correctly
3. **Chart extraction**: Fallback not finding data

### New Features in Updated Pipeline

1. **Automatic chart refresh**: Every 30 seconds if no ticks
2. **Data staleness detection**: Warns if candles are >2 minutes old
3. **Enhanced diagnostics**: Shows WebSocket status on startup
4. **Better error messages**: Shows what failed during extraction

### Quick Fixes

**If you see "No chart history detected":**
- Wait 30 seconds, it will auto-refresh
- Check if you're on the trading page (not login/dashboard)
- Verify a pair is selected and chart is visible

**If candles never update:**
- Run `python quotex_debug.py` to diagnose
- Check if WebSocket readyState is 1 (OPEN)
- Try switching to a different pair on Quotex

**If price is stuck:**
- The DOM price fallback should kick in
- Check if price element exists in DevTools
- Update `JS_GET_LIVE_PRICE` selectors if Quotex changed their HTML

### Advanced Debugging

Enable verbose logging by adding this after imports:
```python
import logging
logging.basicConfig(level=logging.DEBUG)
```

Monitor raw WebSocket frames:
```python
# In the main loop, add:
if ws_frames > 0:
    print(f"   [DEBUG] Captured {ws_frames} WS frames")
```

### Common Quotex Issues

1. **Binary WebSocket data**: Quotex sometimes sends binary frames that can't be parsed as JSON
2. **Encrypted ticks**: Some tick data is encrypted/compressed
3. **Rate limiting**: Too many requests can cause connection drops
4. **Session timeout**: Need to re-login after ~30 minutes

### When All Else Fails

If nothing works:
1. Check if Quotex updated their platform
2. Use browser DevTools Network tab to inspect WebSocket messages
3. Look for new event names or data structures
4. Update the `extract_ticks_from_data()` function with new patterns
