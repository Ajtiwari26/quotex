# Persistent Browser Architecture - Quick Start Guide

## The Problem We're Solving
Your current script keeps analyzing stale data because:
1. We can't see what WebSocket events Quotex is actually sending
2. Every restart requires re-login and wastes time
3. Hard to debug live data issues

## The Solution: Two-Step Architecture

### Step 1: Launch Persistent Chrome (Once)
```bash
python3 chrome_launcher.py
```

This will:
- Open Chrome with remote debugging enabled
- Use a persistent profile (saves your login)
- Stay open in the background
- Allow other scripts to connect to it

**What to do:**
1. Chrome opens → Login to Quotex
2. Navigate to the trading page
3. Select your pair (e.g., EURAUD_otc)
4. Leave this terminal/window running
5. Don't close Chrome!

### Step 2: Run the Analyzer (Iterate Freely)
```bash
python3 quotex_analyzer.py
```

This will:
- Connect to the existing Chrome in milliseconds
- Inject the WebSocket interceptor
- Show you EVERY event coming through
- Log all ticks being captured
- Display real-time stats

**What you'll see:**
```
🔍 NEW EVENT: instruments/list
   Data: [[368, 'ATOUSD_otc', 'Cosmos (OTC)', ...]]

🔍 NEW EVENT: tick
   Data: {'pair': 'EURAUD_otc', 'price': 1.64092, 'time': 1234567890}
   ✅ TICK: EURAUD_otc @ 1.64092

📊 [04:50:15] STATUS
   WS Frames: 245 total (12 this cycle)
   Live ticks: 34
   Tick memory: 34
   Unique events seen: 5
   Event counts: {'tick': 34, 'instruments/list': 2, ...}
   Last price: EURAUD_otc @ 1.64092 (0.5s ago)
```

## The Magic: Rapid Iteration

Once Chrome is running, you can:

1. **Stop the analyzer** (Ctrl+C)
2. **Edit the code** (fix bugs, add features)
3. **Restart the analyzer** (python3 quotex_analyzer.py)
4. **Instant reconnection** - no login, no waiting!

Chrome stays authenticated and connected. You can iterate 100 times without re-logging in.

## What We'll Learn

The analyzer will show us:

### 1. What events are coming through?
```
Event counts:
   instruments/list: 50
   tick: 0              ← Problem! No tick events
   quote: 0
   price_update: 0
```

### 2. What format is the data?
```
🔍 NEW EVENT: price_feed
   Data: {'symbol': 'EURAUD_otc', 'bid': 1.64092, 'ask': 1.64095}
```

### 3. Are we capturing ticks?
```
✅ TICK: EURAUD_otc @ 1.64092
✅ TICK: EURAUD_otc @ 1.64093
✅ TICK: EURAUD_otc @ 1.64091
```

## Debugging Workflow

### If you see "No ticks captured":

1. Check the event log - what events ARE coming through?
2. Look at the data format - does it have price/timestamp?
3. Update `extract_tick_from_data()` to handle that format
4. Stop analyzer, edit code, restart - instant test!

### If you see "WS Frames: 0":

1. WebSocket isn't connected
2. Check if you're on the trading page
3. Try refreshing the page (analyzer will re-inject)
4. Check browser console for errors

### If you see events but no ticks:

1. The event name might be different (not 'tick')
2. The data structure might be different
3. Look at the "NEW EVENT" logs to see the actual format
4. Update the extraction logic

## Once We Find the Right Format

After we identify how Quotex sends live ticks, we'll:

1. Update `extract_tick_from_data()` with the correct logic
2. Test it with the analyzer (instant feedback)
3. Port the fix to `quotex_ai_pipeline.py`
4. Full pipeline will work with live data!

## Advantages

### Old Way (Current Script)
- Launch browser: 30 seconds
- Login: 30 seconds
- Navigate: 10 seconds
- Wait for data: 60 seconds
- Find bug, restart: 130 seconds again!

### New Way (Persistent Browser)
- Launch Chrome once: 70 seconds
- Connect analyzer: 2 seconds
- Find bug, restart: 2 seconds
- Test fix: 2 seconds
- Iterate 10 times: 20 seconds total!

## Files Created

1. **chrome_launcher.py** - Run once, keeps Chrome open
2. **quotex_analyzer.py** - Debug tool, restart freely
3. **quotex_profile/** - Folder storing your login (auto-created)

## Next Steps

1. Run `python3 chrome_launcher.py`
2. Login to Quotex in the opened Chrome
3. In another terminal: `python3 quotex_analyzer.py`
4. Watch the output - share what events you see
5. We'll identify the correct event format
6. Fix the extraction logic
7. Port to main pipeline
8. Profit! 🎯

## Troubleshooting

### "Failed to connect"
- Make sure chrome_launcher.py is running
- Check if Chrome is open
- Try closing all Chrome instances and restart

### "No events showing"
- Are you on the trading page?
- Is a pair selected?
- Try refreshing the page
- Check if chart is visible

### "Events but no ticks"
- This is expected! We need to see the event format first
- Share the "NEW EVENT" logs
- We'll update the extraction logic

## The Goal

Find the answer to: **"What event name and data format does Quotex use for live price ticks?"**

Once we know that, we can fix the main pipeline in minutes.
