import json
import base64
import time
import re
import undetected_chromedriver as uc

def parse_chrome_ws_frame(payload):
    results = []
    if not payload or len(payload) < 2: return results
    if payload in ('2', '3', '40', '41'): return results
    
    if payload.startswith('42'):
        try:
            json_data = json.loads(payload[2:])
            if isinstance(json_data, list) and len(json_data) >= 2:
                results.append((json_data[0], json_data[1]))
        except: pass
    elif payload.startswith('45') or payload.startswith('46'):
        results.append(('BINARY_EVENT', payload[:100]))
    elif len(payload) > 50:
        try:
            padded = payload
            missing = len(padded) % 4
            if missing: padded += '=' * (4 - missing)
            decoded = base64.b64decode(padded).decode('utf-8', errors='ignore')
            if '[' in decoded or '{' in decoded:
                results.append(('BASE64_PAYLOAD', decoded[:200]))
        except: pass
    return results

print("Starting WS Sniffer...")
options = uc.ChromeOptions()
options.add_argument('--disable-blink-features=AutomationControlled')
options.set_capability('goog:loggingPrefs', {'performance': 'ALL'})
driver = uc.Chrome(options=options, version_main=None)

driver.get("https://qxbroker.com")
print("Login and go to trading page. Put your mouse over the pairs list, then press ENTER.")
input()

print("\n--- SNIFFING WEBSOCKET TRAFFIC (Switch pairs now!) ---")
start = time.time()
try:
    while time.time() - start < 30:
        try: logs = driver.get_log('performance')
        except: logs = []
        for log in logs:
            msg = json.loads(log['message'])
            method = msg.get('message', {}).get('method', '')
            if method == 'Network.webSocketFrameReceived':
                params = msg.get('message', {}).get('params', {})
                response = params.get('response', {})
                payload = response.get('payloadData', '')
                
                # Check for large payloads or specific keywords
                if len(payload) > 500:
                    print(f"\n[LARGE PAYLOAD] Length: {len(payload)}")
                    print(f"Preview: {payload[:200]}...")
                
                parsed = parse_chrome_ws_frame(payload)
                for event, data in parsed:
                    data_str = str(data)
                    if 'history' in data_str.lower() or 'candles' in data_str.lower() or 'chart' in data_str.lower() or len(data_str) > 200:
                        print(f"\n[EVENT: {event}]")
                        print(f"Data snippet: {data_str[:500]}")
                        
        time.sleep(0.1)
except KeyboardInterrupt:
    pass
print("Done sniffing.")
driver.quit()
