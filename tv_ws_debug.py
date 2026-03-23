import time
import json
import base64
import re
from datetime import datetime
import undetected_chromedriver as uc

JS_WEBSOCKET_INTERCEPTOR = """
(function() {
    if (window.__tv_interceptor) return 'ALREADY_INSTALLED';
    window.__tv_interceptor = true;
    
    window.__tv_buffer = [];
    window.__tv_frame_count = 0;
    
    var OriginalWebSocket = window.WebSocket;
    var originalAddEventListener = EventTarget.prototype.addEventListener;
    
    function interceptMessage(event) {
        window.__tv_frame_count++;
        var data = event.data;
        
        var preview = '';
        if (typeof data === 'string') {
            preview = data.length > 200 ? data.substring(0, 200) + '...' : data;
            window.__tv_buffer.push({ts: Date.now(), type: 'text', data: preview});
        } else if (data instanceof ArrayBuffer) {
            var arr = new Uint8Array(data);
            preview = 'BINARY[' + arr.length + ']:' + Array.from(arr.slice(0, 50)).map(function(b) { return b.toString(16).padStart(2, '0'); }).join('');
            window.__tv_buffer.push({ts: Date.now(), type: 'binary', data: preview});
        }
        
        if (window.__tv_buffer.length > 200) {
            window.__tv_buffer = window.__tv_buffer.slice(-100);
        }
    }
    
    var _origAddListener = EventTarget.prototype.addEventListener;
    EventTarget.prototype.addEventListener = function(type, listener, options) {
        var result = _origAddListener.call(this, type, listener, options);
        if (this instanceof WebSocket && type === 'message' && !this.__tv_hooked) {
            this.__tv_hooked = true;
            _origAddListener.call(this, 'message', interceptMessage);
        }
        return result;
    };
    
    var wsProto = WebSocket.prototype;
    var origOnMsgDesc = Object.getOwnPropertyDescriptor(wsProto, 'onmessage');
    if (origOnMsgDesc) {
        Object.defineProperty(wsProto, 'onmessage', {
            get: function() { return this.__tv_orig_onmessage; },
            set: function(fn) {
                this.__tv_orig_onmessage = fn;
                if (!this.__tv_hooked_onmsg) {
                    this.__tv_hooked_onmsg = true;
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
        ws.__tv_hooked = true;
        // Log connection attempts
        window.__tv_buffer.push({ts: Date.now(), type: 'connect', url: url});
        return ws;
    };
    window.WebSocket.prototype = OriginalWebSocket.prototype;
    window.WebSocket.CONNECTING = OriginalWebSocket.CONNECTING;
    window.WebSocket.OPEN = OriginalWebSocket.OPEN;
    window.WebSocket.CLOSING = OriginalWebSocket.CLOSING;
    window.WebSocket.CLOSED = OriginalWebSocket.CLOSED;
    
    return 'INSTALLED';
})();
"""

def extract_tv_frames(driver):
    """Pull intercepted frames from the JS object"""
    try:
        raw = driver.execute_script("var buf=window.__tv_buffer||[];window.__tv_buffer=[];return JSON.stringify(buf);")
        if not raw or raw == '[]':
            return []
        return json.loads(raw)
    except:
        return []

def run_debug():
    print("🚀 TradingView WebSocket Debugger")
    
    options = uc.ChromeOptions()
    options.add_argument('--disable-blink-features=AutomationControlled')
    options.set_capability('goog:loggingPrefs', {'performance': 'ALL'})
    
    driver = uc.Chrome(options=options, version_main=None)
    driver.execute_cdp_cmd('Network.enable', {})
    
    print("\n📍 Opening TradingView...")
    driver.get("https://www.tradingview.com/chart/")
    
    print("\n⏳ Login and configure your chart, then press ENTER...")
    input()
    
    print("\n🔧 Injecting interceptor...")
    try:
        driver.execute_script(JS_WEBSOCKET_INTERCEPTOR)
        print("✓ Interceptor injected")
    except Exception as e:
        print(f"⚠️ Injection failed: {e}")
        
    print("\n🔍 Listening for WebSocket data for 60 seconds...")
    start_time = time.time()
    
    while time.time() - start_time < 60:
        frames = extract_tv_frames(driver)
        for f in frames:
            now = datetime.now().strftime('%H:%M:%S.%f')[:-3]
            msg_type = f.get('type')
            
            print(f"\n{'-'*60}")
            print(f"[{now}] Type: {msg_type}")
            
            if msg_type == 'connect':
                print(f"URL: {f.get('url')}")
            else:
                print(f"Data: {f.get('data')}")
        
        # Also check Chrome perf logs
        try:
            logs = driver.get_log('performance')
            for log in logs:
                msg = json.loads(log['message'])
                method = msg.get('message', {}).get('method', '')
                
                if method == 'Network.webSocketFrameReceived':
                    params = msg.get('message', {}).get('params', {})
                    response = params.get('response', {})
                    payload = response.get('payloadData', '')
                    
                    if len(payload) > 0 and payload not in ['~m~3~m~~h~1', '~m~3~m~~h~2']: # ignore heartbeats
                        print(f"\n{'-'*60}")
                        print(f"[{datetime.now().strftime('%H:%M:%S.%f')[:-3]}] [PERF_LOG] Text Frame")
                        preview = payload[:300] + '...' if len(payload) > 300 else payload
                        print(f"Data: {preview}")
        except Exception as e:
            pass
            
        time.sleep(1)
        
    print("\n⏹ Debug complete. Closing.")
    driver.quit()

if __name__ == '__main__':
    run_debug()
