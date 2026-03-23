#!/usr/bin/env python3
"""
Chrome Launcher - Persistent Browser for Quotex
================================================
Launches Chrome directly (subprocess) with remote debugging port.
Login manually, then leave it running.
Run quotex_analyzer.py in a second terminal to connect.
"""

import os
import sys
import time
import signal
import subprocess
import platform
import requests

PROFILE_FOLDER_NAME = 'quotex_profile'
DEBUGGER_PORT = 9222

def find_chrome():
    """Find Chrome binary path."""
    if platform.system() == 'Darwin':  # macOS
        paths = [
            '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
            os.path.expanduser('~/Applications/Google Chrome.app/Contents/MacOS/Google Chrome'),
            '/Applications/Chromium.app/Contents/MacOS/Chromium',
        ]
    elif platform.system() == 'Linux':
        paths = ['/usr/bin/google-chrome', '/usr/bin/google-chrome-stable',
                 '/usr/bin/chromium', '/usr/bin/chromium-browser']
    else:  # Windows
        paths = [
            os.path.expandvars(r'%ProgramFiles%\Google\Chrome\Application\chrome.exe'),
            os.path.expandvars(r'%ProgramFiles(x86)%\Google\Chrome\Application\chrome.exe'),
            os.path.expandvars(r'%LocalAppData%\Google\Chrome\Application\chrome.exe'),
        ]
    for p in paths:
        if os.path.exists(p):
            return p
    return None


def is_port_in_use(port):
    """Check if port is already in use."""
    try:
        r = requests.get(f'http://127.0.0.1:{port}/json/version', timeout=2)
        return r.status_code == 200
    except:
        return False


def launch_persistent_chrome():
    print("🚀 LAUNCHING PERSISTENT CHROME INSTANCE")
    print("="*60)

    current_dir = os.getcwd()
    profile_path = os.path.join(current_dir, PROFILE_FOLDER_NAME)

    if not os.path.exists(profile_path):
        print(f"📁 Creating profile folder: {PROFILE_FOLDER_NAME}")
        os.makedirs(profile_path)

    print(f"📁 Profile data: {profile_path}")
    print(f"📡 Remote debugging port: {DEBUGGER_PORT}")
    print("="*60)

    # Check if Chrome is already running on this port
    if is_port_in_use(DEBUGGER_PORT):
        print(f"\n✅ Chrome already running on port {DEBUGGER_PORT}!")
        print("   You can run quotex_analyzer.py now.")
        try:
            r = requests.get(f'http://127.0.0.1:{DEBUGGER_PORT}/json/version', timeout=2)
            info = r.json()
            print(f"   Browser: {info.get('Browser', 'unknown')}")
        except:
            pass
        print("\n   Press Ctrl+C to exit (Chrome stays open)")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\n⏹ Exiting (Chrome stays open)")
        return

    # Find Chrome
    chrome_path = find_chrome()
    if not chrome_path:
        print("❌ Chrome not found! Install Google Chrome first.")
        sys.exit(1)
    print(f"🌐 Chrome: {chrome_path}")

    print("INSTRUCTIONS:")
    print("1. Chrome will open - login to Quotex")
    print("2. Solve any Cloudflare captchas")
    print("3. Go to the TRADING PAGE and select a pair")
    print("4. LEAVE THIS WINDOW OPEN")
    print("5. Run quotex_analyzer.py in another terminal")
    print("="*60)

    # Launch Chrome with debugging port
    chrome_args = [
        chrome_path,
        f'--user-data-dir={profile_path}',
        f'--remote-debugging-port={DEBUGGER_PORT}',
        '--disable-blink-features=AutomationControlled',
        '--no-first-run',
        '--no-default-browser-check',
        '--no-service-autorun',
        '--disable-dev-shm-usage',
        '--disable-background-timer-throttling',
        '--disable-renderer-backgrounding',
        '--disable-backgrounding-occluded-windows',
        'https://qxbroker.com',
    ]

    print("\n⏳ Launching Chrome...")
    try:
        process = subprocess.Popen(chrome_args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except Exception as e:
        print(f"❌ Failed to launch: {e}")
        sys.exit(1)

    # Wait for Chrome to start and debugging port to become available
    print("   Waiting for Chrome to start...")
    for i in range(30):
        time.sleep(1)
        if is_port_in_use(DEBUGGER_PORT):
            break
    else:
        print("⚠️  Chrome started but debugging port not reachable yet.")
        print("   Try running the analyzer anyway — it may still work.")

    if is_port_in_use(DEBUGGER_PORT):
        try:
            r = requests.get(f'http://127.0.0.1:{DEBUGGER_PORT}/json/version', timeout=2)
            info = r.json()
            print(f"✓ Chrome launched — {info.get('Browser', '')}")
        except:
            print("✓ Chrome launched")
    else:
        print("✓ Chrome process started (port may take a moment)")

    print(f"\n📍 CHROME IS RUNNING on port {DEBUGGER_PORT}")
    print("   Login, navigate to trading page, then run quotex_analyzer.py")
    print("   Press Ctrl+C here to close Chrome")

    # Handle Ctrl+C gracefully
    def signal_handler(sig, frame):
        print("\n\n⏹ Shutting down Chrome...")
        try:
            process.terminate()
            process.wait(timeout=5)
        except:
            process.kill()
        print("✓ Chrome closed")
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)

    # Monitor Chrome process
    while True:
        if process.poll() is not None:
            print("\n⏹ Chrome process ended")
            break
        time.sleep(1)


if __name__ == "__main__":
    launch_persistent_chrome()
