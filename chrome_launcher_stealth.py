#!/usr/bin/env python3
"""
Chrome Launcher - Maximum Stealth Version
==========================================
Uses regular Chrome with manual profile to avoid detection.
"""

import os
import time
import sys
import subprocess

PROFILE_FOLDER_NAME = 'quotex_profile'
DEBUGGER_PORT = 9222

def launch_chrome_native():
    print("🚀 LAUNCHING CHROME (Native Stealth Mode)")
    print("="*60)
    
    current_dir = os.getcwd()
    profile_path = os.path.join(current_dir, PROFILE_FOLDER_NAME)
    
    if not os.path.exists(profile_path):
        print(f"📁 Creating profile folder: {PROFILE_FOLDER_NAME}")
        os.makedirs(profile_path)
    
    print(f"📁 Profile: {profile_path}")
    print(f"📡 Debug port: {DEBUGGER_PORT}")
    print("="*60)
    
    # Find Chrome executable
    chrome_paths = [
        '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',  # macOS
        '/usr/bin/google-chrome',  # Linux
        '/usr/bin/chromium-browser',  # Linux Chromium
        'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe',  # Windows
        'C:\\Program Files (x86)\\Google\\Chrome\\Application\\chrome.exe',  # Windows 32-bit
    ]
    
    chrome_path = None
    for path in chrome_paths:
        if os.path.exists(path):
            chrome_path = path
            break
    
    if not chrome_path:
        print("❌ Chrome not found!")
        print("Please install Google Chrome or update chrome_paths in the script")
        sys.exit(1)
    
    print(f"✓ Found Chrome: {chrome_path}")
    
    # Launch Chrome with native command
    cmd = [
        chrome_path,
        f'--user-data-dir={profile_path}',
        f'--remote-debugging-port={DEBUGGER_PORT}',
        '--no-first-run',
        '--no-default-browser-check',
        '--disable-blink-features=AutomationControlled',
        '--disable-features=IsolateOrigins,site-per-process',
        'https://qxbroker.com'
    ]
    
    print("\n⏳ Starting Chrome...")
    try:
        process = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        print("✓ Chrome launched")
        print("\n📍 CHROME IS RUNNING")
        print("   1. Login to Quotex in the browser")
        print("   2. Navigate to trading page")
        print("   3. Select a pair")
        print("   4. Run: python3 quotex_analyzer.py")
        print("\n   Press Ctrl+C to close Chrome")
        
        # Wait for process
        try:
            process.wait()
        except KeyboardInterrupt:
            print("\n⏹ Stopping Chrome...")
            process.terminate()
            process.wait()
            print("✓ Chrome closed")
            
    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    launch_chrome_native()
