"""
binance_audit.py — Quick field dump from Binance btcusdt@trade

Grabs 5 trade messages, prints every field with type and value, exits.

Usage: python3 binance_audit.py
"""

import asyncio
import json
import sys

try:
    import websockets
except ImportError:
    print("ERROR: pip install websockets --break-system-packages")
    sys.exit(1)

BINANCE_URL = "wss://stream.binance.com:9443/ws/btcusdt@trade"


async def main():
    print("Connecting to Binance btcusdt@trade...\n")

    try:
        async with websockets.connect(BINANCE_URL) as ws:
            for i in range(5):
                msg = await asyncio.wait_for(ws.recv(), timeout=10.0)
                data = json.loads(msg)

                if i == 0:
                    print("ALL FIELDS IN BINANCE TRADE MESSAGE:")
                    print(f"{'Field':<8} {'Type':<10} {'Sample Value':<30} {'Bot captures?'}")
                    print("-" * 70)

                    captured = {"p"}
                    for k, v in data.items():
                        in_bot = "✓ YES" if k in captured else "✗ NO"
                        print(f"{k:<8} {type(v).__name__:<10} {str(v):<30} {in_bot}")

                    print(f"\nFull sample message:")
                    print(json.dumps(data, indent=2))
                    print()

                # Print subsequent messages compact
                if i > 0:
                    p = data.get("p", "?")
                    q = data.get("q", "?")
                    m = data.get("m", "?")
                    T = data.get("T", "?")
                    print(f"  Trade {i+1}: price={p}  qty={q}  buyer_is_maker={m}  exchange_ts={T}")

    except Exception as e:
        print(f"Error: {e}")

    print("\nDone.")


if __name__ == "__main__":
    asyncio.run(main())