import asyncio
import websockets
import json
import time
import requests
import datetime

BINANCE_WS = "wss://stream.binance.com:9443/ws/btcusdt@trade"
PM_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

spike_threshold = 19.70
last_binance_spike = None
last_binance_price = None
price_change_times = []
spike_reactions = []
current_tokens = {"up": None, "down": None}

def ts():
    return time.strftime('%H:%M:%S.') + f"{int(time.time() * 1000) % 1000:03d}"

def get_current_market():
    now = datetime.datetime.utcnow()
    minute_block = (now.minute // 15) * 15
    window = now.replace(minute=minute_block, second=0, microsecond=0)
    base_ts = int(window.timestamp())
    for offset in [0, 900, -900]:
        slug = f'btc-updown-15m-{base_ts + offset}'
        url = f'https://gamma-api.polymarket.com/markets/slug/{slug}'
        try:
            r = requests.get(url, timeout=5)
            if r.status_code == 200:
                m = r.json()
                if m.get('acceptingOrders'):
                    token_ids = m.get('clobTokenIds', '[]')
                    outcomes = m.get('outcomes', '[]')
                    if isinstance(token_ids, str):
                        token_ids = json.loads(token_ids)
                    if isinstance(outcomes, str):
                        outcomes = json.loads(outcomes)
                    result = {}
                    for label, tid in zip(outcomes, token_ids):
                        result[label.lower()] = tid
                    return slug, result
        except Exception as e:
            print(f"[{ts()}][ERROR] Market discovery: {e}")
    return None, {}

async def market_poller():
    global current_tokens
    while True:
        slug, tokens = get_current_market()
        if tokens:
            up = tokens.get("up") or tokens.get("Up")
            down = tokens.get("down") or tokens.get("Down")
            if up != current_tokens["up"] or down != current_tokens["down"]:
                current_tokens["up"] = up
                current_tokens["down"] = down
                print(f"[{ts()}][MARKET CHANGE] {slug}")
                print(f"  UP:   {up[:16]}...")
                print(f"  DOWN: {down[:16]}...")
        await asyncio.sleep(30)

async def binance_listener():
    global last_binance_spike, last_binance_price
    async with websockets.connect(BINANCE_WS) as ws:
        async for msg in ws:
            data = json.loads(msg)
            price = float(data['p'])
            if last_binance_price is not None:
                move = abs(price - last_binance_price)
                if move >= spike_threshold:
                    last_binance_spike = time.time()
                    direction = "UP" if price > last_binance_price else "DOWN"
                    print(f"\n[{ts()}][BINANCE SPIKE] ${move:.2f} {direction} | BTC=${price:.2f}")
            last_binance_price = price

async def pm_listener():
    global last_binance_spike, price_change_times, current_tokens

    while not current_tokens["up"]:
        await asyncio.sleep(0.5)

    while True:
        token_list = [t for t in current_tokens.values() if t]
        if not token_list:
            await asyncio.sleep(1)
            continue

        try:
            async with websockets.connect(PM_WS) as ws:
                await ws.send(json.dumps({
                    "assets_ids": token_list,
                    "type": "market"
                }))
                print(f"[{ts()}][WS] Subscribed to {len(token_list)} tokens")

                window_start = time.time()
                event_count = 0
                subscribed_tokens = set(token_list)

                async for msg in ws:
                    now = time.time()

                    # Reconnect if market rolled over
                    new_tokens = set(t for t in current_tokens.values() if t)
                    if new_tokens != subscribed_tokens:
                        print(f"[{ts()}][WS] Tokens changed — reconnecting...")
                        break

                    try:
                        data = json.loads(msg)
                    except:
                        continue

                    items = data if isinstance(data, list) else [data]

                    for event in items:
                        event_type = event.get("event_type", "")

                        # --- PRICE CHANGE EVENT ---
                        if event_type == "price_change":
                            event_count += 1
                            price_change_times.append(now)

                            # Activity rate every 5 seconds
                            if now - window_start >= 5.0:
                                rate = event_count / (now - window_start)
                                print(f"[{ts()}][ACTIVITY] {event_count} price_change events in {now-window_start:.1f}s → {rate:.1f}/sec")
                                event_count = 0
                                window_start = now

                            # MM reaction measurement after Binance spike
                            if last_binance_spike and (now - last_binance_spike) < 2.0:
                                delta_ms = (now - last_binance_spike) * 1000
                                changes = event.get("price_changes", [])
                                for c in changes:
                                    # Raw unfiltered — log everything
                                    raw_size = c.get("size", "0")
                                    size = float(raw_size or 0)
                                    side = c.get("side", "").upper()
                                    price = c.get("price", "?")
                                    asset_id = c.get("asset_id", "")
                                    token_label = "UP" if asset_id == current_tokens.get("up") else "DOWN"
                                    best_bid = c.get("best_bid", "?")
                                    best_ask = c.get("best_ask", "?")

                                    if size == 0:
                                        action = "CANCELLED"
                                    else:
                                        action = f"resized → {size:.4f}"

                                    print(f"[{ts()}][MM REACT] {delta_ms:7.2f}ms | {token_label} | side={side} price={price} {action} | best_bid={best_bid} best_ask={best_ask}")
                                    spike_reactions.append((delta_ms, side, action))

                        # --- BOOK SNAPSHOT EVENT ---
                        elif event.get("bids") is not None or event.get("asks") is not None:
                            bids = event.get("bids", [])
                            asks = event.get("asks", [])
                            asset_id = event.get("asset_id", "")
                            label = "UP" if asset_id == current_tokens.get("up") else "DOWN"

                            # Sort to find best prices — no data removed
                            sorted_bids = sorted(bids, key=lambda x: float(x.get("price", 0)), reverse=True)
                            sorted_asks = sorted(asks, key=lambda x: float(x.get("price", 0)))

                            best_bid = sorted_bids[0].get("price", "?") if sorted_bids else "?"
                            best_ask = sorted_asks[0].get("price", "?") if sorted_asks else "?"
                            best_bid_size = sorted_bids[0].get("size", "?") if sorted_bids else "?"
                            best_ask_size = sorted_asks[0].get("size", "?") if sorted_asks else "?"

                            print(f"[{ts()}][BOOK SNAP] {label} | bid={best_bid}(sz={best_bid_size}) ask={best_ask}(sz={best_ask_size}) | {len(bids)} bid levels {len(asks)} ask levels")

        except Exception as e:
            print(f"[{ts()}][WS ERROR] {e} — reconnecting in 2s...")
            await asyncio.sleep(2)

async def summary():
    await asyncio.sleep(3600)
    print("\n" + "="*60)
    print("SESSION SUMMARY")
    print("="*60)
    if spike_reactions:
        deltas = [r[0] for r in spike_reactions]
        cancels = [r for r in spike_reactions if r[2] == "CANCELLED"]
        print(f"Total MM reactions:            {len(spike_reactions)}")
        print(f"Cancellations:                 {len(cancels)}")
        print(f"Fastest MM reaction:           {min(deltas):.2f}ms")
        print(f"Average MM reaction:           {sum(deltas)/len(deltas):.2f}ms")
        print(f"Slowest MM reaction:           {max(deltas):.2f}ms")
        faster = sum(1 for d in deltas if d < 1.4)
        print(f"Reactions faster than 1.4ms:   {faster}/{len(deltas)}")
        print(f"Reactions slower than 1.4ms:   {len(deltas)-faster}/{len(deltas)}")
    else:
        print("No spike reactions captured")
    print(f"Total price_change events:     {len(price_change_times)}")
    if price_change_times and len(price_change_times) > 1:
        duration = price_change_times[-1] - price_change_times[0]
        print(f"Average rate:                  {len(price_change_times)/duration:.1f}/sec")

async def main():
    print(f"[{ts()}] Discovering current BTC 15m market...")
    slug, tokens = get_current_market()
    if tokens:
        current_tokens["up"] = tokens.get("up") or tokens.get("Up")
        current_tokens["down"] = tokens.get("down") or tokens.get("Down")
        print(f"[{ts()}] Found: {slug}")
        print(f"  UP:   {current_tokens['up'][:16]}...")
        print(f"  DOWN: {current_tokens['down'][:16]}...")
    else:
        print(f"[{ts()}] No active market — will keep polling")

    print(f"\nSpike threshold: ${spike_threshold} | Your latency: ~1.4ms")
    print("-"*60)

    await asyncio.gather(
        binance_listener(),
        pm_listener(),
        market_poller(),
        summary()
    )

asyncio.run(main())
