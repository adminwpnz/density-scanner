import asyncio
import os
import time
from contextlib import asynccontextmanager
import httpx
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

BINANCE_F = "https://" + "fapi.binance" + ".com/fapi/v1"
BINANCE_S = "https://" + "api.binance" + ".com/api/v3"
BYBIT_V5 = "https://" + "api.bybit" + ".com/v5/market"
OKX_V5 = "https://" + "www.okx" + ".com/api/v5/market"

wall_first_seen: dict[str, float] = {}
latest_walls: list[dict] = []
last_scan_ts: float = 0.0

async def get_top_symbols(client: httpx.AsyncClient) -> list[tuple[str, str, str, float]]:
    targets = []
    try:
        r = await client.get(f"{BINANCE_F}/ticker/24hr")
        if r.status_code == 200:
            items = [x for x in r.json() if x["symbol"].endswith("USDT")]
            items.sort(key=lambda x: float(x.get("quoteVolume", 0)), reverse=True)
            for x in items[:25]:
                targets.append(("binance", "futures", x["symbol"], float(x["lastPrice"])))
    except Exception:
        pass

    try:
        r = await client.get(f"{BINANCE_S}/ticker/24hr")
        if r.status_code == 200:
            items = [x for x in r.json() if x["symbol"].endswith("USDT")]
            items.sort(key=lambda x: float(x.get("quoteVolume", 0)), reverse=True)
            for x in items[:20]:
                targets.append(("binance", "spot", x["symbol"], float(x["lastPrice"])))
    except Exception:
        pass

    for cat, mk in [("linear", "futures"), ("spot", "spot")]:
        try:
            r = await client.get(f"{BYBIT_V5}/tickers", params={"category": cat})
            if r.status_code == 200:
                items = [x for x in r.json().get("data", []) if x["instId"].endswith("-USDT") or x["instId"].endswith("-USDT-SWAP")]
                items.sort(key=lambda x: float(x.get("turnover24h", 0)), reverse=True)
                for x in items[:20]:
                    targets.append(("bybit", mk, x["symbol"], float(x["lastPrice"])))
        except Exception:
            pass

    for inst_type, mk in [("SWAP", "futures"), ("SPOT", "spot")]:
        try:
            r = await client.get(f"{OKX_V5}/tickers", params={"instType": inst_type})
            if r.status_code == 200:
                items = [x for x in r.json().get("data", []) if "-USDT" in x["instId"]]
                items.sort(key=lambda x: float(x.get("volCcy24h", 0)), reverse=True)
                for x in items[:15]:
                    targets.append(("okx", mk, x["instId"], float(x["last"])))
        except Exception:
            pass

    return targets

async def scanner_loop():
    global latest_walls, last_scan_ts
    sem = asyncio.Semaphore(15)
    targets = []
    last_targets_ts = 0.0

    async with httpx.AsyncClient(timeout=8.0) as client:
        while True:
            try:
                now = time.time()
                if now - last_targets_ts > 300 or not targets:
                    new_t = await get_top_symbols(client)
                    if new_t:
                        targets = new_t
                        last_targets_ts = now

                found = []

                async def scan_one(ex: str, mk: str, sym: str, fallback_price: float):
                    async with sem:
                        ch_code = ("BI" if ex == "binance" else "BY" if ex == "bybit" else "OK") + "-" + ("F" if mk == "futures" else "S")
                        base = sym.replace("-USDT-SWAP", "").replace("-USDT", "").replace("USDT", "")
                        try:
                            if ex == "binance":
                                url = f"{BINANCE_F}/depth" if mk == "futures" else f"{BINANCE_S}/depth"
                                r = await client.get(url, params={"symbol": sym, "limit": 50})
                                if r.status_code != 200:
                                    return
                                d = r.json()
                                asks, bids = d.get("asks", []), d.get("bids", [])
                            elif ex == "bybit":
                                cat = "linear" if mk == "futures" else "spot"
                                r = await client.get(f"{BYBIT_V5}/orderbook", params={"category": cat, "symbol": sym, "limit": 50})
                                if r.status_code != 200:
                                    return
                                res = r.json().get("result", {})
                                asks, bids = res.get("a", []), res.get("b", [])
                            else:
                                r = await client.get(f"{OKX_V5}/books", params={"instId": sym, "sz": 50})
                                if r.status_code != 200:
                                    return
                                arr = r.json().get("data", [])
                                if not arr:
                                    return
                                asks, bids = arr[0].get("asks", []), arr[0].get("bids", [])

                            mid = float(bids[0][0]) if bids else fallback_price
                            if not mid:
                                return

                            for side, rows in [("ASK", asks), ("BID", bids)]:
                                coin_walls = []
                                for row in rows:
                                    p, q = float(row[0]), float(row[1])
                                    usd = p * q
                                    dist = abs((p - mid) / mid) * 100
                                    if usd >= 50000 and dist <= 3.0:
                                        coin_walls.append({
                                            "symbol": sym,
                                            "base": base,
                                            "channel": ch_code,
                                            "side": side,
                                            "price": p,
                                            "usd": usd,
                                            "dist_pct": round(dist, 2),
                                        })
                                coin_walls.sort(key=lambda w: w["usd"], reverse=True)
                                found.extend(coin_walls[:2])
                        except Exception:
                            pass

                await asyncio.gather(*(scan_one(*t) for t in targets))

                cur_ts = time.time()
                active_keys = set()
                for w in found:
                    k = f"{w['channel']}:{w['symbol']}:{w['side']}:{w['price']}"
                    active_keys.add(k)
                    if k not in wall_first_seen:
                        wall_first_seen[k] = cur_ts
                    w["first_seen"] = wall_first_seen[k]

                for k in list(wall_first_seen.keys()):
                    if k not in active_keys:
                        del wall_first_seen[k]

                found.sort(key=lambda w: w["usd"], reverse=True)
                latest_walls = found
                last_scan_ts = cur_ts
            except Exception:
                pass

            await asyncio.sleep(5)

@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(scanner_loop())
    yield
    task.cancel()

app = FastAPI(title="Cloud Density Scanner", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

@app.get("/")
async def status():
    return {
        "status": "running",
        "walls_count": len(latest_walls),
        "last_scan_ago_sec": round(time.time() - last_scan_ts, 1) if last_scan_ts else None,
    }

@app.get("/densities")
async def get_densities(min_usd: float = 100000):
    now = time.time()
    out = []
    for w in latest_walls:
        if w["usd"] >= min_usd:
            item = dict(w)
            item["age_sec"] = int(now - item["first_seen"])
            out.append(item)
    return {"walls": out[:200]}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.environ.get("PORT", 8000)))
