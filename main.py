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

STABLE_BASES = {
    "USDC", "RLUSD", "FDUSD", "USDE", "TUSD", "DAI",
    "BUSD", "USD1", "USDP", "PYUSD", "EURC", "EURI", "U",
    "XAU", "XAG", "XPT", "XPD", "PAXG", "XAUT", "GOLD", "SILVER", "KAU", "KAG",
}


wall_first_seen: dict[str, float] = {}
walls_by_pair: dict[str, list[dict]] = {}
latest_walls: list[dict] = []
last_scan_ts: float = 0.0
binance_blocked_until: float = 0.0

def is_valid_usdt(sym: str) -> bool:
    u = sym.upper()
    if not (u.endswith("USDT") or u.endswith("-USDT") or u.endswith("-USDT-SWAP")):
        return False
    base = u.replace("-USDT-SWAP", "").replace("-USDT", "").replace("USDT", "")
    return base not in STABLE_BASES

async def get_all_targets(client: httpx.AsyncClient) -> list[tuple[str, str, str, float, float]]:
    targets = []
    min_vol = 200_000

    try:
        r = await client.get(f"{BINANCE_F}/ticker/24hr")
        if r.status_code == 200:
            for x in r.json():
                v = float(x.get("quoteVolume", 0))
                if is_valid_usdt(x["symbol"]) and v >= min_vol:
                    targets.append(("binance", "futures", x["symbol"], float(x["lastPrice"]), v))
    except Exception:
        pass

    try:
        r = await client.get(f"{BINANCE_S}/ticker/24hr")
        if r.status_code == 200:
            for x in r.json():
                v = float(x.get("quoteVolume", 0))
                if is_valid_usdt(x["symbol"]) and v >= min_vol:
                    targets.append(("binance", "spot", x["symbol"], float(x["lastPrice"]), v))
    except Exception:
        pass

    for cat, mk in [("linear", "futures"), ("spot", "spot")]:
        try:
            r = await client.get(f"{BYBIT_V5}/tickers", params={"category": cat})
            if r.status_code == 200:
                for x in r.json().get("result", {}).get("list", []):
                    v = float(x.get("turnover24h", 0))
                    if is_valid_usdt(x["symbol"]) and v >= min_vol:
                        targets.append(("bybit", mk, x["symbol"], float(x["lastPrice"]), v))
        except Exception:
            pass

    for inst_type, mk in [("SWAP", "futures"), ("SPOT", "spot")]:
        try:
            r = await client.get(f"{OKX_V5}/tickers", params={"instType": inst_type})
            if r.status_code == 200:
                for x in r.json().get("data", []):
                    v = float(x.get("volCcy24h", 0))
                    if is_valid_usdt(x["instId"]) and v >= min_vol:
                        targets.append(("okx", mk, x["instId"], float(x["last"]), v))
        except Exception:
            pass

    targets.sort(key=lambda item: item[4], reverse=True)
    return targets
async def scanner_loop():
    global latest_walls, last_scan_ts, binance_blocked_until
    sem = asyncio.Semaphore(12)
    targets = []
    last_targets_ts = 0.0
    cursor = 0

    async with httpx.AsyncClient(timeout=8.0) as client:
        while True:
            try:
                now = time.time()
                if now - last_targets_ts > 300 or not targets:
                    new_t = await get_all_targets(client)
                    if new_t:
                        targets = new_t
                        last_targets_ts = now

                hot = targets[:35]
                rest = targets[35:]
                batch = list(hot)
                if rest:
                    chunk = rest[cursor : cursor + 90]
                    if len(chunk) < 55:
                        chunk += rest[: 55 - len(chunk)]
                    cursor = (cursor + 55) % len(rest)
                    batch.extend(chunk)

                async def scan_one(ex: str, mk: str, sym: str, fallback_price: float, _vol: float):
                    global binance_blocked_until
                    if ex == "binance" and time.time() < binance_blocked_until:
                        return
                    async with sem:
                        if ex == "binance" and time.time() < binance_blocked_until:
                            return
                        ch_code = ("BI" if ex == "binance" else "BY" if ex == "bybit" else "OK") + "-" + ("F" if mk == "futures" else "S")
                        base = sym.replace("-USDT-SWAP", "").replace("-USDT", "").replace("USDT", "")
                        pair_key = f"{ch_code}:{sym}"
                        try:
                            if ex == "binance":
                                url = f"{BINANCE_F}/depth" if mk == "futures" else f"{BINANCE_S}/depth"
                                r = await client.get(url, params={"symbol": sym, "limit": 100})
                                if r.status_code in (403, 418, 429):
                                    wait_s = max(60, int(r.headers.get("Retry-After", "90")))
                                    binance_blocked_until = time.time() + wait_s
                                    return
                                if r.status_code != 200:
                                    return
                                d = r.json()
                                asks, bids = d.get("asks", []), d.get("bids", [])
                            elif ex == "bybit":
                                cat = "linear" if mk == "futures" else "spot"
                                r = await client.get(f"{BYBIT_V5}/orderbook", params={"category": cat, "symbol": sym, "limit": 200})
                                if r.status_code != 200:
                                    return
                                res = r.json().get("result", {})
                                asks, bids = res.get("a", []), res.get("b", [])
                            else:
                                r = await client.get(f"{OKX_V5}/books", params={"instId": sym, "sz": 200})
                                if r.status_code != 200:
                                    return
                                arr = r.json().get("data", [])
                                if not arr:
                                    return
                                asks, bids = arr[0].get("asks", []), arr[0].get("bids", [])

                            mid = float(bids[0][0]) if bids else fallback_price
                            if not mid:
                                return

                            pair_walls = []
                            for side, rows in [("ASK", asks), ("BID", bids)]:
                                side_list = []
                                for row in rows:
                                    p, q = float(row[0]), float(row[1])
                                    usd = p * q
                                    dist = abs((p - mid) / mid) * 100
                                    if usd >= 50000 and dist <= 4.0:
                                        side_list.append({
                                            "symbol": sym,
                                            "base": base,
                                            "channel": ch_code,
                                            "side": side,
                                            "price": p,
                                            "usd": usd,
                                            "dist_pct": round(dist, 2),
                                        })
                                side_list.sort(key=lambda w: w["usd"], reverse=True)
                                pair_walls.extend(side_list[:3])
                            walls_by_pair[pair_key] = pair_walls
                        except Exception:
                            pass

                await asyncio.gather(*(scan_one(*t) for t in batch))
                cur_ts = time.time()
                valid_pairs = {
                    (("BI" if t[0] == "binance" else "BY" if t[0] == "bybit" else "OK") + "-" + ("F" if t[1] == "futures" else "S") + ":" + t[2])
                    for t in targets
                }
                for pk in list(walls_by_pair.keys()):
                    if pk not in valid_pairs:
                        del walls_by_pair[pk]

                merged = []
                active_keys = set()
                for pair_list in walls_by_pair.values():
                    for w in pair_list:
                        k = f"{w['channel']}:{w['symbol']}:{w['side']}:{w['price']}"
                        active_keys.add(k)
                        if k not in wall_first_seen:
                            wall_first_seen[k] = cur_ts
                        w["first_seen"] = wall_first_seen[k]
                        merged.append(w)

                for k in list(wall_first_seen.keys()):
                    if k not in active_keys:
                        del wall_first_seen[k]

                merged.sort(key=lambda w: w["usd"], reverse=True)
                latest_walls = merged
                last_scan_ts = cur_ts
            except Exception:
                pass

            await asyncio.sleep(10)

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
        "pairs_tracked": len(walls_by_pair),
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
    return {"walls": out[:1000]}
from fastapi import Request, Response

@app.api_route("/bi-proxy/{kind}/{path:path}", methods=["GET"])
async def bi_proxy(kind: str, path: str, request: Request):
    base = BINANCE_F if kind == "f" else BINANCE_S
    url = f"{base}/{path}"
    async with httpx.AsyncClient(timeout=12.0) as client:
        r = await client.get(url, params=dict(request.query_params))
        return Response(
            content=r.content,
            status_code=r.status_code,
            media_type="application/json",
        )
if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.environ.get("PORT", 8000)))
