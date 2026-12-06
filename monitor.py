#!/usr/bin/env python3
"""全币种大额买卖单监控 — Binance/OKX/Bybit 合约+现货 WebSocket 成交流，毫秒级，无需交易所 API key。

大额判定: 聚合成交额 >= max(--floor, --factor × 该币种24h成交额)
  例: Binance BTCUSDT 合约 24h 量 $2B → 门槛 $1M(0.05%); 小币 24h 量 $5M → 门槛 $1 万(下限)
同一币种同方向的连续成交(大单拆单)在 1s 窗口内合并为一笔报警。

推送: macOS 通知; 另设 TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID 环境变量可同时推 Telegram。
界面: 启动后浏览器打开 http://127.0.0.1:8788 (实时大单流/统计/币种榜, --port 换端口, --no-web 关闭)。
网络: 默认 auto 探测本机 mihomo(127.0.0.1:7890) 走代理, 不在则直连; --proxy off 强制直连。

用法:
    python3 monitor.py                                  # 合约+现货, 全 USDT 币种
    python3 monitor.py --factor 0.001 --floor 50000     # 提高门槛
    python3 monitor.py --markets futures                # 只监控合约
    python3 monitor.py --no-notify                      # 只打印不弹通知
"""
import argparse
import asyncio
import json
import os
import socket
import subprocess
import sys
import time
import urllib.request
from collections import deque
from datetime import datetime

import websockets

try:
    from orjson import loads as json_loads  # 快 2-5×; 未安装则用标准库
except ImportError:
    json_loads = json.loads

UA = {"User-Agent": "Mozilla/5.0"}
CHUNK = 100    # 每条 WS 连接订阅的流数
REFRESH = 600  # 24h 成交量刷新周期(秒)
WINDOW = 1     # 成交聚合窗口(秒) — 越短报警越快, 拆单合并范围越小
PROXY = None   # "http://127.0.0.1:7890" 或 None(直连), main() 里按 --proxy 决定
HTTP_OPENER = None


def detect_proxy() -> str | None:
    """探测本机 mihomo 混合端口 (7890)。"""
    try:
        with socket.create_connection(("127.0.0.1", 7890), timeout=0.5):
            return "http://127.0.0.1:7890"
    except OSError:
        return None


def http_json(url):
    req = urllib.request.Request(url, headers=UA)
    opener = HTTP_OPENER or urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(req, timeout=20) as r:
        return json.load(r)


def log(msg, **_):
    """stdout 断掉(关终端/管道破裂)也不终止监控。"""
    try:
        sys.stdout.write(f"{msg}\n")
        sys.stdout.flush()
    except Exception:
        pass


def okx_ctvals():
    """OKX 合约 1 张 = ctVal 个币。"""
    return {d["instId"]: float(d["ctVal"])
            for d in http_json("https://www.okx.com/api/v5/public/instruments?instType=SWAP")["data"]}


# ---- 股票/商品类代币过滤: Binance 合约元数据是权威来源, 其他所交叉引用 ----
EXTRA = {"SOXL", "SQQQ", "SPXL", "SPXS", "TZA", "TNA", "UPRO", "SDS", "QID", "FAS", "FAZ",
         "UVXY", "PAXG", "XAUT"}  # 杠杆ETF + 被标成 COIN 的黄金代币
_tradfi_cache = None
_tradfi_ts = 0.0


def tradfi_set() -> set:
    """股票/商品(TradFi)基础代币集合 (取自 Binance 合约 underlyingType), 10 分钟刷新。"""
    global _tradfi_cache, _tradfi_ts
    if _tradfi_cache is None or time.monotonic() - _tradfi_ts > REFRESH:
        try:
            d = http_json("https://fapi.binance.com/fapi/v1/exchangeInfo")["symbols"]
            new = {s["symbol"][:-4] for s in d
                   if s["symbol"].endswith("USDT")
                   and s.get("underlyingType") in ("EQUITY", "COMMODITY")} | EXTRA
            _tradfi_cache, _tradfi_ts = new, time.monotonic()
        except Exception:
            return _tradfi_cache or set()  # 拉不到用旧缓存; 无缓存则暂不过滤
    return _tradfi_cache


STABLES = {"USDT", "USDC", "FDUSD", "TUSD", "USDP", "DAI", "USDG", "PYUSD", "USDD",
           "USDS", "SUSD", "CRVUSD", "BUSD", "GUSD", "USD1", "USDE", "EURT", "FRAX",
           "GHO", "LUSD", "USDX", "RLUSD"}


def is_tradfi(base: str) -> bool:
    """股票/商品/稳定币兑换 及其命名变体一并剔除。"""
    eq = tradfi_set()
    return base in eq or base in STABLES \
        or (base.startswith("X") and base[1:] in eq) \
        or (base[-1] in "BX" and base[:-1] in eq)


# ---------------- 各交易所源: universe() 取全币种24h量, subscribe() 订阅, parse() 解析 ----------------

def binance_source(market):
    host = "fstream.binance.com" if market == "futures" else "stream.binance.com:9443"
    rest = ("https://fapi.binance.com/fapi/v1/ticker/24hr" if market == "futures"
            else "https://api.binance.com/api/v3/ticker/24hr")
    cn = "合约" if market == "futures" else "现货"

    def universe():
        return {d["symbol"]: float(d["quoteVolume"])
                for d in http_json(rest)
                if d["symbol"].endswith("USDT") and not is_tradfi(d["symbol"][:-4])}

    async def subscribe(ws, syms):
        await ws.send(json.dumps({"method": "SUBSCRIBE",
                                  "params": [f"{s.lower()}@trade" for s in syms], "id": 1}))

    def parse(msg):
        d = msg.get("data", msg)
        if d.get("e") != "trade":  # 合约 @aggTrade 已不推数据, 用 @trade
            if "result" in msg and msg.get("result") not in (None, True):
                log(f"Binance 订阅异常: {msg}", flush=True)
            return []
        return [(d["s"], "卖" if d["m"] else "买", float(d["p"]), float(d["q"]))]

    return dict(label=f"Binance{cn}", url=f"wss://{host}/ws", text_ping=False,
                universe=universe, subscribe=subscribe, parse=parse)


def okx_source(market, ctvals, gate=None):
    ttype = "SWAP" if market == "futures" else "SPOT"
    suffix = "-SWAP" if market == "futures" else ""
    cn = "合约" if market == "futures" else "现货"

    def universe():
        # OKX 自带分类: instCategory 1=加密币, 3=股票, 4=商品
        bad = {s["instId"] for s in
               http_json(f"https://www.okx.com/api/v5/public/instruments?instType={ttype}")["data"]
               if s.get("instCategory") in ("3", "4")}
        out = {}
        for d in http_json(f"https://www.okx.com/api/v5/market/tickers?instType={ttype}")["data"]:
            inst = d["instId"]
            if not inst.endswith("-USDT" + suffix) or inst in bad or is_tradfi(inst.split("-")[0]):
                continue
            # SWAP: volCcy24h=币数, 乘最新价; SPOT: volCcy24h=USDT 成交额
            out[inst] = (float(d["volCcy24h"]) * float(d["last"]) if market == "futures"
                         else float(d["volCcy24h"]))
        return out

    async def subscribe(ws, syms):
        for s in syms:  # 逐个订阅: 单个下架币不会拖垮整批
            await ws.send(json.dumps({"op": "subscribe",
                                      "args": [{"channel": "trades", "instId": s}]}))

    def parse(msg):
        if msg.get("event") == "error":
            log(f"OKX 订阅异常: {msg}", flush=True)
        out = []
        for d in msg.get("data", []):
            mult = ctvals.get(d["instId"], 1.0) if market == "futures" else 1.0
            out.append((d["instId"], "买" if d["side"] == "buy" else "卖",
                        float(d["px"]), float(d["sz"]) * mult))
        return out

    return dict(label=f"OKX{cn}", url="wss://ws.okx.com:443/ws/v5/public", text_ping=True,
                gate=gate if market == "futures" else None,
                universe=universe, subscribe=subscribe, parse=parse)


def bybit_source(market):
    cat = "linear" if market == "futures" else "spot"
    cn = "合约" if market == "futures" else "现货"

    def universe():
        eq_syms, cursor = set(), ""
        while True:  # symbolType=stock/commodity 为代币化股票/商品
            url = (f"https://api.bybit.com/v5/market/instruments-info?category={cat}&limit=1000"
                   + (f"&cursor={cursor}" if cursor else ""))
            r = http_json(url)["result"]
            eq_syms |= {s["symbol"] for s in r["list"]
                        if s.get("symbolType") in ("stock", "commodity")}
            cursor = r.get("nextPageCursor") or ""
            if not cursor:
                break
        lst = http_json(f"https://api.bybit.com/v5/market/tickers?category={cat}")["result"]["list"]
        return {d["symbol"]: float(d["turnover24h"]) for d in lst
                if d["symbol"].endswith("USDT") and d["symbol"] not in eq_syms
                and not is_tradfi(d["symbol"][:-4])}

    async def subscribe(ws, syms):
        for i in range(0, len(syms), 10):  # Bybit 每次订阅请求最多 10 个 args
            await ws.send(json.dumps({"op": "subscribe",
                                      "args": [f"publicTrade.{s}" for s in syms[i:i + 10]]}))

    def parse(msg):
        if msg.get("success") is False:
            log(f"Bybit 订阅异常: {msg}", flush=True)
        if not msg.get("topic", "").startswith("publicTrade"):
            return []
        return [(d["s"], "买" if d["S"] == "Buy" else "卖", float(d["p"]), float(d["v"]))
                for d in msg["data"]]

    return dict(label=f"Bybit{cn}", url=f"wss://stream.bybit.com/v5/public/{cat}", text_ping=False,
                universe=universe, subscribe=subscribe, parse=parse)


# ---------------- 运行时 ----------------

TG = (os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID"))
tg_failed = False

ALERTS = deque(maxlen=500)  # 最近报警, 供页面回放 (完整历史在 alerts.jsonl, 保留 24h)
CLIENTS = {}                # SSE 客户端: 队列 -> writer
HOURLY = {}                 # 24h 滚动统计: 小时桶 -> 聚合数据
STATS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "stats24h.json")
ALERTS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "alerts.jsonl")
LOG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "monitor.log")
NOTIFY_SEM = asyncio.Semaphore(8)  # 并发通知上限, 防突发时线程爆炸


def append_alert(rec):
    try:
        with open(ALERTS_FILE, "a") as f:
            f.write(json.dumps(rec) + "\n")
    except Exception:
        pass


def prune_alerts():
    """alerts.jsonl 只保留最近 24h (超过 30MB 才重写)。"""
    try:
        if not os.path.exists(ALERTS_FILE) or os.path.getsize(ALERTS_FILE) < 30_000_000:
            return
        cutoff = time.time() - 86400
        keep = []
        with open(ALERTS_FILE) as f:
            for line in f:
                try:
                    if json.loads(line).get("ts", 0) >= cutoff:
                        keep.append(line)
                except Exception:
                    pass
        with open(ALERTS_FILE, "w") as f:
            f.writelines(keep)
    except Exception:
        pass


def load_alerts():
    try:
        with open(ALERTS_FILE) as f:
            for line in f.readlines()[-500:]:
                try:
                    ALERTS.append(json.loads(line))
                except Exception:
                    pass
    except Exception:
        pass


def rotate_log():
    """monitor.log 超 20MB 时只保留最后 2MB。"""
    try:
        if not os.path.exists(LOG_FILE) or os.path.getsize(LOG_FILE) < 20_000_000:
            return
        with open(LOG_FILE, "rb") as f:
            f.seek(-2_000_000, os.SEEK_END)
            tail = f.read()
        sys.stdout.close()
        with open(LOG_FILE, "w") as f:
            f.write(tail)
        sys.stdout = open(LOG_FILE, "a")
    except Exception:
        pass


def load_stats():
    global HOURLY
    try:
        with open(STATS_FILE) as f:
            HOURLY = {int(k): v for k, v in json.load(f).items()}
        h = int(time.time() // 3600)
        HOURLY = {k: v for k, v in HOURLY.items() if k > h - 24}  # 只留最近 24h
    except Exception:
        HOURLY = {}


def save_stats():
    try:
        with open(STATS_FILE, "w") as f:
            json.dump(HOURLY, f)
    except Exception:
        pass


def stats_bucket():
    h = int(time.time() // 3600)
    b = HOURLY.get(h)
    if b is None:
        for k in [k for k in HOURLY if k <= h - 24]:
            del HOURLY[k]
        b = HOURLY[h] = {"count": 0, "buy": 0.0, "sell": 0.0, "max": 0.0,
                         "maxLine": "", "maxSide": "", "perSrc": {}, "perSym": {}}
    return b


def compute_24h():
    h = int(time.time() // 3600)
    agg = {"count": 0, "buy": 0.0, "sell": 0.0, "max": 0.0, "maxLine": "", "maxSide": "",
           "perSrc": {}, "perSym": {}}
    for k, b in HOURLY.items():
        if k <= h - 24:  # 恰好 24 个小时桶
            continue
        agg["count"] += b["count"]
        agg["buy"] += b["buy"]
        agg["sell"] += b["sell"]
        if b["max"] > agg["max"]:
            agg["max"], agg["maxLine"], agg["maxSide"] = b["max"], b["maxLine"], b["maxSide"]
        for src, v in b["perSrc"].items():
            ps = agg["perSrc"].setdefault(src, [0, 0.0, 0.0])
            ps[0] += v[0]
            ps[1] += v[1]
            ps[2] += v[2]
        for sym, v in b["perSym"].items():
            ps = agg["perSym"].setdefault(sym, [0.0, 0.0])
            ps[0] += v[0]
            ps[1] += v[1]
    top = sorted(agg["perSym"].items(), key=lambda x: -x[1][0])[:20]
    agg["perSym"] = [[k, round(v[0]), round(v[1])] for k, v in top]
    for k in ("buy", "sell", "max"):
        agg[k] = round(agg[k], 2)
    return agg


def broadcast(msg):
    for q in list(CLIENTS):
        try:
            q.put_nowait(msg)
        except asyncio.QueueFull:  # 慢客户端: 断开让其重连
            w = CLIENTS.pop(q, None)
            if w:
                w.close()


def notify_async(title, body):
    async def run():
        async with NOTIFY_SEM:
            await asyncio.to_thread(notify, title, body)
    t = asyncio.create_task(run())
    HOLD.add(t)
    t.add_done_callback(HOLD.discard)


def notify(title, body):
    global tg_failed
    try:
        subprocess.run(["osascript", "-e",
                        f'display notification {json.dumps(body)} with title {json.dumps(title)}'],
                       capture_output=True)
    except Exception:
        pass
    token, chat = TG
    if token and chat:
        try:
            urllib.request.urlopen(urllib.request.Request(
                f"https://api.telegram.org/bot{token}/sendMessage",
                data=json.dumps({"chat_id": chat, "text": f"{title}\n{body}"}).encode(),
                headers={"Content-Type": "application/json"}), timeout=8).read()
        except Exception as e:
            if not tg_failed:
                tg_failed = True
                log(f"Telegram 推送失败(仅提示一次): {e!r}", flush=True)


async def keepalive(ws):
    """OKX 文本级心跳; 其余所协议 ping 由 websockets 库自动处理。"""
    while True:
        await asyncio.sleep(25)
        try:
            await ws.send("ping")
        except Exception:
            return


async def connection(src, syms, buckets):
    kwargs = dict(ping_interval=None, compression=None, proxy=PROXY or False) if src["text_ping"] else \
        dict(ping_interval=20, ping_timeout=15, compression=None, proxy=PROXY or False)  # 免 zlib 解压, 降 CPU
    while True:
        try:
            async with websockets.connect(src["url"], **kwargs) as ws:
                await src["subscribe"](ws, syms)
                state = {"last": time.monotonic()}

                async def watchdog():
                    while True:
                        await asyncio.sleep(15)
                        if time.monotonic() - state["last"] > 60:  # 60s 无任何数据=假死
                            try:
                                await ws.close()
                            except Exception:
                                pass
                            return

                wd = asyncio.create_task(watchdog())
                ka = asyncio.create_task(keepalive(ws)) if src["text_ping"] else None
                try:
                    async for msg in ws:
                        state["last"] = time.monotonic()
                        try:
                            trades = src["parse"](json_loads(msg))
                        except (ValueError, KeyError, TypeError):
                            continue
                        label = src["label"]
                        for sym, side, px, qty in trades:  # 按(源,币,方向)聚合, 大单拆单合并报警
                            key = (label, sym, side)
                            b = buckets.get(key)
                            if b is None:
                                buckets[key] = [px * qty, qty, px, 1]
                            else:
                                b[0] += px * qty
                                b[1] += qty
                                b[2] = px
                                b[3] += 1
                finally:
                    wd.cancel()
                    if ka:
                        ka.cancel()
        except Exception as e:
            log(f"[{datetime.now():%H:%M:%S}] {src['label']} 断开: {e!r}，5s 后重连", flush=True)
            await asyncio.sleep(5)


async def flusher(vols, buckets, factor, floor, do_notify):
    while True:
        await asyncio.sleep(WINDOW)
        for key in list(buckets):
            try:
                notional, qty, px, n = buckets.pop(key)
                label, sym, side = key
                if notional < max(floor, factor * vols.get(label, {}).get(sym, 0.0)):
                    continue
                cnt = f" ({n}笔)" if n > 1 else ""
                price = f"{px:,.6f}".rstrip("0").rstrip(".")
                now = datetime.now()
                line = (f"{now:%H:%M:%S}  {label:<8} {sym:<15} 【{side}】 "
                        f"{price} × {qty:,.2f}{cnt} ≈ ${notional:,.0f}")
                log(line, flush=True)
                if do_notify:
                    notify_async(f"{label} {sym} {side}单 ${notional:,.0f}", line)
                rec = dict(t=f"{now:%H:%M:%S}", ts=int(now.timestamp()), label=label, sym=sym, side=side,
                           px=px, qty=qty, n=n, usd=round(notional))
                ALERTS.append(rec)
                append_alert(rec)
                b = stats_bucket()
                b["count"] += 1
                b["buy" if side == "买" else "sell"] += notional
                if notional > b["max"]:
                    b["max"], b["maxLine"], b["maxSide"] = notional, f"{label} {sym}", side
                ps = b["perSrc"].setdefault(label, [0, 0.0, 0.0])
                ps[0] += 1
                ps[1 if side == "买" else 2] += notional
                pv = b["perSym"].setdefault(sym, [0.0, 0.0])
                pv[0] += notional
                if side == "买":
                    pv[1] += notional
                broadcast(json.dumps(rec))
            except Exception as e:  # 单条报警异常不终止整个监控
                log(f"报警处理异常: {e!r}", flush=True)


async def stats_broadcaster():
    """每 2s 向页面推送 24h 统计快照; 每 30 次落盘 + 修剪。"""
    n = 0
    while True:
        await asyncio.sleep(2)
        broadcast(json.dumps({"stats": compute_24h()}))
        n += 1
        if n % 30 == 0:
            save_stats()
            prune_alerts()          # alerts.jsonl 只留最近 24h
        if n % 1800 == 0:           # ≈每小时
            rotate_log()


async def http_server(port, html_path, meta):
    """内置 Web 界面: / 出页面(每次现读, 改 HTML 即生效), /events SSE 推报警。"""
    async def handle(reader, writer):
        try:
            async with asyncio.timeout(10):  # 僵死客户端不占任务
                head = await reader.readuntil(b"\r\n\r\n")
            if head.split(b" ", 2)[1].startswith(b"/events"):
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                             b"Cache-Control: no-cache\r\n\r\n")
                await writer.drain()
                q = asyncio.Queue(maxsize=500)
                CLIENTS[q] = writer
                try:
                    hello = json.dumps(dict(config=dict(meta=meta), stats=compute_24h(),
                                            history=list(ALERTS)))
                    writer.write(f"data: {hello}\n\n".encode())
                    await writer.drain()
                    while True:
                        writer.write(b"data: " + (await q.get()).encode() + b"\n\n")
                        await writer.drain()
                finally:
                    CLIENTS.pop(q, None)
            else:
                try:
                    with open(html_path, "rb") as f:
                        html = f.read()
                except OSError:
                    writer.write(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                    await writer.drain()
                    return
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\n"
                             b"Content-Length: " + str(len(html)).encode() +
                             b"\r\nConnection: close\r\n\r\n" + html)
                await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", port)
    log(f"界面: http://127.0.0.1:{port}", flush=True)
    async with server:
        await server.serve_forever()


async def initial_vols(src, vols):
    while True:
        try:
            vols[src["label"]] = await asyncio.to_thread(src["universe"])
            return
        except Exception as e:
            log(f"[{datetime.now():%H:%M:%S}] {src['label']} 初始化失败: {e!r}，5s 重试", flush=True)
            await asyncio.sleep(5)


async def refresh_loop(src, vols):
    while True:
        await asyncio.sleep(REFRESH)
        try:
            vols[src["label"]] = await asyncio.to_thread(src["universe"])
        except Exception as e:
            log(f"[{datetime.now():%H:%M:%S}] {src['label']} 成交量刷新失败: {e!r}", flush=True)


HOLD = set()  # 保活连接任务引用, 防被 GC


async def start_source(src, vols, buckets, factor, floor):
    """单源独立就绪: 某所 REST 不可用不阻塞其他所。"""
    if src.get("gate"):
        await src["gate"].wait()
    await initial_vols(src, vols)
    syms = list(vols[src["label"]])
    btc = max((v for k, v in vols[src["label"]].items() if k.startswith("BTC")), default=0)
    log(f"  {src['label']:<10} {len(syms):>4} 币种  "
          f"BTC 24h ${btc/1e6:,.0f}M → 门槛 ${max(floor, factor * btc):,.0f}", flush=True)
    for i in range(0, len(syms), CHUNK):
        t = asyncio.create_task(connection(src, syms[i:i + CHUNK], buckets))
        HOLD.add(t)
        t.add_done_callback(HOLD.discard)


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--factor", type=float, default=0.0005,
                    help="门槛 = 该币 24h 成交额 × factor, 默认 0.0005 (0.05%%)")
    ap.add_argument("--floor", type=float, default=10_000, help="门槛下限(美元), 默认 1 万")
    ap.add_argument("--markets", nargs="+", choices=["futures", "spot"],
                    default=["futures", "spot"])
    ap.add_argument("--no-notify", action="store_true", help="只打印, 不弹通知")
    ap.add_argument("--port", type=int, default=8788, help="Web 界面端口, 默认 8788")
    ap.add_argument("--no-web", action="store_true", help="不启动 Web 界面")
    ap.add_argument("--proxy", default="auto",
                    help="代理: auto=探测本机 mihomo(7890), off=直连, 或 http://127.0.0.1:端口")
    args = ap.parse_args()

    global PROXY, HTTP_OPENER
    if args.proxy == "auto":
        PROXY = detect_proxy()
    elif args.proxy in ("off", "direct", "none", ""):
        PROXY = None
    else:
        PROXY = args.proxy
    if PROXY:
        HTTP_OPENER = urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": PROXY, "https": PROXY}))
    else:
        HTTP_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # 显式直连
    log(f"网络: {'mihomo 代理 ' + PROXY if PROXY else '直连'}")

    ctvals, ctvals_ready = {}, asyncio.Event()
    load_stats()
    load_alerts()  # 重启后回放最近 500 条报警

    async def fetch_ctvals():
        while True:
            try:
                ctvals.update(await asyncio.to_thread(okx_ctvals))
                ctvals_ready.set()
                return
            except Exception as e:
                log(f"OKX 合约参数获取失败: {e!r}，5s 重试", flush=True)
                await asyncio.sleep(5)

    sources = [s for m in args.markets
               for s in (binance_source(m), okx_source(m, ctvals, ctvals_ready),
                         bybit_source(m))]

    vols, buckets = {}, {}
    tg_on = TG[0] and TG[1]
    log(f"监控 Binance/OKX/Bybit 合约+现货；门槛 = max(${args.floor:,.0f}, 24h量×{args.factor:.2%})；"
          f"推送: {'关' if args.no_notify else 'macOS' + (' + Telegram' if tg_on else '')}",
          flush=True)

    tasks = [flusher(vols, buckets, args.factor, args.floor, not args.no_notify),
             fetch_ctvals(), stats_broadcaster()]
    if not args.no_web:
        meta = (f"Binance/OKX/Bybit 合约+现货 · 门槛 max(${args.floor:,.0f}, 24h量×{args.factor:.2%})")
        tasks.append(http_server(args.port, os.path.join(os.path.dirname(__file__),
                                                         "dashboard.html"), meta))
    for s in sources:
        tasks.append(start_source(s, vols, buckets, args.factor, args.floor))
        tasks.append(refresh_loop(s, vols))
    await asyncio.gather(*tasks)


if __name__ == "__main__":
    asyncio.run(main())
