# Exchange Large-Order Monitor / 交易所大额买卖单监控

Watch large trades across Binance, OKX, and Bybit (perpetual futures and spot) from the public WebSocket trade streams. No exchange API key is required.

A print is treated as large when its notional is at least `max(--floor, --factor × that symbol's 24h volume)`. Consecutive same-side prints on the same symbol are merged within a 1-second window so a split order shows up as one alert.

## Run

```bash
python3 -m pip install -r requirements.txt
python3 monitor.py
```

Then open http://127.0.0.1:8788 for the live tape, stats, and symbol leaderboard.

Useful flags:

```bash
python3 monitor.py --factor 0.001 --floor 50000   # higher threshold
python3 monitor.py --markets futures              # futures only
python3 monitor.py --no-notify                    # no macOS notifications
python3 monitor.py --no-web                       # CLI only
python3 monitor.py --proxy off                    # direct connect (default is auto)
```

`--proxy auto` (the default) uses a local proxy at `127.0.0.1:7890` when one is listening, otherwise it connects directly.

Optional: set `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` in the environment to also send alerts to Telegram. Do not put tokens in the repo.

`orjson` is optional; if it is installed, JSON parsing is faster.

## Notes

This repository contains only the program source (`monitor.py`, `dashboard.html`). Runtime logs and alert history are not included.
