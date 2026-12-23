"""Generates the dashboards in dashboards/. Edit this file, then run: python make-dashboard.py"""
import json
from pathlib import Path

# A palette that stays readable with colour blindness, on Grafana's dark theme. A series keeps its
# colour in every panel.
BLUE, ORANGE, AQUA, YELLOW = "#338ced", "#e76624", "#00a888", "#d28e05"
COLORS = {"p50": BLUE, "p99": ORANGE, "p99.9": AQUA, "queue": BLUE, "normalize": ORANGE, "dispatch": AQUA,
          "binance": BLUE, "coinbase": ORANGE}
W = "$__rate_interval"
panels = []


def panel(title, kind, x, y, w, h, targets, unit="short", desc="", options=None, custom=None, extra=None):
    names = [name for _, name in targets]
    overrides = [{"matcher": {"id": "byName", "options": n},
                  "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]}
                 for n, c in COLORS.items() if n in names or "{{" in "".join(names)]
    panels.append({
        "id": len(panels) + 1, "title": title, "type": kind, "description": desc,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "datasource": {"type": "prometheus", "uid": "prometheus"},
        "targets": [{"refId": chr(65 + i), "expr": e, "legendFormat": n, "range": kind != "stat",
                     "instant": kind == "stat"} for i, (e, n) in enumerate(targets)],
        "fieldConfig": {"defaults": {"unit": unit, "custom": custom or {}, **(extra or {})}, "overrides": overrides},
        "options": options or {},
    })


def q(quantile, metric, labels="", by="le"):
    return f"histogram_quantile({quantile}, sum by ({by}) (rate({metric}_bucket{{{labels}}}[{W}])))"


def lines(title, x, y, w, targets, unit, desc="", log=False, soft_max=None, from_zero=True, decimals=None,
          maximum=None):
    custom = {"lineWidth": 2, "fillOpacity": 0, "showPoints": "never"}
    if log:
        custom["scaleDistribution"] = {"type": "log", "log": 10}
    extra = {"min": 0} if from_zero and not log else {}
    if decimals is not None:
        extra["decimals"] = decimals
    if maximum:
        extra["max"] = maximum
    if soft_max:
        custom["axisSoftMax"] = soft_max
    panel(title, "timeseries", x, y, w, 9, targets, unit, desc, custom=custom, extra=extra,
          options={"legend": {"displayMode": "table", "placement": "bottom", "calcs": ["lastNotNull", "max"]},
                   "tooltip": {"mode": "multi", "sort": "desc"}})


def stat(title, x, expr, unit, desc, steps=None, mappings=None):
    thresholds = {"mode": "absolute", "steps": steps or [{"color": "text", "value": None}]}
    panel(title, "stat", x, 0, 4, 4, [(expr, title)], unit, desc,
          options={"colorMode": "value", "graphMode": "none", "reduceOptions": {"calcs": ["lastNotNull"]}},
          extra={"thresholds": thresholds, "color": {"mode": "thresholds"}, "mappings": mappings or []})


TOTAL = 'stage="total"'
bad_above_zero = [{"color": "text", "value": None}, {"color": "red", "value": 0.0001}]
stat("p99, socket to fan-out", 0, q(0.99, "md_stage_latency_seconds", TOTAL).replace(W, "1m"), "s",
     "99% of ticks take less than this from WebSocket receive until every subscriber queue has them.")
stat("Ticks per second", 4, "sum(rate(md_ticks_total[1m]))", "short", "All exchanges, quotes and trades.")
stat("Feeds connected", 8, "sum(md_feed_connected)", "short", "WebSocket connections that are up.",
     [{"color": "red", "value": None}, {"color": "text", "value": 1}])
stat("Frames dropped (5 min)", 12, "sum(increase(md_feed_frames_dropped_total[5m]))", "short",
     "Frames refused because the engine was behind. Should be 0.", bad_above_zero)
stat("Subscribers", 16, "sum(md_subscribers)", "short", "Open gRPC streams.")
stat("Redis", 20, "min(md_redis_up)", "short", "Live streams do not depend on Redis.",
     [{"color": "red", "value": None}, {"color": "text", "value": 1}],
     [{"type": "value", "options": {"0": {"text": "down"}, "1": {"text": "up"}}}])

three = [(0.5, "p50"), (0.99, "p99"), (0.999, "p99.9")]
lines("Latency inside the service: socket to fan-out", 0, 4, 12,
      [(q(p, "md_stage_latency_seconds", TOTAL), n) for p, n in three], "s",
      "From WebSocket receive until the tick is in every subscriber's queue. Logarithmic scale.", log=True)
lines("Latency to the gRPC stream", 12, 4, 12, [(q(p, "md_delivery_latency_seconds"), n) for p, n in three], "s",
      "From WebSocket receive until the tick is handed to the HTTP/2 stream. Needs a subscriber.", log=True)
panel("Latency distribution: socket to fan-out", "heatmap", 0, 13, 12, 9,
      [(f"sum by (le) (increase(md_stage_latency_seconds_bucket{{{TOTAL}}}[{W}]))", "{{le}}")], "short",
      "Where the ticks are, not only the percentiles: two bands mean two different paths.",
      options={"calculate": False, "yAxis": {"unit": "s"}, "cellGap": 1, "legend": {"show": True},
               "color": {"mode": "scheme", "scheme": "Blues", "steps": 64, "scale": "exponential",
                         "exponent": 0.3}, "tooltip": {"mode": "single"}})
panels[-1]["targets"][0]["format"] = "heatmap"
lines("p99 by stage", 12, 13, 12,
      [(q(0.99, "md_stage_latency_seconds", 'stage!="total"', "le, stage"), "{{stage}}")], "s",
      "queue: waiting for the engine. normalize: parsing in C++. dispatch: second ring and fan-out.", log=True)
lines("Ticks per second", 0, 22, 8, [(f"sum by (exchange) (rate(md_ticks_total[{W}]))", "{{exchange}}")], "short")
lines("Exchange to us, p50", 8, 22, 8, [(q(0.5, "md_exchange_latency_seconds", "", "le, exchange"), "{{exchange}}")], "s",
      "Network distance plus the difference between the two clocks. Trades only for Binance: its quotes carry no time.")
lines("Trades missed per minute", 16, 22, 8,
      [(f"sum by (exchange) (rate(md_feed_missed_trades_total[{W}])) * 60", "{{exchange}}")], "short",
      "From jumps in the trade ids.", soft_max=1)
lines("Ticks lost by slow subscribers", 0, 31, 8, [(f"sum(rate(md_subscriber_dropped_total[{W}]))", "lost per second")],
      "short", "Only the slow client is affected.", soft_max=1)
lines("Redis write time, p99", 8, 31, 8, [(q(0.99, "md_redis_flush_seconds"), "p99")], "s")
lines("Messages without a tick, per second", 16, 31, 8,
      [(f'sum by (result) (rate(md_feed_messages_total{{result!="tick"}}[{W}]))', "{{result}}")], "short",
      "parse_error should stay 0.", soft_max=1)



def save(uid, title, variables=()):
    """Writes all panels defined so far as one dashboard, then starts an empty one."""
    dashboard = {
        "uid": uid, "title": title, "tags": ["market-data"], "timezone": "browser",
        "schemaVersion": 41, "version": 1, "refresh": "5s", "time": {"from": "now-15m", "to": "now"},
        "graphTooltip": 1, "panels": list(panels), "templating": {"list": list(variables)},
        "annotations": {"list": []},
        # Buttons at the top to switch between the dashboards, keeping the time range.
        "links": [{"type": "dashboards", "tags": ["market-data"], "asDropdown": False, "keepTime": True,
                   "title": "", "icon": "external link", "targetBlank": False}],
    }
    out = Path(__file__).parent / "dashboards" / f"{uid}.json"
    out.write_text(json.dumps(dashboard, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(f"{out.name}: {len(panels)} panels")
    panels.clear()


save("market-data", "Market data service")

# ---------- Prices ----------
COLORS = {"binance": BLUE, "coinbase": ORANGE, "BTC": BLUE, "ETH": ORANGE, "SOL": AQUA}
C = 'coin="$coin"'
BID, ASK = 'md_price{type="bid"%s}', 'md_price{type="ask"%s}'


def spread_bps(labels=""):
    bid, ask = BID % labels, ASK % labels
    return f"20000 * ({ask} - ignoring(type) {bid}) / ({ask} + ignoring(type) {bid})"


def mid(exchange):
    x = f',exchange="{exchange}"'
    return f"(sum by (coin) (md_price{{type=~\"bid|ask\"{x}}}) / 2)"


def traded(by, labels=""):
    return f"sum by ({by}) (increase(md_traded_value_total{{{labels}}}[1m]))"


panel("Last price", "stat", 0, 0, 24, 4,
      [('sort_desc(md_price{type="last"})', "{{symbol}} on {{exchange}}")], "locale",
      "Price of the most recent trade. Binance prices are in USDT, Coinbase prices in USD.",
      options={"colorMode": "none", "graphMode": "none", "textMode": "value_and_name", "orientation": "vertical",
               "reduceOptions": {"calcs": ["lastNotNull"], "values": False}}, extra={"decimals": 2})
lines("$coin price", 0, 4, 16, [(f'md_price{{type="last",{C}}}', "{{exchange}}")], "locale",
      "Last trade, sampled every 5 seconds. Choose the coin at the top left.", from_zero=False, decimals=2)
lines("Coinbase compared with Binance", 16, 4, 8,
      [(f'100 * ({mid("coinbase")} / {mid("binance")} - 1)', "{{coin}}")], "percent",
      "Difference between the mid prices (halfway between bid and ask). Below 0: cheaper on Coinbase. It also "
      "contains the USDT/USD exchange rate, so it is not a profit you could take.", from_zero=False, decimals=3)
lines("$coin spread", 0, 13, 6, [(spread_bps("," + C), "{{exchange}}")], "none",
      "Gap between the best bid and ask, in basis points (1 = 0.01% of the price). Smaller is cheaper to trade.",
      decimals=3)
lines("$coin traded per minute", 6, 13, 6, [(traded("exchange", C), "{{exchange}}")], "locale",
      "Value of all trades in the last minute, in USDT (Binance) or USD (Coinbase).", decimals=0)
lines("$coin trades per minute", 12, 13, 6,
      [(f"sum by (exchange) (increase(md_trades_total{{{C}}}[1m]))", "{{exchange}}")], "locale", decimals=0)
lines("$coin buying pressure", 18, 13, 6,
      [(f'100 * {traded("exchange", C + ",aggressor=" + chr(34) + "buy" + chr(34))} / ({traded("exchange", C)} > 0)',
        "{{exchange}}")], "percent",
      "Share of the traded value of the last minute where the buyer took the initiative. 50% = balanced.",
      decimals=0, maximum=100)

table = [('md_price{type="last"}', "Last"), (BID % "", "Bid"), (ASK % "", "Ask"),
         ('md_quote_quantity{type="bid"}', "Bid quantity"), ('md_quote_quantity{type="ask"}', "Ask quantity"),
         (spread_bps(), "Spread (bp)"), (traded("exchange, symbol, coin"), "Traded, 1 min"),
         ('md_update_age_seconds{type="quote"}', "Quote age")]
panel("All markets", "table", 0, 22, 24, 9,
      [(f"sum by (exchange, symbol) ({e})", n) for e, n in table], "locale",
      "Now. Quote age is the time since the last quote update: it grows in a quiet market or if a feed hangs.",
      options={"sortBy": [{"displayName": "Market", "desc": False}]}, extra={"decimals": 2})
t = panels[-1]
for target in t["targets"]:
    target.update(format="table", instant=True, range=False)
t["transformations"] = [
    {"id": "merge", "options": {}},
    {"id": "organize", "options": {
        "excludeByName": {"Time": True},
        "indexByName": {"symbol": 0, "exchange": 1, **{f"Value #{chr(65 + i)}": i + 2 for i in range(len(table))}},
        "renameByName": {"symbol": "Market", "exchange": "Exchange",
                         **{f"Value #{chr(65 + i)}": n for i, (_, n) in enumerate(table)}}}}]
t["fieldConfig"]["overrides"] = [
    {"matcher": {"id": "byName", "options": n}, "properties": [{"id": k, "value": v} for k, v in props.items()]}
    for n, props in {"Quote age": {"unit": "s"}, "Spread (bp)": {"decimals": 3}, "Traded, 1 min": {"decimals": 0},
                     "Bid quantity": {"decimals": 4}, "Ask quantity": {"decimals": 4}}.items()]

save("prices", "Prices", [{
    "name": "coin", "label": "Coin", "type": "query", "refresh": 2, "sort": 1,
    "datasource": {"type": "prometheus", "uid": "prometheus"},
    "query": {"query": "label_values(md_price, coin)", "refId": "coin"}, "definition": "label_values(md_price, coin)",
    "current": {"text": "BTC", "value": "BTC"}, "includeAll": False, "multi": False,
}])
