# Market regime server

A foreground Go server for a personal Apple TV market dashboard. One LAN address serves stock breadth, equity benchmarks and spot volatility indices. Every client reads the same in-memory market data. Adding a TV does not open another provider session.

## Run on Ubuntu

Use Go 1.22 or later and Bash. The first build needs network access to download the dependencies listed in `go.mod`.

```bash
cd ~/market-regime-server
# On a fresh checkout, create the private settings file once.
(umask 077; cp -n .env.example .env)
nano .env
./go.sh
```

Fill in `APCA_API_KEY_ID`, `APCA_API_SECRET_KEY` and `DATABENTO_API_KEY`. Match `ALPACA_ACCOUNT=paper` or `live` to the Alpaca key pair. The default `sip` feed requires real-time SIP access. Set `ALPACA_FEED=iex` to use IEX observations and IEX-based breadth. Databento needs live access to Core Indices. [Alpaca feed coverage](https://docs.alpaca.markets/us/docs/market-data-faq) · [Databento Core Indices](https://databento.com/blog/databento-core-indices)

The launcher builds the binary, creates a private `.env` from the template if missing, and runs in the terminal. Press **Control-C** to stop. Restart after editing `.env`. Exported environment variables take precedence. A missing key leaves its collector marked `unconfigured`, so you can test the LAN endpoint before activating the subscriptions.

The default listener is `:8080` on all interfaces. The terminal prints client URLs for private IPv4 interfaces. You can also run `hostname -I` on Ubuntu to find its LAN address. Clients on the trusted LAN need inbound TCP 8080, or the port you set in `LISTEN_ADDR`. The server uses HTTPS to Alpaca and outbound TCP 13000 to Databento. The local endpoint uses plain HTTP and has no client authentication.

## Client API

| Transport | Address | Behavior |
| --- | --- | --- |
| HTTP GET | `http://UBUNTU-LAN-IP:8080/api/v1/market` | One JSON snapshot |
| WebSocket | `ws://UBUNTU-LAN-IP:8080/api/v1/market` | A full JSON snapshot immediately, then once per second |

```bash
curl -sS http://localhost:8080/api/v1/market | python3 -m json.tool
```

Both transports return schema version 1. On reconnect, the first WebSocket message contains everything needed to redraw the screen. A successful HTTP request returns 200 even during an upstream outage. Read the state in the payload.

| Field | Meaning |
| --- | --- |
| `generated_at` | UTC time the server assembled this response |
| `equity_feed`, `index_dataset` | Alpaca feed and Databento dataset used |
| `equities[]` | Display-order watchlist, with `symbol`, `value`, `as_of`, and `state`. Includes `previous_close` and `change_pct` when a comparable close is available |
| `bid_ask` on stock and ETF rows | Overnight two-sided quote with independent `bid`, `ask`, `as_of`, `state` and `feed`. The top-level `value`, `as_of` and optional `feed` on the row identify the last trade or minute close. Either observation can exist alone |
| `indices[]` | Official published index levels, including spot VIX. VIX also has `change_5m_pct` and `change_15m_pct` when a baseline is available |
| `benchmark_chart` | Regular-session one-minute closing prices for the first four watchlist symbols, with the previous session under `prior` |
| `vix_chart` | Spot VIX for the matching regular equity sessions. Both `current` and optional `prior` have `start`, `end`, `open` when known, and minute `closes` with nulls for missing observations. |
| `sectors[]`, `sector_benchmark` | Eleven named Select Sector SPDR ETF quotes and their SPY comparison quote. `vs_spy_pp` gives the difference in percentage points |
| `nasdaq_etf` | ONEQ, the Nasdaq Composite tracking ETF, quoted in dollars per share |
| `breadth` | New York session date, universe size, advancing, declining, unchanged, above VWAP, percentage above VWAP, and the eligible count for each comparison |
| `sources` | Provider and collector status, including the Alpaca trade connection (`alpaca_stream`) and breadth snapshots (`breadth`) |

For the first TV screen, use the spot VIX level and its five-minute change, SPY and QQQ percentage changes, advancing versus declining counts, and percentage above VWAP. The API returns percentages directly, so a value of `2.5` displays as `2.5%`. Show a dash for an unavailable value. Put the observation time next to stale data.

### Historical bars and trading calendar for research

Any LAN client can request exchange dates or historical bars through the same endpoint. Symbols are independent of dashboard watchlists. Ethan supplies its configured provider credentials and makes read-only requests on demand. Longer downloads follow the returned cursor, one page at a time.

```bash
curl -G 'http://localhost:8080/api/v1/market' --data history=bars --data symbol=TQQQ --data start=2026-10-01 --data end=2026-10-02 --data timeframe=1Min
curl -G 'http://localhost:8080/api/v1/market' --data history=calendar --data start=2026-09-01 --data end=2026-12-02
curl -G 'http://localhost:8080/api/v1/market' --data history=bars --data source=databento --data symbol=VIX --data start=2026-10-01 --data end=2026-10-01
```

- **Stock and ETF bars** use the configured daytime Alpaca feed by default. You may set `feed=sip|iex|boats|overnight` subject to your entitlement. `timeframe` defaults to `1Min` and accepts Alpaca minute, hour, daily, weekly and monthly bar sizes. `adjustment` defaults to `raw` and also accepts `split`, `dividend`, `spin-off` or `all`. The `bars` array retains Alpaca's OHLC, volume, VWAP, trade count and interval-start timestamp. Extended-hours bars are included when the feed publishes them. For historical ATS bars, `feed=overnight` is an alias for `boats`. The response identifies the actual provider feed. [Alpaca historical bars](https://docs.alpaca.markets/us/reference/stockbars)
- **Index bars** use `source=databento` and any available raw symbol in Ethan’s DBIX.CORE dataset. Timeframes are `1Sec`, `1Min`, `1Hour` and `1Day`. The output contains OHLC index levels and interval-start timestamps. Index publications have no share volume or share-weighted VWAP. History availability and billing follow the provider account. [Databento historical time series](https://databento.com/docs/api-historical/timeseries/timeseries-get-range)
- **Date and paging conventions** apply to both sources. Date-only bounds include both New York calendar dates. For RFC3339 timestamps, the start is inclusive and the end is exclusive. Responses identify the symbol, provider, feed, adjustment and timeframe. Choose `limit=1..10000` and repeat the same query with the returned `next_page_token` as `page_token` until it is absent. No eligible bars returns an empty array. Four research requests may run concurrently. HTTP 429 signals that a client should retry. The dashboard WebSocket continues independently.
- **Calendar** uses inclusive `YYYY-MM-DD` date bounds. Each entry has a session date and New York opening and closing times, including early closes. [Alpaca trading calendar](https://docs.alpaca.markets/us/reference/legacycalendar)

### Two-session history

Use the same endpoint with an HTTP query to retrieve the archive. The server keeps the two most recent **regular sessions that have opened**, using the New York exchange calendar and its actual closing times. Before the open, on holidays and on weekends, the latest completed session stays available. At the next regular open, the new day starts alongside the previous trading day.

| Query | Contents |
| --- | --- |
| `?history=breadth` | Session dates, open and close, and arrays of observed and estimated breadth readings with timestamps, counts and denominators |
| `?history=2d` | The full archive. Each observed minute can include breadth, watchlist and sector ETF prices, macro quotes, Databento indices including VIX, the regime and setup assessment, and price pressure |

```bash
curl -sS 'http://localhost:8080/api/v1/market?history=breadth'
```

Sessions are oldest first. The live snapshot carries a small `history_revision` so clients can fetch the archive when it changes. The one-second live stream continues independently. Ethan records one observation per regular-session minute even with no clients connected, and writes an atomic checkpoint to `SESSION_STATE_PATH` with `.history.json` appended. For the default setting this is `state/session.json.history.json`. Keep the state directory when upgrading.

On startup and after gaps, Ethan can reconstruct completed five-minute intervals from Alpaca historical bars. `bar_estimates` contains the breadth estimate and available watched-symbol prices. Full-archive frames also include the corresponding raw bars in `bars`, keyed by symbol, with the provider’s open, high, low, close, volume, VWAP and bar start time (`o/h/l/c/v/vw/t`). The frame timestamp is the end of the interval. Completed sessions get a full bar pass after the close. Breadth uses the configured universe or today's listed directory ranked by the preceding session's dollar volume, the raw prior close, the latest regular price, and cumulative volume-weighted regular-session VWAP. Listings, trade timing and bar eligibility can differ from the live universe and snapshots. Use `observed` first for overlapping minutes. Missing eligible observations remain missing. Regime, price pressure and index readings in this archive come from observations Ethan actually recorded. The live endpoint also offers the dedicated two-session benchmark and spot VIX charts. [Alpaca historical stock bars](https://docs.alpaca.markets/us/reference/stockbars)

### Breadth and equity timing

By default, the server reads Alpaca's active tradable U.S. equity directory. It selects NASDAQ, NYSE and AMEX listings whose names identify common shares, ordinary shares, ADRs or shares of beneficial interest. Name filtering is approximate. From those candidates it ranks up to 3,000 by the prior session's daily VWAP times volume. Membership is fixed for the observed New York trading date within a run. To use an exact universe, set `BREADTH_SYMBOLS=AAPL,MSFT,NVDA` or another comma-separated list. [Alpaca asset directory](https://docs.alpaca.markets/us/reference/get-v2-assets-1)

Each cycle requests snapshots in batches of 100. The next cycle starts `EQUITY_REFRESH` after the last finishes, 30 seconds by default. The equity watchlist defaults to SPY, QQQ, IWM and DIA. Set `EQUITY_SYMBOLS` to change it. SPY supplies the reference session and previous trading date, including after holidays. [Alpaca stock snapshots](https://docs.alpaca.markets/us/reference/stocksnapshots-1)

One shared Alpaca WebSocket subscribes to trades for the dashboard ETFs. During regular hours it also subscribes to every member of the selected breadth universe. Each one-second dashboard update uses the newest eligible trades received, including for sectors, SPY and ONEQ. Snapshots supply prior closes and daily VWAPs, reconcile observations and continue during stream outages. The observation timestamp advances when a price observation arrives. [Alpaca real-time stock data](https://docs.alpaca.markets/us/docs/real-time-stock-pricing-data)

- Price is the latest trade, with the latest minute-bar close as a fallback. The timestamp belongs to the selected observation. Snapshots can include extended-hours activity.
- Advances and declines compare the session's latest observed price with the prior trading date's reported close. A missing price or prior close excludes the symbol from `compared_to_close`. The comparison uses provider-reported prices without a separate corporate-action adjustment.
- The VWAP comparison uses Alpaca's daily bar VWAP for the same New York date. The percentage is `100 × above_vwap / compared_to_vwap`. It is null until a positive-volume same-date bar and a usable price exist for at least one stock. This follows Alpaca's bar aggregation and trade-condition rules. [Alpaca bar aggregation](https://docs.alpaca.markets/us/docs/market-data-faq)
- After the first complete sweep, regular-session advancing, declining, unchanged and above-VWAP counts are recalculated from the latest available prices each second. `as_of` is the newest contributing observation. Individual members can have earlier observations on that trading date. A stream reconnect or a delayed snapshot retains the most recent observations collected so far for that session.
- During regular trading, the breadth source shows separate A/D and VWAP coverage against the full universe. Stocks whose latest known price predates the scheduled open remain in the universe and are listed as awaiting a regular-session price. A current reading is healthy when both comparisons cover at least 95% and every omitted member is awaiting its first regular price. A missing snapshot or reference for an observed stock, lower coverage or stale data produces a partial status. A failed snapshot request retains its provider error.

### Benchmark history and sector comparisons

The collector uses Alpaca's trading calendar to find the previous and current sessions for the SPY observation date, including holidays and early closes. A midday start loads the previous regular session and all elapsed regular-session minutes for the current day. The shared collector then refreshes the newest minutes. Every TV gets the same history in its first populated snapshot. [Alpaca trading calendar](https://docs.alpaca.markets/us/reference/legacycalendar) · [Alpaca historical bars](https://docs.alpaca.markets/us/reference/stockbars)

For each symbol in `benchmark_chart.closes`, element `i` is the raw closing price for the minute beginning at `start + i minutes`. The interval ends just before `through`, capped at the scheduled `end`. An empty array before the open means no regular minutes have elapsed. A JSON `null` records a missing minute. The optional `prior` object has its own `start`, `end` and `closes`. Both sessions use the configured Alpaca feed. The TV plots percentage change from the quote's `previous_close`. The TV keeps the regular close as its Overview headline and displays later observations separately.

The sector watchlist and SPY are collected independently of breadth membership. A sector up 1.20% while SPY is up 0.75% has a `vs_spy_pp` of +0.45. The server omits this field when either return is unavailable, either quote is stale, the dates differ, or observation times are more than two minutes apart. [State Street sector ETF coverage](https://www.ssga.com/us/en/intermediary/capabilities/equities/sector-investing/select-sector-etfs)

### Index timing and outages

Databento streams the `trades` schema from `DBIX.CORE`, where each record carries a published index value. The default series are VIX, SPX, RUT, VIX1D, VIX9D, VIX3M, VVIX, VXN, RVX and SKEW. Set `INDEX_SYMBOLS` to customize the list. VIX is always included. The VIX change fields compare against the last observation at or before the target time on the same New York date, with a maximum baseline gap of one minute. [Databento index normalization](https://databento.com/docs/datasets/dbix-cgif)

The VIX chart combines live and replayed ticks with Databento historical one-minute bars for completed sessions. Historical access uses the same server-side key over HTTPS. Clients share each backfill. The color reference is the opening spot observation near the regular equity bell. The headline can update outside the plotted hours.

Collectors run independently. Databento reconnects with backoff and requests available intraday replay. During replay, the source reports `replaying` and cached observations stay stale until the gateway signals that it has caught up. The server keeps values in memory and repopulates them on restart. If the replay window has no publication for an index, its value stays null until the next publication.

`state` is `unavailable` before an observation, `current` while the source is healthy and the observation is within `STALE_AFTER`, or `stale` when an observation ages or its collector fails. The default age limit is two minutes. Quiet markets, infrequently published indices and closed sessions can all have stale observations while their connections are healthy. All timestamps are RFC 3339 UTC. Use `as_of` for market time.

## Verify

```bash
go test -race ./...
go vet ./...
```

The integration tests use local provider fixtures and real HTTP and WebSocket clients. They exercise asset selection, session rollover comparisons, missing data, gateway authentication and symbol mapping, VIX changes, and disconnect behavior without provider credentials.

## Continuous operation and New York time

Leave `./go.sh` running in the terminal across session boundaries. All Apple TV dates and times and server terminal timestamps use `America/New_York`, including daylight-saving transitions. API instants stay in UTC. The new `session` object includes the exchange time zone, trading date, market phase, venue status, scheduled transition, next regular open and last regular close. Sunday evening and Monday before dawn share Monday's trade date. The collector refreshes Alpaca's trading calendar daily and uses actual core closes, including early closes. A weekend or holiday slows the poll to five minutes, bounded by the next opening. Regular stock breadth only runs during the core session.

On eligible Sunday–Thursday evenings, Alpaca's overnight ATS feed opens at 8 p.m. ET. Starting December 6, 2026, Nasdaq and NYSE Arca open at 9 p.m. Nasdaq ends its overnight session at 3:55 a.m. Arca continues through 4 a.m., when the dashboard switches to its daytime feed. The normal regular session runs from 9:30 a.m. to 4 p.m. Alpaca publishes ATS and consolidated SIP data separately. [Alpaca launch FAQ](https://docs.alpaca.markets/us/docs/nms-exchanges-235-overnight-dec-6-2026-faq) · [Nasdaq issuer FAQ](https://www.nasdaq.com/docs/nasdaq-global-trading-hours-faqs-for-issuers) · [NYSE Arca regulatory memo](https://www.nyse.com/publicdocs/nyse/markets/nyse-arca/rule-interpretations/2026/Extended_Hours_Trading_%28Arca_Equities%29_%2811.10.2026%29.pdf)

With daytime SIP, `ALPACA_OVERNIGHT_FEED=auto` starts on BOATS. After the exchange opens it selects SIP when SPY and QQQ each have a trade, minute close or two-sided quote from that session within the past two minutes. A later sweep can return to ATS coverage if SIP goes quiet. If Alpaca denies BOATS access, auto uses the indicative overnight feed and rechecks the BOATS entitlement next trade date. Set `boats`, `sip`, or `overnight` explicitly to pin a feed. Daytime IEX defaults to `overnight`. That feed supplies indicative quotes and 15-minute-delayed trades. Delayed trades and quotes alone cannot trigger a regime alert. [Alpaca overnight data entitlements](https://docs.alpaca.markets/us/docs/245-trading-for-trading-api)

The server subscribes once on behalf of all connected clients and reconciles overnight watchlist quotes with snapshots. A newer one-sided or crossed quote clears the previous bid and ask. A valid quote becomes stale after the shorter of two minutes and `STALE_AFTER`. Bid/ask observations expire at a feed or session change. Regular-session charts, breadth and official Databento index levels keep their own observation times.

`last_session` reports the latest completed regular date, the configured benchmarks’ daily closing prices in `prices`, SPY and QQQ close-to-close returns and the last observed regular assessment and breadth if available. The server checkpoints the calendar and review atomically at `SESSION_STATE_PATH` (default `state/session.json`). A cold start can backfill closing comparisons from the provider. A cached assessment retains its observation timestamp. `phase_chart` supplies SPY minute closes from the start of the active phase, including gaps. `benchmark_chart` remains the regular-session history for existing clients.

## Regime and setup evidence

The `regime` assessment combines completed SPY and QQQ minute bars with current sectors, breadth and macro observations. While the trade stream is connected, the server reevaluates this evidence for the dashboard each second. The assessment timestamp identifies the latest completed minute. Both ETFs require at least 20 usable minutes, 80% coverage of the phase and of the trailing window, and recent observations. Each phase resets its volume-weighted VWAP. Path efficiency divides the absolute first-to-last price change by total absolute minute-to-minute movement over up to 30 minutes.

- A directional ETF vote requires efficiency of at least 0.30, a move of at least 0.08%, and price on the matching side of VWAP. A bias requires agreement between SPY and QQQ and a net two supporting votes. Sector participation requires seven current ETFs. Core breadth requires fresh observations for at least half the universe and measures advances against the prior close. Outside core hours the model drops regular breadth. After-hours sector confirmation compares with that day's core close.
- `price_pressure` counts rising minus falling prices between successive fresh observations in the configured stock universe and includes the number compared. Its chart is a sampled breadth proxy. The licensed NYSE TICK is a distinct tick-by-tick index. VIX's 15-minute change can temper an opposing bias. UUP, GLD and USO supply dollar, gold and oil ETF proxies. Databento's TNX supplies the 10-year Treasury yield, displayed as the published index divided by ten. Two simultaneous large cross-asset moves temper favorable setup ratings. [Databento TNX](https://databento.com/catalog/dbix/DBIX.CORE/Indices/TNX)
- A favorable directional breakout requires both ETFs trending, stronger SPY efficiency and broad confirmation. Reversion to VWAP is favored when both paths are choppy, SPY has crossed its phase VWAP at least twice and participation is mixed. The displayed phase low and VWAP provide price context. Labels and thresholds are explicit heuristics. Intraday momentum research motivates examining persistence, but does not validate these thresholds, night-session signals or profitability. [Gao, Han, Li and Zhou](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=2552752)
- The server replays non-overlapping SPY setups within the current phase. A breakout closes beyond the prior 15-minute high or low. Its target and stop are one preceding mean minute range from entry. A low-reversion event touches a new phase low, closes within one mean range of it, and has at least one range to entry-time VWAP. Its stop is one mean range below the low. The next 15 completed bars determine whether target precedes stop. Unresolved timeouts count as misses. Ambiguous same-bar and missing-data paths are excluded. Five or more scored observations with at most one-quarter hitting target downgrade a favorable reading to mixed. Counts describe that session and exclude fees and slippage.
- A spoken change requires three distinct consecutive minute readings spanning two minutes, and a ten-minute cooldown. The server publishes a timestamped `announcement` with a stable ID for 75 seconds. TVs skip replay, duplicate and expired events. Each TV's **Server → Voice alerts** settings control the Kokoro endpoint, voice, mute and test playback. Speech runs on the TV, independently of other clients.

### Same-day options expected move

`GET /api/v1/market?view=expected-move&symbol=SPY` returns an opening range and the current remaining move for that New York regular session. Supply `as_of` as an RFC3339 instant for replay. Prices are dollars per share. Each range includes the underlying midpoint, ATM strike, dollar and percentage move, low, high and quote timestamp. `status` describes the remaining move independently of `opening_status`.

Ethan uses the configured Alpaca stock feed and official OPRA bid/ask midpoints. It weights the ATM call plus put at 60%, the first OTM pair at 30% and the second pair at 10%. Equidistant ATM strikes resolve to the lower strike. Quotes must be positive, uncrossed, at most 30 seconds old and span at most 10 seconds. An option spread must be within the greater of $0.05 and 25% of its midpoint. The underlying spread limit is the greater of $0.02 and 0.5%. Thin markets can therefore have no estimate. Queries share a 15-second live refresh and retain the timestamp of the last valid result.

The first valid capture in the opening five minutes is fixed. Ethan also monitors configured equity symbols and previously sampled tickers during this window. For a missed opening it can reconstruct six OPRA contract quotes from Databento and a matching historical Alpaca stock quote, sampling at 09:31, 09:32, 09:33 and 09:34 ET until a valid range is found. Historical opening estimates are reserved on disk before each download. The default ceiling is $0.01 per ticker per trading day. Set `EXPECTED_MOVE_OPENING_BUDGET_USD=0` for live capture only. The remaining live calculation uses Alpaca independently of the historical worker and its budget.

Observations and cost ledgers live under `expected-moves/` beside `SESSION_STATE_PATH`. Keep this directory across restarts. Historical reads show only samples available by the requested instant. A reconstructed opening can supply a remaining estimate at its sample time for up to 15 seconds. Later intraday remaining estimates require contemporaneous recordings. A gap older than 45 seconds is stale. Overnight and after the regular close the live remaining reading is closed.

To repeat the opt-in historical smoke test, set `MOVE_SMOKE_STATE_DIR` to a persistent test directory and run `go test -v -run '^TestHistoricalExpectedMoveSmoke$' -count=1 .`. It requests expired SPY contracts from December 4, 2026 and checks the opening, replay boundary, restart and stored cost.
