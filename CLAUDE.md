# CLAUDE.md — sol-sniper

Read this first. It is the hand-over for any Claude session on a new machine: what the bot is, how it is
run, the rules the user set, and where the work stands. Continue from here; do not start over.
Setting up a fresh machine: [docs/NEW_MACHINE.md](docs/NEW_MACHINE.md). Full user guide: [docs/BOT_GUIDE.md](docs/BOT_GUIDE.md).

## What it is

A live Solana memecoin bot (pump.fun / PumpSwap) with a web dashboard on port 8080 (WebSocket 8765).
It trades **real SOL** from the user's wallet. One "Live Controls source" decides which strategy buys:
`launch`, `dayscalp`, `opencopy`, `callout`, `mayhem` (MayhemMode), `mayhem2`, `predict`.
The **Candles** page is a separate engine that can also support those sources (AutoTrade-Candles, below).

## Run, stop, test

```bash
bash scripts/start_bot.sh                 # start (or clear a stop); supervisor starts the bot
bash scripts/stop_bot.sh                  # stop and stay stopped (refuses with a trade open; --force)
bash scripts/safe_restart.sh              # restart only when flat (waits up to 5 min; --force waits, then restarts)
tail -f logs/run.out                      # live log (old runs: logs/run.prev-*.out)
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 venv/bin/python -m pytest -q tests   # anchorpy plugin breaks pytest without it
```

- 3 tests in `tests/test_hard_filters.py` fail already (rule-ID assertions, old); everything else must pass.
- After a code change: run tests, then `safe_restart.sh`. The bot only loads code at start.
- On the user's Windows PC the bot runs in WSL under a supervisor (`scripts/run_forever.sh`, started by the
  Windows scheduled task **SolSniperBot**). A plain `kill` is restarted by the supervisor in ~10 s.
- Before a restart, check the log line `open_mints now [...]` is empty and the heartbeat says `open=0`.

## Rules from the user (keep them)

- **Never restart or stop mid-trade.** Use `safe_restart.sh` / `stop_bot.sh`. Use `--force` only when the
  user says so (e.g. a paused coin that can never close).
- **Never log or commit secrets**: RPC URLs carry keys (log only the host), `config/sniper.yaml`,
  `logs/active-wallet.json` (the wallet private key). The repo is **public**.
- **Do not trade or move funds yourself**, and do not switch Candles to live via the API — the user flips Live.
- **No paid RPC WebSocket streams** (billed per GB). Caller stream = PumpPortal + public RPC logs.
- No extra SOL beyond Max position + fees + rent. Check Auto Trade / dry-run state before restarts.
- Plain, short replies; the user reads screenshots of the dashboard and asks "why" — answer with the log.

## Main files

| Area | File |
|---|---|
| Entry, sources, OpenHolds / CallOuts loops, wallet sweeps | `src/main.py` |
| Positions, exits, sell lane kicks, circuit breaker | `src/risk/position_manager.py` |
| Buy/sell routes (local pump build, Lightning, Jupiter), sell floor | `src/execution/tx_route.py`, `trader.py`, `pump_curve.py`, `fast_lane.py` |
| Candles engine (feeds, inverse ladder, AutoTrade-Candles support, guard) | `src/signal/candle_momo.py`, `candle_core.py` (Config), `candle_store.py` |
| Mayhem2 (follows Mayhem_Mode's BUY/SELL signals; strategies incl. `inv_ladder`) | `src/signal/mayhem2.py` |
| Dashboard API + data caches (OpenHolds, MayhemMode, Decoded) | `src/observability/dashboard.py`, `static/index.html` |
| Ledger (Trade Ledger page) | `src/observability/ledger.py` |
| Runtime settings (Settings page) | `src/config/runtime.py`; persisted in `logs/runtime_state.json` |
| Candles settings | `config/candle.yaml` (hot-reloaded within 1 s) |

## Where the work stands (2026-11-13)

**AutoTrade-Candles** — checkbox on OpenHolds (opencopy), CallOuts (callout), Decoded Tokens (launch *and*
dayscalp), MayhemMode (mayhem). Off by default. Ticking it works only on the page of the current Live
Controls source (else: "Change and Select Source to …"). When on:
- Candles clears its own data, its feeds become the source's held coins, Candles goes LIVE.
- The source buys lot 1 and keeps its rules; Candles adds lots and sells by its rule.
- **Guard:** the source's own sells (caller sold, FAST PACE, stops, time stop) go through only while the whole
  trade is in profit; in a loss Candles keeps the coin. Exceptions that always sell: pump paused the coin
  (`mayhem_paused`), manual Sell / −1, Candles' own sells. A held-back rule waits 5 s before re-trying.
- **MayhemMode:** Candles grabs Mayhem_Mode's youngest open (< 30 s old) straight into the feeds and queues a
  MayhemMode buy (one coin at a time; Auto Trade off = watch only). Only coins bought while the open was < 30 s
  are taken over (`pos._open_age`).
- **Dayscalp:** Dayscalp's scan takes the **first scan token** (the scan lists the newest pump coins first)
  and buys it at once as lot 1 — no 5m band / volume / 1s / 1m checks (`quick_entry`); skips blacklist,
  non-pump, and coins Candles already traded or holds; RugCheck still runs when enabled. `src/signal/dayscalp.py` → `_candle_supports_dayscalp()`. That pick (the top row on Decoded
  Tokens, `LAST_CANDLE_PICK`) is fed to the Candles feeds at once, even when Auto Trade is off (watch only).
- Revert (Candles page banner) turns it off and puts Candles back to paper.

**Candles rule now (user's choice 2026-11-12/13)**: inverse ladder, Count `in_a_row`, Reds per lot **4** →
lots on reds 1, 5, 9; Max lots 3; Total cap 0.015 SOL; **green sells all only when the whole trade ≥ Min
profit 15 %, or the Settings Fast Pace margin if Fast Pace Sell is on and lower** (`green_target()`);
Max hold 90 s; Exit reserve 0; Min reserve 0.15 SOL (also blocks lots 2+ on very young coins).

**Mayhem2 feed (2026-11-13)**: two checkboxes on the Mayhem2 page (`mayhem2_feed`, one is always on).
*Mayhem_Mode* (default) = unchanged. *Mixed* = pins take turns New (< 3 min) → Movers → Graduated → New … (`_mixed_pick`, an empty board passes the turn), youngest
first in each board (boards read every 0.8 s / 1.5 s), Solana coins whose mint starts or ends with "pump" only, each board keeps its own coins (a coin on Movers and Graduated is in both); the pin needs no Mayhem_Mode holding, and
**every wallet's** BUY / SELL on the pinned coin is the signal (`ALL_TRADES_URL`); Mayhem_Mode positions are not
read. Coins off the pump curve (graduated) are valued by a Jupiter quote (`_jup_curve`, flat price, 1.5 s cache);
dry run skips the local build for them. Idle unpin (30 s without a trade) and one trade per coin still apply.

**Candles Mixed feed (2026-11-13)**: Candles page Feed checkboxes (`auto_follow`: `mayhem_board` | `mixed`, one is
always on; only when AutoTrade-Candles is off). *Mixed* = same boards as Mayhem2's Mixed (`mayhem2.MIXED_BOARDS`,
reuses Mayhem2's fresh copy, else reads them itself), turns New → Movers → Graduated (`_mixed_want`, `_mx_turn`),
youngest first, pump mints only, New < 3 min; a coin stays while held, else until its trade completes or
`mixed_idle_s` (60 s) with no trade, then the next board's youngest (a handed-over coin is skipped 5 min). Max mints
slots (pro_hold: one). Paper / LIVE follow Candles' Live switch. Graduated coins are valued by Jupiter.

**Candles Mixed = New, Movers, Trending (2026-11-16/17, user's request)**: `candle_momo.CANDLE_MIXED_GROUPS` =
("new", "movers", "trending") — Graduated was removed and pump's Trending board (`TRENDING_URL`, social ranking, 1 h
window, read every 4 s) takes its place; turns New → Movers → Trending → New …, youngest first, mints that start or end
with "pump" only; page label "Mixed (New, Movers, Trending)". Trending coins are old (youngest seen ~4 h) and many are
graduated (Jupiter-priced). Mayhem2's own Mixed feed still uses New / Movers / Graduated. This overrides the
"Graduated" part of the Candles Mixed feed paragraph above.

**Pump.fun coins without a "pump" mint (2026-11-27, user's request)**: Trending's top / youngest coin DragonRiders
(age ~2 h, graduated) has mint …2WyJJCMh but the board says `lp` = "pump" (launched on pump.fun); the "mint starts or
ends with pump" filter skipped it (24 of 79 Trending rows), so the next youngest (CINU, then DEXDATA, ~6 h) was fed.
`_mixed_candidates` (Mixed and Trending) now also takes a row whose `lp` or `pg` is "pump". Paper prices such coins by
Jupiter; LIVE with "Buy only via Lightning / Local" on, `mint_venue` routes a non-"pump" mint to Jupiter → `no_route`
→ the coin is dropped (`unusable`) and the next comes (not seen live yet). The pick is still the youngest coin, not
pump's ranking order.

**No re-buy of a traded coin (2026-11-27, user's request)**: Trending feed, PAIR closed by Exit all at 11:10:15 and gar
bought it again at 11:10:16 — the feed is handed over only at the next board pick (every 2 s), and the Reuse-off guard
existed only for `bp` / `signal`. `_run` now refuses every non-manual new trade (`held` empty) on a coin in
`self.traded` while Reuse same coin is off (skip `COIN_TRADED`); pinned mints are exempt; adds to an open trade are not
affected. This closes the "gar re-buys in the ~1 s before the next pick" item from the Mixed-feed note.

**gar_low L2 level lost after 300 candles (2026-11-27, user's request)**: PAIR (Trending) lot 1 at 01:59:39, at 03:08 it
was −59.7 % but L2 never bought: the lots line said "L2 only at or below —". The chart keeps 300 candles, so lot 1's
candle (`lot_t`) had left it, lot 1 has no `low_ref`, and `_lot_low` returned None (no level = no buy). Now `_lot_low`
remembers the low once the lot's candle has closed (`lot["lot_low"]`, in memory) and, with no candle and nothing
remembered (e.g. after a restart), uses the lot's own buy price `px` (same feed), like `_lot_close` already did.
Same trade after a restart: the lot was on the stream chart, the chart ran on pump_rest (other units, ~SOL vs USD)
with no common candles, so no unit ratio — no L2 level and the reading fell back to Jupiter. `_unit_ratio` now keeps
the last measured ratio and, else, `Feed.ratio_fb` that the value loop sets from a fresh price read (chart candle at
the read ÷ the lots' price that gives that value); `_other_chart_level` falls back to `lot_low` / `px`.

**pro_hold entry rules on the chart's candle size (2026-12-05, user's request)**: the Candles chart's candle-size
dropdown now also sets `candle_tf_s` (Candles config, 1–3600; page posts it on change and follows it on load). In
`_pro_evaluate` the 1s rows are grouped by `_tf_rows` (`_tf_ms`) before every first-buy / entry rule (now, flat, start,
first green, gar, gar_low, ▲ BUY / ◆ BP reads — Pro Trader / Botpredict then see 15 s candles they were not trained on —
Swing zag incl. its stop level), so "candle" means the chosen size; a bucket is final once its time is over.
prev_15s_candle_buy keeps its own 15 s logic on the 1s rows (`live_1s`). Take profit still reads the live price. Signal
ids / `lot_t` / `candleTs` are the bucket start, so one signal per bucket. Only 1s and 15s are offered on the page.

**Candles Mayhem2 feed (2026-12-06, user's request)**: Feed checkbox *Mayhem2* (`auto_follow` = `mayhem2`): the coin
pinned on the Mayhem2 page (`mayhem2.get_engine().pin`) is Candles' feed; a new pin replaces it while flat, a held coin
stays until its trade closes (pro_hold: no second coin). Reuse same coin / Swing trades decide re-feeding a traded coin;
Skip Mayhem coins still applies (Mayhem_Mode-feed pins are Mayhem coins). Origin "mayhem2", Mode "Candles (Mayhem2 pin)";
feed age from the pin (`age0` + time since). The "only OK" drop applies too.

**LIVE: wrong +977.9 % take profit, floor lost, stale floor quote (2026-12-11, user's request)**: (1) FREEMAP (Movers, LIVE)
lot 1 priced on pump_rest (3.73e-6), the chart then ran on the stream (6.2e-8); the converted reading said +5595 % /
+1033 % one second after the buy while the curve said −16 % (`impact` is clamped 0.2–1.2, so it could not correct it).
Now `_chart_off(held, f)`: the chart % is not used (fast take profit, `live_reading`) while the value loop saw real value
/ chart value outside 1/3…3 within `CHART_OFF_S` 10 s (`pos["chart_off"]`, note once), or while a lot priced on the OTHER
chart has no confirmation (`pos["chart_ok"]`, set when the value loop's real read agrees) in the last 10 s — the value
loop's real `upct` (≤ 2 s) is used instead. (2) The ~90 floored tries were refused in simulation (no fee), but at 02:49:32
`_live_sell`'s 10 s window ended and cleared the break-even floor while a lane try kicked at 02:49:31 was still building:
built without floor (`min_sol` 0.000223), sold 0.004369 (−16 %). The floor now stays until `pos._sell_busy` is False
(≤ 15 s). (3) trust (graduated, LIVE, chart +6.9 %): every floored sell try 02:52:57–02:53:07 got "quote 0.005412 under
the floor 0.005653" — `tx_route`'s off-curve floor check used a BACKGROUND Jupiter quote (cached 45 s); it sold +20 % 8 s
late. The floor check now drops the cached entry and asks an urgent (trade) quote every try.

**Paper sell of a Jupiter-priced coin used a 45 s-old quote (2026-12-11, user's request)**: STC (Movers, graduated) 2 lots,
take profit fired 17 times 02:36:35–02:37:01 at +3…+12.6 % but every try was refused BELOW_BREAKEVEN "would get 0.00934"
— the same figure each time: `_paper_sell` asks Jupiter as a background quote, cached `BG_CACHE_S` 45 s (one real quote
at 02:36:38), so the price never moved; Max hold sold it at −6.8 %. Now a quote older than `JUP_FRESH_S` 2 s
(`_jup_quote_time`) is replaced by `live_reading()` (chart price × impact) at the decision and at the fill; reason "…
priced from the chart (Jupiter's quote was cached …)". Live sells don't read a quote (unchanged).

**Pause review + pause-signs recorder (2026-12-08, user's request)**: Mayhem2-feed paper run 02:41–10:38, 401 trades:
take profit 254 +0.49 SOL (avg +0.0019), paused 146 −0.84 (avg −0.0058), total −0.35; break-even needs ~75 % wins at this
payoff (63.5 %). Paused coins are already ~−80 % (median) ≥ 5 s before the pause — one cliff drop — so stops fail: tested
on the trades, a stop at −10…−50 % gave −0.36…−0.42, a time stop 3–30 s −0.38…−0.44, both worse; age / dip below high /
candle size at the buy do not separate paused coins (33–57 % paused in every bucket). 2-lot trades: 63 % paused vs 34 %,
−0.22 of the −0.35 (Max lots 1 offered, not set). Built: `_sign_rec` writes one line per in-memory-coin read of a held
coin (every 1 s; a paused coin 10 s more, `SIGN_AFTER_PAUSE_S`) to `logs/pause_signs.jsonl` — held_s, value / upct,
Candles' paused flag, pump's `SIGN_FIELDS` (mayhemState, mayhemBotCoinSupplied, buy / sell counts, numHolders, top-10 …).
Next: after a day, compare paused vs take-profit trades for a figure that moves before the pause. Not analysed yet.

**Paper sell priced at the decision (2026-12-08, user's request "sell at lightning speed")**: measured on 12 take-profit
sells: signal → booked 0.57–0.84 s, the price moved −10 % … +83 % in that time (GrQcXp signal +22 % trade, booked +2.3 %;
3fVWjb +17 % → +160 %). `_paper_sell` built the sell tx (`pump_sell_tx`, RPC, 100–390 ms) BEFORE the first price read and
started `fill_lag_ms` after the build. Now the build runs alongside (`build` task, awaited before booking), the first
price is read at once and the fill is priced `fill_lag_ms` (450) after the signal's `seen`. The 450 ms stays: it models a
real sell landing on Solana (~one block); lowering it would only make paper look faster than Live. Live path unchanged
(`_live_sell` → `manager.kick_now`); a pre-built / pre-signed sell kept ready while holding is the remaining lever (not built).

**Pump mints only + numHolders guard (2026-12-07, user's request)**: (1) every Candles board feed (Mayhem board, New,
Movers, Trending, Mixed, Mayhem2) takes only mints that start or end with "pump" — the 2026-11-27 "lp / pg is pump"
exception is removed. (2) `HOLDERS_URL` = advanced-indexer `in-memory-coin/<mint>` (`numHolders`, also `mayhemState`).
`_holders_loop` reads it every `HOLDERS_EVERY_S` 1 s for held coins (not paused) and up to 2 watched feeds (lane
mayhem2candleholders). `_run` refuses every non-manual BUY (lot 1 and adds) when numHolders is 0 (skip `NO_HOLDERS`;
cached read ≤ 3 s, else one read at the buy; unknown = buy goes on). A held coin reading 0 is sold off at once
(`_forced_exit` "numHolders 0 on pump — sold off", paper and live). The user wrote "if a position is not bought and
numHolders returns to 0, sell off" — built as "a held position". In LIVE the bot's own wallet is a holder, so 0 is
expected only in paper.

**Candles Mayhem2 feed = youngest ACTIVE coin (2026-12-07, user's request)**: replaces the pin rule below. The feed
is the youngest coin on the Mayhem2 page list (`mayhem2.active_list()` = `candidates()`, pump only) whose State reads
"active" (rows with no state / paused are skipped); the watched coin stays while still active and untraded for
`mixed_idle_s`, a held coin until its trade closes, then the youngest active again. Candles calls `boards_wanted()` on
every pick so Mayhem2 keeps reading its boards (reads only) even when Mayhem2 is off and its page closed. Skip Mayhem
coins does not apply to it (active = Mayhem coin by choice). Mode column "Candles (Mayhem2)".

**Logs stream on a second free node (2026-12-06, user's request)**: after the 19:48 restart api.mainnet-beta refused the
RPC-logs WebSocket with HTTP 429 on every try (10 → 60 s back-off), so no coin had stream trades: every feed was FALLBACK
(pump_rest) / STALE and the "only OK" rule dropped each one after 5 s (grunt, ZAZU, QPANIC …). `caller_stream.RPC_WSS_LIST`
= api.mainnet-beta, solana-rpc.publicnode.com (free; checked: logsSubscribe on the pump program, 1,130 messages in 6 s).
A refusal (429 / rejected / timeout) moves `_run_rpc` to the next node at once (`_wss_i`), unless that node also failed
in the last 60 s (`_WSS_FAIL_AT`, then the normal back-off). `stream_host()` = the node in use; the wallet list
(`list_wallet_signatures`) keeps off that host instead of the fixed api.mainnet-beta.

**Candles New / Movers feeds (2026-12-06, user's request)**: the Candles page Mixed checkbox is replaced by two Feed
checkboxes *New* and *Movers* next to Trending (`auto_follow` = `new` | `movers`; `SINGLE_BOARD_FEEDS`). Same machinery as
Trending: `_groups()` = that one board, its youngest pump coin (New: under 3 min), the coin stays while held, else until
its trade completes or `mixed_idle_s`. Mode column "Candles (New)" / "Candles (Movers)". `mixed` is still accepted
(config / Source Sequence board step) but has no checkbox. Also: `test_pro_hold_value_loop_arms_but_does_not_sell_at_once`
is flaky (fails now and then without any change).

**Only OK is kept (2026-12-06, user's request)**: beer sat STALE 19.9 s while flat. `_drop_degraded` now drops a watched
coin (not held / busy / pinned) whose feed is anything but OK — DEGRADED, STALE or FALLBACK — for `DEGRADED_DROP_S` 5 s
(`f.bad_since`, set in `_health` when the feed leaves OK, cleared on OK); skipped 10 min, next youngest at once. Note:
graduated / Trending coins with no stream trades run on pump_rest = FALLBACK, so they are dropped too unless held.

**DEGRADED feed = next coin (2026-12-06, user's request)**: goldinu (Mayhem board) was paused by pump at 01:48 and never
traded again; the board kept offering it and Candles fed it at 01:54, 01:57, 01:58, 01:59 — every time DEGRADED
("empty candle list" from pump_rest, "no stream trades yet"), entries blocked. `_drop_degraded` (start of `_pick`): a
watched coin not held / busy / pinned whose feed is DEGRADED for `DEGRADED_DROP_S` 5 s (`f.degraded_since`, set in
`_health`) is dropped and put in `unusable` for `DEGRADED_SKIP_S` 10 min (`_degraded_out`), so the same pick feeds the
next youngest. A held coin is never dropped this way. DEGRADED is a coin with no trades, not the board read: the board
URL works; the candle feed comes from the coin's own trades.

**Green after red: no start buy (2026-12-06, user's request)**: STENKS on 15 s candles, gar_low: L1 was bought at
23:21:22 "bought at the start" inside a red 15 s candle — gar / gar_low always bought once at first sight (2026-11-14).
Now neither has a start buy: `first_done` is set and lot 1 is `_gar`'s flat entry, a green after a red on the chart's
candle size (`live_rows` = `_tf_rows`), coin under its high. The first-buy chain is now one if / elif (gar | now | flat |
age | green), so gar never falls into the "first green" buy. Page tooltip / toast say so.

**Take profit refused as DUPLICATE in the buy's candle (2026-12-05, user's request)**: BRAINROT (15 s candles) bought
at 18:35:10, take profit fired at 18:35:13 (+38.3 %) and 18:35:14 (+43.8 %) but both were skipped DUPLICATE: `_pro_emit`
gave every signal `signal_id(mint, candle_t, "pro")`, so a SELL in the same candle as the BUY had the BUY's id (also a
refused sell try blocked the next try in that candle). The first new id came with the next 15 s candle (18:35:15, +18.7 %),
when the curve read gave 0.00442 < break-even. Another BRAINROT at 18:37 lost 20 s the same way. Now a SELL id is
`"pro-sell-<seen ms>"` (every try new; busy / pending / closing still stop double sells) and the candle rules' SELL id is
`rule + "-sell"`; BUY ids unchanged (one per candle). Hit 1s candles too (a sell in the buy's second).

**Candles chart 1s / 15s (2026-12-05, user's request)**: dropdown `#cmChartTf` next to the coin select on the Candles
chart. 15s = `cmTfCandles` groups the 1s candles from `/api/candles?ctx=candle` in the browser (open first, close last,
high / low over the 15 s, volume summed); the raw 1s list stays in `_cmChart.raw`, the choice in localStorage
(`cmChartTf`). Title follows ("15s chart"). Lot / signal marks are placed by time; the Pro Trader lines (EMA / VWAP /
RSI) are still 1s values read at each 15 s candle's start. The engine still trades on 1s candles.

**pro_hold "prev_15s_candle_buy" (2026-12-05, user's request)**: first-buy dropdown `pro_hold_first_at` = `prev15`
(`_prev15` in candle_momo). 15 s candles are built from the 1 s candles (bucket = t // 15000). A: one lot per 15 s
candle — once a 1 s low reaches the previous 15 s candle's low (`f.p15_touch`), buy the moment the 1 s close is back
above it (`f.p15_done` = once per bucket). B: lot 1 not sold → the same rule in each next 15 s candle, one lot each,
up to Max lots / Total cap. Buys skip SOL_OUTFLOW / Min reserve / far-below-high / cooldown (sig first + now_buy +
gar); no start buy, ◆ BP / ▲ BUY → WAIT. Sell = the normal pro_hold take profit (`green_target()`, at once, floored).
The user wrote "15-minute candle" once but "15-second" everywhere else and in the name — built as 15 s.
Entry hint (2026-12-05, ROG screenshot): the chart's "Entry ▸" text said "pro_hold: lot 1 on Botpredict's BUY" for this
rule and Swing zag; `_hint` now describes prev15 (next lot no., previous 15s low, price now, touched / bought in this
15 s candle) and Swing zag. The ◆ BP / BP BUY tags on the chart are Botpredict's replay, not this rule's buys.

**Held Trending coin sold once it leaves the board (2026-11-29, user's request)**: HAKIMI (Trending feed) was bought at
18:14:54 and its chart then showed no candle for an hour (STALE, "last 3610 s ago"). The value loop now checks every
`TRENDING_CHECK_S` 300 s (from the buy) whether an open trade fed from Trending (`_from_trending`: feed origin
"mixed-trending" or the trade's src label) is still on pump's Trending board (`_trend_check`; uses the board copy if
≤ 30 s old, else reads `TRENDING_URL`); not listed → `_forced_exit` "left pump's Trending board … — sold off". A failed
or empty board read sells nothing. Paused coins are not checked (their own watch).

**Feeds stuck on FALLBACK / STALE: the wallet list got the bot's IP refused by the public node (2026-11-28, user's
request)**: Candles feeds were nearly always FALLBACK (pump_rest) / STALE with "ValueError: no stream trades yet". The
trade stream (PumpPortal is off, so RPC logs on wss://api.mainnet-beta.solana.com only) was refused at connect with
HTTP 429 from 03:28 to 11:31 and again from 14:51 — because `_wallet_exec_loop` (every 3 s) asked
api.mainnet-beta for getSignaturesForAddress and got 10,383 × 429 in 12 h. `exec_history.list_wallet_signatures` now
leaves that host to the stream while another public RPC exists, and skips any host that answers 429 for 60 s,
doubling to 15 min (`_WL_COOL`, `_wl_429`). After the restart: stream connected at once, SPSC "OK · stream". STALE
still shows on quiet coins (no trade for `stale_s` 5 s), which is real for old Trending coins. Not fixed: the wallet
list says "empty from every RPC" every 3 s (also before) — then it asks the paid primary.

**One booking per trade (2026-11-28, user's request)**: Pete (Trending) showed two closed trades at 14:48:39, "7 sells
in a row could not read the price … set aside" and "max hold 10000s" (Max hold had just been lowered below its 5 h
hold). Each failed forced sell drops `closing`, so the value loop re-fired Max hold; the 7th fail started `_set_aside`
while another Max hold `_paper_sell` was waiting on its price read, and both booked. `_paper_sell` now books only
while `self.positions[mint]` is still the same `pos` after its reads (no await between that check and the booking).
The duplicate row (id 6568) was deleted from `logs/candle_momo.sqlite`.

**pro_hold "Swing zag buy" (2026-11-27, user's request)**: first-buy dropdown `pro_hold_first_at` = `swing`
(`swing_on`, `_swing` in candle_momo). Flat: ONE lot (L1) on the green candle that follows a red (forming candle, once
per candle; sig `first` + `now_buy` + `gar`, so SOL_OUTFLOW / Min reserve / far-below-high / cooldown are skipped); no
start buy, no adds, ◆ BP / ▲ BUY turned into WAIT. Take profit = `green_target()` as every pro_hold trade. Stop loss =
the red candle's low (`stop_px` on the signal and lot 1): the chart close under it (same feed as the lot) →
`_forced_exit` "swing stop loss …" (not floored, sells at a loss). Reuse: one coin gets up to `swing_trades` (Candles
page "Swing trades", default 3, 1–10) closed trades (`self.trade_n`, in memory — a restart resets the count), whatever
Reuse same coin says (`swing_left` in the `_run` COIN_TRADED guard, `_mixed_candidates`, `_mixed_want` — idle counts
from the last close — Mayhem board keep / ok, offers). Paused / completed: `stopped_state` blocks the next buy and
drops the feed; a held coin that completes is sold off (existing), a paused one can't be sold (Paused Coins watch).
Loss = no reuse (2026-11-28, user's request: LaMisery bought again after −14 % and then −50 % stop losses): a trade
on the coin closed with net SOL < 0 (paper or live) puts it in `self.swing_lost` (in memory) — `swing_left` is False,
the next coin comes; only winning trades reuse the coin, up to Swing trades.

**Max hold without the 1 h cap (2026-11-27, user's request)**: Candles page "Max hold s" refused 36000
("max_hold_s: 36000.0 outside 0..3600"). The range in `candle_core` is now 0..1e10 s and the page input has max
10000000000, step 1.

**Candles Trending feed (2026-11-27, user's request)**: Feed checkbox *Trending* next to Mixed (`auto_follow` =
`trending`, one feed checkbox is always on). Same machinery as Mixed (`BOARD_FEEDS`, `_mixed_boards` /
`_mixed_candidates` / `_mixed_want`) but `_groups()` = ("trending",) only: pump's Trending board, youngest first, pump
mints only, Skip Mayhem coins applies; the coin stays while held, else until its trade completes or `mixed_idle_s`.
Mode column "Candles (Trending)".

**Paused coin took the one-feed slot (2026-11-17)**: after a restart a restored paused coin (ADAWDD; the dashboard's
`mayhem_state_of` does not know it) was pro_hold's one feed in support mode (`_one_feed`), `_single_feed` dropped it,
and it was re-added every 2 s ("Watching ADAWDD (mayhem holds it)" 116 times) — no other coin was fed in the MayhemMode
step. `_one_feed` and the support `want` now skip positions with `paused_at`. Same night pump answered HTTP 429 on every
advanced-indexer board for this IP (board errors are only logged at debug: an empty pick with no log line = look there).

**Lots line under the chart (2026-11-18, user's request)**: `chart_marks().open.lotRows` (`lot_rows()`): each lot's
time (`_mark_ts`), buy price in this chart's units (`_unit_ratio` for a lot from the other chart), % vs the lot before,
% to now; for gar_low / bp also the next lot's level (`nextBelow` = ref × (1 − lot_need_pct), ref = last lot's low /
candle close). Drawn by `cmPaintLots` in `#cmLotRows` above the chart legend. Same day: GEKKO's lot 1 was bought on pump_rest
and after a restart the stream chart held only recent candles, so `_lot_low` / `_lot_close` found no level (gar_low
could never buy lot 2). Both now fall back to `_other_chart_level`: the lot's candle on the chart it was bought on ×
`_unit_ratio`.

**gar_low decides every buy (2026-11-18, user's request)**: Cyber (Lotlow 33 %, xtimes 2) got L2 from ▲ BUY 15.1 %
below L1 and L3 from ◆ BP 3.1 % below L2. With `pro_hold_first_at` = `gar_low`, `_pro_evaluate` now turns every ◆ BP /
▲ BUY call into WAIT (flat or holding): only "green after red – low below" buys, so every add obeys Lotlow / xtimes.
Plain "gar" and the other choices still buy on ◆ BP / ▲ BUY. The "+5115 %" / "+7,528,904 %" take-profit readings on Cyber
(refused by the break-even floor) came from PumpSwap events of OTHER pools in routed swaps (a 0.15 "price" vs
4.1e-7): `amm_own_pool` keeps only the coin's pool (the one seen most often; ≥ 3 events when several are seen), and
`StreamProvider.on_trade` drops a trade 5x off the last close unless 3 in a row agree on the new level.

**Paused paper trades are booked, then corrected if they come back (2026-11-18, user's request)**: a 7 h paper run on
the Mayhem board feed (gar_low) showed +1.01 SOL on 601 closed trades, but 310 paused trades (2.26 SOL in) sat open,
never counted — 321 paused, none traded again; the true result was about −1.24 SOL (not fit for Live). Now a PAPER
paused coin still paused after `PAUSED_GIVE_UP_S` 600 s is booked at 0 SOL (`_pause_give_up`, `_paper_sell(book_at=0)`,
no price read) and `_paused_recover` re-checks one booked coin every 2 s for `PAUSED_RECOVER_S` 24 h: once pump says
completed / active and a price reads, the trade is corrected (`set_trade_cash`, reason "… came back later"). Of the
309 booked, 12 were completed and 1 active a few hours later, worth ~20 % of their cost. LIVE paused coins are
unchanged (watched, never booked). `_paused_loop` checked only the first 8 positions — now every open trade, paused
coins in turns of `PAUSED_WATCH_N` 8. Results: "Paused now (cannot sell)". Re-test started on the Mixed feed with Skip
Mayhem coins (config only).

**Paper sell priced from the chart when the curve read fails (2026-11-18, user's request)**: the Mayhem board run had
7,853 RPC 429s; EVIL (+137 %) / OTTER failed 7 paper sells "price unreadable" and 26 of 36 Unsold Coins were above
cost, while the chart priced them. `_paper_sell`: both curve reads failed (not a NO_ROUTE coin) → `live_reading()`,
else a value ≤ 15 s old (reason "… priced from the chart (the curve read failed: RPC busy)"). A live Lightning sell
needs no price read. Re-test on Mixed: GTAVI (Trending, old coin) sat at −39 % for 9 h with Max hold 0 — only 5 trades
in 9 h; Max hold set to 300 s (config, user's choice).

**No candle close = new coins only (2026-11-18, user's request)**: `idle_left()` applies only while the coin's charts have
no candle at all (counts from the buy / resume; reason "no candle Ns after the buy (trading never began)"). Once any
chart has a candle — moving or stale — it never applies (`pos["had_candle"]`, survives an emptied chart); Max hold
handles those. This replaces the "newest candle" counting in the No candle close paragraph below.

**Own DNS cache for pump reads (2026-11-18, user's request)**: the Candles feed showed "curl: (28) Resolving timed out
after 1500 ms" — the WSL DNS relay (172.30.192.1) sometimes answers late and every failed read builds a new curl
session that resolves again. `fast_get.resolved_ip()` caches each host's address (system resolver, refreshed in a
background thread every 5 min, last good address kept on failure) and `_resolve_opt()` pins it via CURLOPT_RESOLVE
(session `curl_options` in `_read`, per call in `pump_get_fresh`). 0 DNS errors in 5 min after the change.

**▲ BUY signal uses Lotlow / xtimes (2026-11-19, user's request)**: `pro_hold_first_at` = `signal` adds lots like `bp`:
lot 1 on the first ▲ BUY, a later ▲ BUY buys only when its candle closed ≥ `lot_need_pct()` below the last lot's candle
(`_lot_close`; `lower_only` in `_pro_evaluate`); dropdown label, lots line ✓/✗ and next level follow it.

**Pump 429 penalty + readable errors (2026-11-19)**: from 01:34 pump answered 429 on all three hosts for this connection;
a single read from another process got 429 too, while the bot sent ~0.1 reads/s (cool-down on pump's side). Pages now
show `fast_get.short_err()` ("pump rate limit (HTTP 429) — reads paused Ns, retrying") instead of "HTTPStatusError"
(dashboard `_short_err`), and `fast_get._count` logs "PUMP reads per second, last minute: host N/s (lane …)" once a
minute to find the loop that overruns pump. The user stopped the bot at 02:01.

**Manual Entry lot had no buy price (2026-11-20, user's request)**: pinned 9hjBLB, bought with the chart's + Entry, showed a
uPnL that sat still while the candles moved. The manual signal had close 0, so the lot was stored with `px` 0 and
`_chart_value` (needs every lot's price) gave nothing: Open positions / chart footer fell back to the value loop's Jupiter
quote (cached up to 45 s; `value_src` "jupiter", not "chart · …"). Now `manual()` puts the chart's last close / feed /
candle time into the signal, so the lot gets a real chart price. An old lot with px 0 is priced from this chart's candle
at its fill (`_lot_px_at_fill`, ±10 s); if the chart no longer holds that time (restart), the value loop sets it once
from the candle at the moment of a price read (one px-0 lot; other lots' value subtracted).

**CallOuts reader budget (2026-11-20, user's request)**: with OpenCopy as the source (02:37–11:48) pump reads were
13–30/s on frontend-api-v3 (997 rate-limit pauses); Candles' charts went STALE / DEGRADED and OpenCopy's 5 slots
filled with dead losers (Max hold off). The CallOuts reader read every caller in pump's home feed (~38) every 1.2 s:
958 portfolio reads in 30 s at 11:48. Now all callers together get `CO_READS_PER_S` 2.5 portfolio reads/s (each caller
every max(pace, callers / 2.5) s), caller totals every `CO_SUMMARY_EVERY_S` 60 s (was 15), caller token holds every
20 s (profile-api, was 8), and each pinned CallOuts coin's tape / price every `CO_PIN_EVERY_S` 3 s (was 1). Measured with
the reader on: ~3 caller reads/s, 0 rate limits. CallOuts rows refresh more slowly (a new caller open shows within
~15 s instead of ~1 s).

**Dust coins flooded pump reads (2026-11-19, user's request)**: after a restart pump reads were 11–12/s on frontend-api-v3
(over pump's ~10/s). The read counter now also lists the top URL paths, and a shared-lane read is tagged with its caller
(`fast_get._caller`: "outer>module.function:line"). The culprit was `main._paint_held` (`_pull`): the start-up wallet
reconcile adopts 5 leftover dust coins as open trades (sell stopped, `_dust_closed_logged`), and the painter read
coins-v2 + swap-api market-activity + user-positions (+ user-portfolio) for each one about every second (~11 reads/s for
coins worth nothing). Dust with sell stopped is now painted once per `DUST_PAINT_S` 30 s. After the fix: ~3 reads/s
(Mayhem2 / Candles candles + mayhem-state). Not explained: the 19:29 run also read ~7/s on the shared lane until ~20:25
although its dust closed at once (before the caller tag) — if it comes back, the minute line names the loop.

**No buy / feed on a paused or completed coin (2026-11-20, user's request)**: of 30 paper trades booked at 0 SOL in 24 h
("paused by pump for 10 min …"), almost all were active at the buy and paused seconds to minutes later (JLONG was
already paused at 1.4 s). `stopped_state(mint)` = "paused" / "completed" from the Paused Coins watch, the board state
(≤ ~1 s old) or a mayhem-state read ≤ 5 s old (`pump_state`); `_run` refuses every non-manual BUY (lot 1 and adds) on it
(skip `COIN_PAUSED` / `COIN_COMPLETED`), and `_pick_feeds` drops a coin that is not held / busy / pinned once it is
paused or completed, so the next coin comes. A pause after the buy cannot be prevented this way.

**Completed at the buy, then went quiet (2026-11-20, user's request)**: $CAT was bought at 18:38:45 and pump said
"completed" (`sell_zero_amount`) 2 s later, so `was_completed` made it a normal trade; its chart printed no candle again
and it sat 15+ min (No candle close only applies before the first candle; Max hold 3600 s). Now the mayhem-state watch
sells off a coin bought already completed once no chart has a candle for `idle_exit_s` (else `COMPLETED_QUIET_S` 120 s)
(`_quiet_s`, `_completed_sell(…, why)`, reason "Mayhem completed and no trade for Ns — sold off").

**Unsold Coins: 1 h retry, Clear button (2026-11-18, user's request)**: `UNSOLD_RETRY_S` = 3600; after it the row's
status says it was retried for 1 h (N tries), still no price, not sellable, retrying stopped. The Retry column now sits
before Reason (it was off-screen at the right, so the user saw no retry although AI / Cyber had been re-priced) and each
row has a Clear button (`POST /api/candle {action: "unsold_clear", mint, ts}` → `unsold_clear`; the closed trade stays).

**One reading everywhere (2026-11-18, user's request)**: AI showed −8.95 % in Open positions and −34.3 % under the
chart. The table used the chart price (`live_reading`), while the chart footer, avg / break-even / target lines
(`chart_marks().open`) and the Exit hint (`_hint`) used the value loop's last Jupiter quote (up to 45 s old).
`reading(mint)` is now the one figure for all of them (live chart reading, else the last quote; the quote stays in
`quote_upct`). The `impact` measurement in the value loop now uses `_chart_value` (same unit conversion for a lot
bought on the other chart).

**Unsold after 3 failed sells, retried there (2026-11-18, user's request)**: NSA (Movers, graduated) bought at 00:17:57,
then 7 paper sells failed "price unreadable" over 6 min while the value loop priced it — the paper sell's Jupiter quote
(non-urgent) was skipped by the background Jupiter limiter. (1) `_paper_sell`: no Jupiter quote → priced from
`live_reading()` (chart × impact), else a value read ≤ 15 s old (reason "… priced from the chart"). (2) Still no price:
`pos["sell_fails"]` counts; at `SELL_FAILS_SET_ASIDE` 7 (was 3; user 2026-11-18) the trade goes to `_set_aside` at once (not after 90 s), booked at
its last value, next coin comes. (3) Unsold Coins page, paper rows: `retry` — `_unsold_retry` (value loop) re-reads the
price every 10 s for `UNSOLD_RETRY_S` 10 min; on a read the booked closed trade is corrected (`store.set_trade_cash`,
row `trade_id`), status shown in the new Retry column. LIVE set-aside is unchanged (only with no price route; coins stay
in the wallet). `_set_aside` runs once per trade (`pos["aside"]`).

**No candle close (2026-11-18, user's request)**: pumpcity sat in Open positions with no trade for 15 min. Candles page
"No candle close s" (`idle_exit_s`, default 30, 0 = off, next to Max hold): an open trade whose coin printed no new candle
on any of its charts for that long (counted from the newest candle, the buy or a resume — `idle_left()`) is closed by the
value loop (`_forced_exit`, reason "no candle for Ns (coin stopped trading)", paper and live). Open positions' Max hold
cell shows "no candle · closes in Ns" once 5 s pass without a candle (`idleLeft` in `/api/candle`). Paused coins are
not affected (their own watch).

**Graduated coins get a live chart (2026-11-17, user's request)**: pump's chart ran ahead of the bot's on GEKKO
(PumpSwap). The RPC logs subscription (public node, `mentions: [coin]`) already received every PumpSwap trade but only
pump's curve TradeEvent was decoded. `caller_stream.decode_amm_logs(logs, mint)` reads PumpSwap BuyEvent
(`67f4521f2cf57777`) / SellEvent (`3e2f370aa503dc2a`) from the "Program data:" lines — base amount at byte 16, quote
amount at 64, user pubkey at 152; the event has no mint, so the coin comes from the subscription id (`by_sid`, coin
subscriptions only). Checked live on GEKKO: 405 trades in 75 s, consistent prices. They feed the stream chart like any
trade (so the feed switches from pump_rest to stream). A lot priced on the other chart is converted by the two charts'
close ratio over their last common candles (`_unit_ratio`) in `_chart_value`. The Candles page redraws the chart every
0.3 s (was 1 s). Graduated coins only get this while they are among the RPC-logs subscriptions (Candles feeds first).

**Open positions follow the chart (2026-11-17, user's request)**: GEKKO (graduated, Jupiter-valued) showed 0.005046
SOL / +0.48 % for 20+ s while the candles rose ~4 %. Cause: background Jupiter quotes are cached up to 45 s
(`jupiter.BG_CACHE_S`), and the value loop re-scaled `impact` = old quote / chart price now every second, which pinned
the fast chart reading (`_fast_upct`, used by the sell at once) to the old quote as well. Now `_val_at[mint]` = when the
price behind the value was really read (`_jup_quote_time` from Jupiter's cache entry; curve reads = now) and `impact`
is only re-measured on a price ≤ 2 s old. `snapshot()` shows Value / uPnL / % from `live_reading()` (chart price now ×
impact, after fees; `value_src` "chart · …", the value loop's figure in `quote_upct`); a paused coin or a chart with no
candle for 15 s keeps the value loop's read. pump_rest charts still arrive 1–4 s late.

**Lotlow % / xtimes (2026-11-17, user's request)**: Candles page fields next to the pro_hold first-buy dropdown
(`lot_low_pct` default 25, `lot_x_times` default 1). Used by "buy green after red – low below" (`gar_low`) and "buy only
on ◆ BP BUY" (`bp`): lot 2 must be ≥ Lotlow % below lot 1 (gar_low: the red's low AND the green's open under the last
lot's low by that much; bp: the candle close under the last lot's candle), and each later lot xtimes the step before
(`lot_need_pct`: 33 / 2 → L2 33 %, L3 66 %, L4 132 %). A step ≥ 100 % can never happen → no further lot. Max lots /
Total cap still apply. gar_low was "any lower" before; Lotlow 0 restores that. Replaces the fixed `BP_LOWER_PCT`.

**Pump rate limit back-off (2026-11-17)**: every pump page showed "HTTPStatusError" and no coin was scanned for 20+ min —
pump answered HTTP 429 on all hosts for this connection and `fast_get` did not slow down on a 429 at all (only 403 had a
cool-down). Now `_rate_limited(url)`: more than 2 × 429 from a host inside 3 min pauses EVERY read of that host 5 s, 10,
20, 40, then 60 s at a time (`_rate_until`, checked by `_cooling`); each good answer takes one 429 off the count, so a
short overrun pauses nothing. Log: "PUMP rate limit (HTTP 429) on <host> — every read of it is paused N s".
`rate_limit_left()` gives the seconds left (not shown on the dashboard yet). Likely trigger that night: the ADAWDD
feed churn (a new feed every 2 s = chart + state reads) plus five restarts.

**Mixed feed stuck on a finished coin (2026-11-16)**: MONY stayed on the feed 8 min, flat, nothing else traded. Its
trade closed, the hand-over dropped `_mx_since[m]`, but a re-buy in flight (`busy`) kept the feed; from then on "since"
was "now" on every pick, so the coin was never done or idle. `_mixed_want` now restores the start time from
`traded[m]` (else now, once). Still open (offered): with Reuse same coin off, "gar" re-buys the coin in the ~1 s before
the next pick drops it (MONY was traded 3 times) — the guard exists only for `bp` / `signal`.

**Paused Coins (2026-11-14, user's request)**: a Candles trade whose coin pump pauses is NOT sold
(`_pause_hold`: `pos["paused_at"]`; board state for Mayhem board / Mixed feeds, pump's mayhem-state every 2 s for every
other open trade). New dashboard tab **Paused Coins** (`paused` in `/api/candle`, `paused_view()`), refreshed every
second. `_paused_loop` checks each held paused coin every second: mayhem-state active (or no state) → `_pause_resume`
(trade continues, Max hold counts from `resumed_at`, sells on profit); value < 0.0002 SOL or 2 % of cost →
`_pause_leave` (booked, coins left in the wallet). One trade at a time counts a buy still being sent (`trading()` = active + `busy` + `pending`; a second coin was bought in the ~1.6 s before a fill was booked). Open positions shows a paused coin as "paused · watching" (Max hold counts from `resumed_at`). While paused: no Max hold / stop / reserve exit, and the coin is not
fed or counted as open (`active_positions()`), so the next coin comes. Paused state is saved with the position (`positions.paused_at` / `pause_state` columns), and a restored trade's Max hold counts from the restart (`resumed_at`), so a restart neither forgets nor force-sells a paused coin. Pump refuses sells of a paused coin (error
0x1788 / 6024 seen on KRILLION; $ANIMAL sold in the first second after its board said paused).

**Completed is not paused (2026-11-15, user's request)**: pump state "completed" (the Mayhem run is over) can be sold, so
a held coin is sold off at once (`_completed_sell` → `_forced_exit`, retried every 5 s) instead of going to / staying on
the Paused Coins page — from the board state (`_pick`) and from `_paused_loop` when a paused coin turns completed. Only
"paused" is held. An open trade is also checked on pump's mayhem-state every 2 s (a coin that left the board has no
board state — HALH sat open while completed); a coin bought already completed (`was_completed`) trades normally. `paused_mints` is pruned of coins no longer held.

**Newest coin only; a resumed paused coin stays off the feed (2026-11-15, user's request)**: one trade and one feed at
a time, and the feed is always the newest coin at the moment the trade completes — no coin waits for a turn. (1) Mayhem
board: a coin whose trade completed is no longer kept (`keep` excludes `self.traded`); the pick is the board's youngest
right then (the same coin only if it still is the youngest). (2) A paused coin that moves again (G6S / PPAWS came back
next to OLRGTA5 = three open trades) never rejoins the feed / open trades (`_resume_off_feed`): it stays on the Paused
Coins watch, state "moving again — sells on profit or at Max hold", and `_moving_exit` sells it there — at once at
`green_target()`, else at Max hold counted from `moving_at`. OpenCopy + AutoTrade-Candles (several coins by design)
still resumes via `_pause_resume`. Offers / Mixed / Dayscalp / MayhemMode already took the newest at that moment.

**Completed dust (2026-11-16)**: a completed coin worth < 0.0002 SOL / 2 % of cost cannot be priced or sold (graduated, no
Jupiter route) — CHIMP was retried 124 times in 16 min and held the one-trade slot, so nothing traded. `_completed_sell`
now books it as dust (`_pause_leave`); any other completed sell that fails 6 times goes back to the normal exits.

**Pause recorder (2026-11-16, user's request)**: `CandleMomo._watch_rec` writes one line per mayhem-state read of an open
Candles trade to `logs/pause_watch.jsonl` (held_s, coin age, last 1s candle, value / upct, pump's whole state record incl.
the Mayhem agent's buy / sell counts and SOL; `event` = paused / paused_hold:…; rolls at 50 MB). The read is every second
for a trade's first 30 s, then every 2 s. Purpose: find a warning sign before a pause (paper run 2026-11-15/16: 35 of 101
buys paused, 20 within 11 s, none came back; 51 of 58 winners sold within 20 s). Not analysed yet.

**Instant take-profit (2026-11-16, user's request)**: a held coin (stream chart, not paused / closing) is re-evaluated on
EVERY trade from the trade socket, not only on the 0.5 s poll: `_on_stream_trade` (socket thread) → `_wake_trade` →
`_idle` (the wait between two polls) re-reads the stream candles (local) and runs `_evaluate` (≤ ~30/s; `m["instant_evals"]`).
A take-profit fired this way says "(instant: on a trade)" in its reason, so its refusals / fills can be compared with the
polled ones. Same rules, only checked sooner (also gar adds while holding). The sale still takes ~0.45 s to land.

**Paper exit of a coin with no price route (2026-11-16)**: a graduated / off-curve coin Jupiter gives no quote for could
not be paper-sold ("price unreadable — kept"), so SOB (−96 %) ignored every Exit click and Max hold. `_paper_sell` now
books it at its last known value (`value_sol`; reason "… no price route …") for a manual Exit (always) and for rule exits
without a candle signal (Max hold, stops) when the curve read says graduated / not_on_curve / not_sol_quote. A candle
signal sell and a failed RPC read still keep the position, as before.

**Unsold Coins (2026-11-16, user's request)**: an open Candles trade whose price cannot be read (`_value` gives nothing
or only an old cached quote; `pos["unread_since"]`, also set by a paper sell's "price unreadable — kept") for
`UNREAD_SET_ASIDE_S` 90 s is set aside by the value loop (`_set_aside`): out of Open positions (the next coin comes),
booked in Closed trades at its last known value, and listed on the new dashboard tab **Unsold Coins** (`unsold` in
`/api/candle`, `unsold_view()`, saved in `logs/candle_unsold.json`, last 200) with the reason. PAPER: always. LIVE: only
when the curve read says the coin has no price route (`NO_ROUTE`) — a failed RPC read never drops a real coin; its coins
stay in the wallet (`_live_closed`).

**CallOuts reader paused when unused (2026-11-16, user's request)**: `dashboard.callout_reader_needed()` — the CallOuts
loop (~8 pump requests / s) runs only while the Live Controls source is CallOuts or OpenCopy, or the CallOuts page was
opened in the last 30 s (`_callout_page_at`); else it sleeps (log "CALLOUTS reader paused", cached rows stay). Reason:
with MayhemMode as the source the bot went over pump's ~10 req/s and pump answered HTTP 403 in bursts (Candles' pump_rest
chart reads: 110 of 357 failed). First step of the "only the loops the source needs" idea.

**Pause after losses in a row (2026-11-16, user's request)**: common to every source, feed and rule on the Candles page.
`loss_pause_n` (2) losing closed trades in a row (`_note_result`, called at every whole close, paper and live; a win
resets `loss_streak`) → `loss_pause_until` = now + `loss_pause_s` (30 s; both on the Candles page next to Max hold, 0 =
off). While it runs: no new trade (`_route` skip `LOSS_PAUSE`, paper lot 1 too; manual Entry excepted) and, when flat,
`_pick` drops the watched coin and picks nothing — so the first pick afterwards is the source's newest coin. The header
pill shows "pause after losses · Ns". A source that buys lot 1 itself (Launch / Dayscalp live, OpenCopy live) is not held
back by it; Candles' own adds and sells are never blocked.

**Live buy limits (2026-11-14)**: Candles' live buys (source `candle`) are not under the Live Controls Max concurrent
(trader.buy: only a second buy of the same coin is refused; other open trades and leftover wallet coins don't block it; the wallet / second-buy gate is skipped for `candle`). Each lot's `px` is its REAL fill in chart units (paper: signal close × expected / got tokens; live: `_fill_px_chart` = chart close × fill price / curve price right after the fill) — GHOSTY's L1 filled 4× above its signal candle. The fast profit reading is scaled by `pos["impact"]` = real curve value / chart value from the value loop (selling a thin curve gets less than the chart shows). For the other sources a
coin pump paused (`mayhem_state_of`, or `CandleMomo.is_paused` / `paused_mints`) holds no Max concurrent slot.

**2026-11-15**: `_buy_live` still counted Candles' open trades against Max concurrent (2): FOMO + die (−96 %, Max hold 0 =
never sold) refused 707 Candles buys with `already_holding`; now only a second buy of the same coin is refused there too.
Candles Results show "Net PnL (closed)", "Open trades now" and "Net incl. open". Not built (asked the user): a rule for
dead held coins when Max hold is off.

**Candles buys: Lightning / Local only (2026-11-15, user's request)**: Candles page switch "Buy only via Lightning /
Local" (`buy_jupiter`, default false = on). `tx_route.jupiter_buy_off(side, reason)`: a Candles buy (`candle`,
`candle_add`) never goes to Jupiter; when Jupiter was the only route left, `run_swap` returns `no_route: Jupiter buys are
off …` and Candles drops the coin (`unusable`) and takes the next. Sells keep Jupiter as the last fallback. Paper drops a
`not_sol_quote` coin the same way. Reason: 30 of 39 buys that day were pump coins priced in another coin (USDC …) that
Lightning refuses ("Pool account not found") — Jupiter took ~4.5 s, opened extra accounts, and FOMO / J*B were among them.
This supersedes "non-SOL-quoted coins route Lightning first, Jupiter fallback" for buys unless the switch is turned off.

**Paid RPC picker (2026-11-15, user's request)**: Settings page card "Paid RPC" — dropdown of the paid RPCs (host only),
Add RPC field, Remove button (`/api/rpc` GET / POST `select` | `add` | `remove`; `rpc_pool.settings_view`, `select_rpc`,
`add_rpc`, `remove_rpc`). "Automatic" (default) = the ordered failover through all paid RPCs as before. One picked =
`paid_urls()` is that one alone, so a failure goes to the public nodes, not to another paid RPC. Pick / added / removed
are saved in `logs/rpc_choice.json` (URLs carry keys: never in Git, never sent to the browser — ids are `rpc_id`);
`config/sniper.yaml` is not rewritten (a removed yaml RPC is only hidden). `all_paid_urls()` keeps every known paid URL out
of the public lists. Takes effect within 10 s, no restart.

**PnL = the wallet's real SOL (2026-11-15, user's request)**: checked against all 68 on-chain transactions of the session
(wallet −0.0044 while the Dashboard said +0.0507 and Candles +0.0076). Fixes: (1) `exec_history._parse_wallet_tx` — only
the traded coin's own token account is a deposit; rent of any other account a route opens (~0.0015 SOL, Jupiter routes)
is part of the BUY / SELL amount. (2) Wallet list keeps 150 transactions (`WALLET_KEEP`, was 50; page still shows 50).
(3) `reconcile_wallet_sells` keeps the ledger's cost when the wallet list shows fewer buys than the ledger counted
(`incomplete`), counts each buy signature once, and never stores a ladder buy's signature as the open's own.
(4) `_chain_cash` uses the ledger close when the listed buys don't cover the coins sold. (5) Dashboard line "Bought and
not sold" (`pnl_unsold_sol`: OPEN rows of the session with no sale and no open trade — dust is still never booked as a
sale). (6) `CandleMomo._sync_wallet_cash` (every 20 s) copies the ledger's wallet figures into Candles' closed LIVE
trades (last 24 h, one ledger sale within 180 s). Known leftover: each restart adds a 0-PnL J*B row to Candles' Closed
trades (dust coin restored, then flagged dust again).

**Graduated / non-SOL-quoted pump coins (2026-11-14/15, user's request)**: Candles trades coins off the pump curve (graduated / PumpSwap) and pump coins whose curve is quoted in another coin (`not_sol_quote`, common among callers' coins).
Paper buys and sells are priced by Jupiter quotes at send and fill_lag_ms later (`_jup_quote_buy` / `_jup_quote_sell`,
pool fee inside the quote) instead of dropping the coin as NOT_TRADABLE; live buys go Lightning → Jupiter
(`tx_route`, off-curve remembered), and a floored (profit) sell of an off-curve coin first checks a Jupiter quote against
the floor, then sells via Lightning / Jupiter. Values use the existing Jupiter fallback in `_value`. Charts come from
pump's candle API (the stream has no trades for these). A pinned coin is not re-added while a trade is open. **Pinned coins (Pinned mints) under pro_hold enter ONLY on the chart's ▲ BUY** (Pro Trader call; lot 1, a new ▲ BUY adds up to Max lots / Total cap) — no first-candle / green-after-red / ◆ BP entries for them; they sell on their own rule: once the whole trade is ≥ **Pinned profit %** (`pinned_min_profit_pct`, default 1.5 %, after fees) it rides the run of greens and sells on the first red (forming candle) while still ≥ it; under it, hold (never a loss sale) until Max hold. Other sources / feeds unchanged.

**Trade source in the Mode column (2026-11-14)**: Candles Open positions / Closed trades show "paper · Launch",
"LIVE · Candles (Mixed: New)" … from `CandleMomo._src_label` (feed origin / support source), stored by `candle_store`
(`src` column on positions and trades; `Store.src_hook` fills it at open, close copies it).

**One feed + sell at once on profit (2026-11-14, user's request, repeated)**: `_pick` → `_pick_feeds` then
`_single_feed()`: for every source / feed, while a trade is open only the held coin(s) are fed; flat, one coin (Coins >1
no longer adds feeds). pro_hold sells AT ONCE when the whole trade (all lots, after ~2 % fees + network fees) is ≥
`green_target()` — read from the chart price on every 0.5 s poll via each lot's buy price (`_fast_upct`, falls back to
the value loop's fresh `upct`), retried every 1 s; no red-candle wait and no `_in_profit` RPC re-check (the break-even
floor in the sell stays). The forming-red / candle-close take-profit below is now only a backstop.

**Source Sequence (2026-11-14, user's request)**: Candles page button (`source_seq`, default off). On: `_seq_loop` steps
through `SEQ_STEPS` MayhemMode → Candles · Mayhem board → Candles · Mixed → (Dayscalp / CallOuts / OpenCopy removed 2026-11-14, Launch removed 2026-11-16) →
again. Source steps switch the Live Controls source through the dashboard config handler (`_seq_apply_source`, same as
the Settings page) with AutoTrade-Candles on (`update`, no wipe, Live/Paper untouched); board steps set `seq_board`
(`support_source()` = "", `follow()` = the board) while MayhemMode stays the source and only offers. A step waits up to
`SEQ_STEP_S` 60 s for a Candles trade; an opened trade is waited for until it closes (sell / Max hold), then next step
at once. Never switches while a Candles trade is open / in flight. Off: the current source stays.

**OpenCopy + AutoTrade-Candles, LIVE: OpenCopy buys first, Candles is the only exit (2026-11-16, user's request)**:
`CandleMomo.source_first()` (opencopy + Candles LIVE). A coin reaches Candles only after OpenCopy's own Auto Trade bought,
pinned and holds it (lot 1; OpenHolds buys instead of offering: `pro_hold_owns_entries("opencopy")` is False, whatever
the rule; `feeds_only("opencopy")` is False in LIVE, so no offers / `openhold_recent_coins` feed). `_support_sync` takes the
held coin over; Candles adds lots and sells by its rule and never opens lot 1 itself (`SUPPORT_NO_ENTRY`, manual Entry
excepted). **Exit: Candles' rule alone** — `source_sell_ok` returns False for these trades in profit or loss, so OpenHolds'
exits (caller sold, FAST PACE, stops, time stop) never sell; pump-paused, a manual Sell and Candles' sells still go
through. Several coins together as before (`support_source() == "opencopy"`). AutoTrade-Candles off = normal OpenCopy
(buy, sell, caller_sold). **In PAPER nothing changed**: OpenCopy stays feed-only (offers, Candles paper-buys), so a paper
test never starts live OpenCopy buys. This replaces the OpenCopy part of the feed-only paragraph below for LIVE.

**AutoTrade-Candles feed-only sources (2026-11-14, user's request)**: with AutoTrade-Candles on, CallOuts / OpenCopy /
MayhemMode (`FEED_ONLY_SOURCES`, `feeds_only()`) do not buy, pin or hold: OpenHolds' auto rows (callers' new opens,
Mayhem_Mode opens) and CallOuts' auto buy call `CandleMomo.offer(src, mint)` instead (main.py); Candles feeds the newest
offers (Max mints, pro_hold one; an offer drops after `mixed_idle_s` without a trade or once its trade closes) and buys lot 1
by its own rule (no SUPPORT_NO_ENTRY), Live or Paper as the Candles switch. Manual Buy clicks still buy. CallOuts also feeds directly (2026-11-15): with AutoTrade-Candles on, the 3 newest OPEN pump rows of the CallOuts page (`_callout_rows`) are offered every pick, without waiting for CallOuts' own buy trigger. OpenCopy likewise (2026-11-15): every coin the selected callers opened in the last 15 min that OpenHolds lists (`openhold_recent_coins`, stateless; pump mints only — start or end with "pump") is offered at once, and **OpenCopy alone may feed and trade several coins together** (`OPENCOPY_MAX_FEEDS` = 5; `_single_feed` / `_one_feed` exempt it). Every other source stays one coin at a time. OpenCopy feeds only coins opened after AutoTrade-Candles was ticked (`support_since`, set in `set_support`; 0 → the bot's start). **Live buys on the feed-only sources no longer need Auto Trade** (Candles' Live switch is the gate; Launch / Dayscalp still need it). A pump coin whose curve is quoted in another coin (USDC …) is routed **Lightning first, Jupiter fallback** (`tx_route`, was Jupiter only; not yet seen landing — unverified that PumpPortal can buy them). Off: sources
trade by their own rules. Dayscalp / Launch keep buying lot 1 themselves (Live, non-pro_hold).

**AutoTrade-Candles in Paper (2026-11-14, user's request)**: the Candles Live/Paper button works with AutoTrade-Candles
on (turning AutoTrade-Candles on still sets Live). In PAPER (`paper_support()`): Candles owns entries for every source
(`pro_hold_owns_entries` is true) — Dayscalp only feeds its scan token, MayhemMode's grab and auto-open only watch; the
source's lot 1 is played as a paper buy at once (`_paper_lot1`, sig `mirror`, rules other than pro_hold; pro_hold buys
on its signals, Auto Trade not needed); live source trades are not taken over (`_support_sync` returns, `_candle_support`
False, `supports()` False). OpenCopy / CallOuts / Launch still trade live by their own Auto Trade. Live existing support
trades keep being managed live.

**pro_hold extra entries (2026-11-14, user's request)**: besides ◆ BP, pro_hold also buys (a) a NEW coin (board age
≤ 60 s, `PRO_FIRST_MAX_AGE_S`) as `pro_hold_first_at` says: "now" = at once on arrival (0.00%, any coin it is given, skips FAR_BELOW_PEAK too), "gar" = buy every green after a red (forming candle, once per candle, `_gar`): flat and under the coin's high, or holding in a loss (adds up to Total cap), never in profit; it always starts with a buy at first sight (like "now": any age or history) and its signals skip SOL_OUTFLOW, Min reserve, FAR_BELOW_PEAK and the cooldown (sig `gar`) — only Total cap stops it; "flat" = only while the chart shows no candle yet (one reading moved < `FLAT_PCT` 0.05 %; 2+ candles = no first buy), "start" (default) = as soon as its chart STARTS (: the feed holds ≤ 2 candles, no move yet — `PRO_FIRST_START_CANDLES`; a coin first seen with more history waits for a green start), or ("green") the moment its first green STARTS (the forming candle trades above its open = last close; checked every 0.5 s poll, not at the candle close; a red waits while ≤ 60 s) (`pro_hold_first`, sig `first`: skips the SOL_OUTFLOW history check
and Min reserve; waits for the Mayhem check), and (b) the chart's green ▲ BUY (Pro Trader call, `pro_hold_pro_buy`).
Switches on the Candles page ("pro_hold also buys"). Tests on unseen coins with pro_hold exits (15 %): BP 75 % won,
median +21.6 %; first candle (3 s in) 58 %, +7.6 %; ▲ BUY 47 %, −0.6 % (−1.9 % w/o top 10 %) — data are Mayhem coins,
pauses not modelled. All sources: Mayhem board / Mixed know the coin age from the board; with AutoTrade-Candles,
Dayscalp's scan tokens carry `age` (LAST_CANDLE_PICKS) and MayhemMode's young opens their open age, so their feeds get
the first-candle buy too; OpenCopy / CallOuts / Launch buy lot 1 themselves (that is their first-candle buy) and
pro_hold adds on ◆ BP / ▲ BUY.

**pro_hold "buy green after red – low below" (2026-11-15, user's request)**: new entry in the pro_hold first-buy
dropdown (`pro_hold_first_at` = `gar_low`). Lot 1 at the start like "gar"; flat re-entries as "gar". While holding, a
green after a red adds a lot only when that red's low AND the green's open are not higher than the last lot's low
(`_lot_low`: lot 1 = the low of the candle it was bought in, `lot_t`; lots 2+ = their own min(red low, green open),
`low_ref`, both stored on the lot) — each lot sits below the one before; no trade-in-loss reading needed. Max lots /
Total cap still limit it. "gar" and every other choice are unchanged. Fixed the same day (SXSN): lot 1 was bought on pump_rest
(2.157e-06) and the chart then ran on the stream (2.5e-08, other units), so every candle looked below lot 1 and lot 2
was bought above it — a lot from another feed is now compared by this chart's candle at its fill time
(`_lot_low(…, f.using)`), and "below" is strictly lower. Chart lot markers sit on the candle the order was SENT in (`_mark_ts`, `lot_t`; fill
> 2 s later keeps the fill time) — drawn at the fill ~0.5 s later, L3 / L4 looked like the 2nd green after the red.

**pro_hold "buy only on the ▲ BUY signal" (2026-11-16, user's request)**: first-buy dropdown `pro_hold_first_at` =
`signal` (`sig_only` in `_pro_evaluate`): no first-candle, green-after-red or ◆ BP buy — a lot is bought only on the
chart's ▲ BUY (Pro Trader call, read at each closed candle; reason "▲ BUY signal — …"), every new ▲ BUY adds a lot up to
Max lots / Total cap, and it sells at `green_target()` like every pro_hold trade (not the pinned-coin rule). These buys skip the
SOL_OUTFLOW, FAR_BELOW_PEAK, Min reserve and cooldown checks (sig `first` + `now_buy` + `gar`; Doggles' first two ▲ BUY
tags were refused by SOL_OUTFLOW) — Skip Mayhem coins, Max lots and Total cap still apply. On a coin fed by pump_rest
(no stream trades) candles arrive 1–4 s late, so the lot lands that much after the tag: not fixable in the bot. The Pro Trader read needs 25 candles, so trades are rare on young coins. A ▲ BUY on a candle that arrived in a batch
(pump_rest delivers several at once; only the newest was read — tags at 02:35:10 / 02:35:14 on a pinned coin never
bought) still buys when it is ≤ 5 s before the newest candle (`_late_buy`, also for pinned coins; reason "… arrived late").

**pro_hold "buy only on ◆ BP BUY – each lot 25% lower" (2026-11-16, user's request)**: first-buy dropdown
`pro_hold_first_at` = `bp` (`bp_only` in `_pro_evaluate`): no first-candle, green-after-red or ▲ BUY buy (the ▲ BUY
checkbox is ignored). Lot 1 on the first ◆ BP BUY (Botpredict's call at a closed candle); while holding, a ◆ BP BUY
buys only when its candle closed ≥ `BP_LOWER_PCT` 25 % below the candle of the lot before (`_lot_close`, same feed-unit
handling as `_lot_low`) — not once per signal run; up to Max lots / Total cap; sells at `green_target()`. Like `signal`,
these buys skip SOL_OUTFLOW / FAR_BELOW_PEAK / Min reserve / cooldown and catch a signal on a late candle (`_late_buy`).
Fixed the same day (WARM / DICE bought twice): for `bp` and `signal`, no lot-1 signal while a buy of the coin is in
flight (a second ◆ BP BUY 1 s later was queued and bought as lot 2 with no 25 % check) and, with **Reuse same coin off**,
no new trade on a coin Candles already traded (it was re-bought 1 s after its profit sale; these buys skip the cooldown
and the feed is only dropped at the next pick). Why the chart shows ◆ BP tags in a row: the tags are a REPLAY of Botpredict's own plan (buy, exit at +40 % / −8 % / 60 s,
buy again the next candle while the chance is still ≥ 21 %) — on a crashed coin lying at its low the chance stays high
and each pretend trade is stopped out within a candle or two.

**Candles avoid_mayhem (2026-11-14, user's request)**: Candles page "Skip Mayhem coins" (default on): no new
Candles trade on a Mayhem coin (`MAYHEM_COIN` in `_entry_filters`; board `ms` or pump's mayhem-state, checked once per
coin `_check_mayhem`); Mixed skips Mayhem rows. Reason: pump pauses Mayhem coins and a paused coin can't sell —
pro_hold 18:06–23:57 on 2026-11-13: take-profit 32 trades +0.131 SOL, coin paused 27 trades −0.174, max hold 10 −0.070.
The Mayhem board feed and the MayhemMode source are exempt (all Mayhem coins by choice, `_avoid_mayhem_for`). Trade stream: Candles' coins go first in the
220-coin subscription list (`_HEAD_MINTS`); stream candles use each trade's own price (`trade_px`). Graduated
(PumpSwap) coins still get no stream trades (pump_rest only) — not solved.

**Pro Trader (2026-11-13)**: `src/signal/pro_trader.py` reads the pinned coin's 1s candles (EMA 9/21, VWAP, RSI,
MACD, volume, 15 s BUY/SELL flow) → call BUY / SELL / HOLD / WAIT / AVOID with entry, target, stop, checklist and a
replay of the rules on the chart. Entry = "VWAP dip with volume" (≥10 % under VWAP, green candle, RSI < 45, last-5
volume ≥ 1.5× the 20 before); exit target +25 %, stop −5 %, 60 s time stop (engine: real value % minus 2 % fees).
Chosen by testing on 43 coins / 10,412 candles: 83 trades, 44 % wins, +2.3 %/trade after fees even 1 candle late;
plain trend-following lost on every setting. Small sample — never promise profit. Mayhem2 strategy `pro_trader`
trades it (live / dry run); its paper twin always runs in "Strategies side by side". `/api/candles` returns the read
as `pro`; the Mayhem2 chart draws EMA/VWAP lines, volume, an RSI pane, target/stop zones, replay tags and the
"Pro Trader desk" panel. **Candles** has the same: rule `pro` (Candles page Rule select) trades the Pro Trader call
(BUY when flat; SELL at target / stop / time stop, not held back by Sell-only-in-profit; no ladder);
`/api/candles?ctx=candle` follows the Candles trade; the Candles chart draws the same lines, RSI pane, desk and zones.

**Chart-strategy exits (2026-11-14)**: after a BUY call the price usually dips first (bottom ~3rd–4th candle) and
then rises over 20–30 candles, so the targets were raised to let it run: **Pro Trader +40 % / −5 % / 120 s**,
**Botpredict +40 % / −8 % / 60 s** (model still predicts +25 % first: `PRED_PCT`). On 76 fresh coins this beat the
old +25 % exits on training coins, fresh coins and late entries (bp +1.2 / +5.6 / +2.8 %/trade; pro +1.1 / +1.8 /
+1.1). Buying a deeper dip after the call (limit −3…−12 %) did worse.

**Candles rule `pro_hold` (2026-11-14, user's request)**: buys on **Botpredict's BUY** (◆ BP; user's choice after a
test with sell-in-profit +10 % / Max hold 300 s on 76 unseen coins: Botpredict trigger +5.0 %/trade, 84 % won, late
+4.4 %; Pro Trader setup −0.7 %; either +2.0 %). Earlier it bought on the chart's Pro Trader BUY; sell only once the whole
trade is in profit after fees (`green_target()`: Min profit, or Fast Pace margin); **SELL signal (2026-11-13, user's
request)**: once the trade is ≥ that target the value loop only arms it (`pro_armed`, `pro_peak`) and the chart makes a
SELL signal on the first red 1s candle while still ≥ target (`_pro_hold_take`, fresh value ≤ 3 s, re-checked by
`_in_profit` before the sell; below target no SELL ever) — tested on 76 unseen coins at 15 %: median +21.6 % vs +20.1 %
selling at once, late entry +14.4 % vs +12.8 %; since 2026-11-14 the take-profit also fires on the candle still FORMING once it trades below its open (`take_t`, once per candle), not only at the red candle's close; Candles' live buys / sells (reason `candle*`) skip the separate simulateTransaction round trip before sending (`_send_keep_fee(presim=False)`; the RPC preflight still checks; a failing tx can occasionally pay its fee); Candles' pump sells use 95 % slippage (`tx_route.sell_slippage_bps`) and paper never refuses a sell for slippage, while pro_hold's profit sell always carries the break-even floor (`_floored`), so it goes through but never at a loss; Candles' first sell try skips the ~0.6 s pre-sell wallet read (`trader._fast_sell_at`, a retry within 10 s reads it); in a loss hold until Max hold, then sell; no stop, no red-candle ladder. **Every new BUY signal buys again** (Max position; limited by **Max lots** and Total cap — Max lots was ignored before 2026-11-14, `LADDER_MAX`) into
the open trade up to Total cap (`_fit_cap`); a signal that stays on for several candles buys once (`f.pro_was_buy`).
With AutoTrade-Candles on, **pro_hold buys lot 1 itself** (user's choice 2026-11-14): Dayscalp only picks the first
scan token and feeds it (`dayscalp._candle_rule() == "pro_hold"` → no Dayscalp buy); Candles buys on the chart BUY
(live, Auto Trade must be on, else `AUTO_TRADE_OFF`). Other rules keep `SUPPORT_NO_ENTRY` (the source buys lot 1).
MayhemMode's young-open grab still buys through MayhemMode.
Under pro_hold Candles watches **one coin at a time** (user's choice 2026-11-14, `PRO_HOLD_WATCH = 1`): Dayscalp's
first scan token; while a trade is open no new coin is fed; once it completes the next scan token (Candles' traded
coins are skipped). Its signals are rare (Botpredict's top 2 % moments), so expect quiet stretches.
This holds for every AutoTrade-Candles source (`_one_feed`) and, since 2026-11-14, for the Mayhem board feed too (no new pick while a trade is open): one feed = the coin in trade (oldest; a paused coin
does not count), else the source's next candidate. With MayhemMode as the source, pro_hold also owns entries
(`pro_hold_owns_entries("mayhem")`): MayhemMode's auto-open does not buy and the young-open grab only feeds. Backtest on 76 fresh coins: 45–50 % wins but −0.6 … −1.2 %
per trade (held losers lose more than winners make); rule `pro` did +1.8 % on the same coins. User chose to have it.

**Botpredict (2026-11-13)**: `src/signal/botpredict.py`, Mayhem2 strategy `botpredict` — the bot's own learned
model (logistic, 22 chart features, weights embedded in `MODEL`) for "price hits +25 % before −5 % within 60 s";
buys only its top 2 % moments; exits +25 % / **−8 %** / 60 s (own plan in `_pro_exit(…, name)`; pro_trader keeps −5 %).
**Stop widened to −8 % at the user's request (2026-11-14)** after a test on 76 fresh unseen coins showed every wider
stop did worse (−5 % +4.3 %/trade, −8 % +3.5 %, −10 % +2.4 %, close-based −2.6 %); weights refit for −8 % on 171 coins
(`thr` ≈ 21 %, normal 5.7 %). Earlier −5 % history: Trained on 43 coins, tested on 52 later unseen coins: +1.3 %/trade (24 trades), +3.6 % entering
1 candle late; final fit on all 95 coins. Pro Trader's dip setup LOST on those unseen coins (−1.7 %/trade).
Chart: gold "◆ BP chance" strip, ◆ BP replay tags, Botpredict row in the desk. Retrain = scripts in the session
scratchpad (not in the repo): features in botpredict.py, label = target-before-stop in 60 s.

**Mayhem2**: strategy `inv_ladder` added (Mayhem_Mode SELL = red buys, lots on reds 1/5/9, BUY = green sells
all, always). **No circuit breaker** for Mayhem2 or Candles (their losses don't count toward it).

**Other changes in the last sessions**: MayhemMode, Dayscalp and Launch buys on the pump curve use the local
pump build (exactly Max position SOL; Lightning once paid 0.005481 for a 0.005 buy); the chart's L1 marker of a
one-lot trade sits at the real entry price; Clear session empties `logs/run.out` instead of deleting it (and
keeps `bot.stop` / `run_forever.lock`); `scripts/bot_lib.sh open_trades` reads `logs/open_mints.json` first;
OpenHolds/CallOuts clicks and Decoded Tokens rows work with Auto Trade off; Decoded Tokens / Launch take
only pump coins (mint starts or ends with "pump"); Live Trades card shows the whole Candles trade (all lots);
non-SOL-quoted coins are valued on their own curve × the quote coin's SOL rate.

**Dashboard PnL (2026-11-13)**: Daily / 30 days / total cards = closed trades after fees from the ledger (same
rows as the win rate: the wallet's cash per sale, `_chain_cash`, else the ledger close); a win = net SOL after
fees > 0. Dayscalp never buys a coin the wallet already holds (an "unconfirmed" buy had landed → CS bought twice). "Wallet vs invested" = wallet SOL + value of every coin
still in the wallet − invested (its own figure). The wallet reconcile (`reconcile_wallet_sells`) counts every
wallet BUY of a trade (ladders), trims a buy only when it is ~one token-account rent over Max position, and
closes a ledger trade the wallet fully sold when the bot stopped before booking it.

**Facts that matter** (measured): Mayhem coins usually crash and get paused within seconds to ~1 min (89 %
pause); no strategy was profitable on them at the bot's ~3 s reaction (backtests) — never promise profit.
pump frontend API 429s above ~10 req/s. Pump error 6042 = price moved past the slippage guard (buy refused,
no cost). A paused coin cannot be sold on its curve.

**Not built (proposed, waiting for the user)**: run only the background loops the selected source needs +
per-page Stop buttons; ticking AutoTrade-Candles also turning Auto Trade ON.

## Working style

- Investigate with the log (`logs/run.out`, `logs/candle_audit.jsonl`, `logs/candle_momo.sqlite`) before
  changing code; explain the cause with times and numbers.
- After code changes: tests → rebuild `deploy/caller_stream_update.tar.gz`
  (`tar czf deploy/caller_stream_update.tar.gz -T deploy/caller_stream_files.txt` — the list is in the repo since
  2026-11-16; it was rebuilt from the 2026-11-12 bundle after a reboot wiped the temp copy) → safe restart →
  confirm no `Traceback` in `logs/run.out`.
- Commit with the user's name; push to `origin main` only when the user asks.
