# go-feed

A synthetic market-feed simulator. It runs a random-walk price for each of 30 made-up US-equity
symbols, drives an order book per symbol off that price, and streams the book as ITCH 5.0 messages
(JSON or binary) over a WebSocket. Every fill is written to PostgreSQL, and a small REST API serves
the trade log, candles and current book back.

Nothing here comes from a real market. Every number is computed in this process from a
pseudo-random generator (`go-feed/internal/engine/random.go`). The module has two direct
dependencies, `gorilla/websocket` and `jackc/pgx/v5` (`go-feed/go.mod`).

**How to read this file.** Every behavioural statement cites the code that does it as
`path:line`. All paths are relative to this repository's root. Line numbers are as of the commit
that last edited this README. If a statement here and the code disagree, the code is right and
this file has a bug.

---

## Where to connect

| | Local (`./feedsim`, default port) | Hosted |
|---|---|---|
| WebSocket | `ws://localhost:8100/feed` | `wss://feed-sim.v3m.xyz/feed` |
| REST | `http://localhost:8100/api/` | `https://feed-sim.v3m.xyz/api/` |
| Health | `http://localhost:8100/health` | `https://feed-sim.v3m.xyz/health` |

The server mounts `/feed`, `/health` and the `/api/...` routes on one `http.ServeMux`
(`go-feed/cmd/feedsim/main.go:129-139`, `go-feed/internal/api/api.go:56-65`). It listens on
`FEED_HOST:FEED_PORT`, default `0.0.0.0:8100` (`go-feed/internal/config/config.go:53-54`).

There is no authentication on any route. Every WebSocket origin is accepted
(`go-feed/internal/session/handler.go:23`). Every HTTP response carries
`Access-Control-Allow-Origin: *` (`go-feed/cmd/feedsim/main.go:257-268`).

**The hosted instance is not necessarily this code.** It is deployed by hand, and nothing in this
repository says which commit it runs. When checked on 2026-12-02, its `/health` answered without
the `dbSizeBytes`/`dbPctOf2GB` fields this tree returns, and `/api/history/meta` was a 404. So it
was running an older build. Features described below may be missing there: the session date, the
book request, and the history endpoints. Run your own instance (see [Running it](#running-it)) to
get the behaviour this file describes.

---

## WebSocket feed (`/feed`)

### Connect and subscribe

```javascript
const ws = new WebSocket("ws://localhost:8100/feed");
ws.onopen = () => ws.send(JSON.stringify({action: "subscribe", symbols: ["NEXO"]}));
ws.onmessage = (e) => console.log(JSON.parse(e.data));
```

```python
import asyncio, json, websockets   # pip install websockets

async def main():
    async with websockets.connect("ws://localhost:8100/feed") as ws:
        await ws.send(json.dumps({"action": "subscribe", "symbols": ["NEXO"]}))
        async for msg in ws:
            print(json.loads(msg))

asyncio.run(main())
```

### Control messages

Each control message is one JSON text frame of at most 4096 bytes
(`go-feed/internal/session/handler.go:17,54`). The four actions are handled in
`go-feed/internal/session/handler.go:81-135`:

```jsonc
{"action": "subscribe",   "symbols": ["NEXO", "VALT"]}  // add symbols to your subscription
{"action": "subscribe",   "symbols": ["*"]}              // every symbol
{"action": "unsubscribe", "symbols": ["NEXO"]}           // remove symbols
{"action": "format",      "format": "binary"}            // or "json" (the default)
{"action": "book",        "symbols": ["NEXO"]}           // every resting order, now (see Book snapshot)
{"action": "book",        "symbols": ["*"]}              // ... for every symbol you are subscribed to
```

- **Unknown tickers are skipped without an error** (`go-feed/internal/session/manager.go:158-168`).
  A subscribe whose tickers are all unknown does nothing and sends nothing
  (`go-feed/internal/session/handler.go:87-93`).
- **Each subscribe sends** a session start, then one `stock_directory` per symbol named in that
  subscribe. Only after that is the subscription live
  (`go-feed/internal/session/manager.go:251-265`).
- **`unsubscribe` cannot narrow a `"*"` subscription.** `"*"` sets an all-symbols flag, and
  `unsubscribe` only removes entries from the per-symbol set
  (`go-feed/internal/session/client.go:81-105`).
- **Bad input is ignored.** An unparseable message, an unknown action and an unknown format are
  logged and dropped (`go-feed/internal/session/handler.go:70-74,128-133`).
- **Ping and timeout.** The server pings every 30 s and drops a connection that sends no pong
  for 60 s. Only a pong extends the deadline; control messages do not
  (`go-feed/internal/session/handler.go:15-16,55-59,204-208`).

### Framing

Every ITCH message is its own WebSocket frame (`go-feed/internal/session/manager.go:341-345`):

- **JSON** (the default, `go-feed/internal/session/client.go:49`): one JSON object per text frame.
- **Binary**: one message per binary frame. The frame is a 2-byte big-endian length followed by
  the ITCH 5.0 message body (`go-feed/internal/itch/binary.go:45-49`).

In both formats:

- Prices are 4-decimal fixed point. Binary carries a `uint32` (multiply by `0.0001`). JSON carries
  a string such as `"125.5000"` (`go-feed/internal/itch/messages.go:139-141`,
  `go-feed/internal/itch/json.go:156-158`).
- Timestamps are nanoseconds since midnight UTC. Binary uses 6 big-endian bytes
  (`go-feed/internal/itch/binary.go:52-61`).

A batch is encoded once per format and the same bytes go to every client using that format
(`go-feed/internal/session/manager.go:170-188`).

### Message types

The JSON field names are those in `go-feed/internal/itch/json.go:21-154`. Every message has
`type`, `timestamp` and `stockLocate`.

| JSON `type` | ITCH | Other fields | Emitted when |
|---|---|---|---|
| `system_event` | `S` | `eventCode`; plus `date`, `tz` on a session start | Session start `O`, on subscribe, on format switch and at midnight (below). Also `Q` for BLITZ bursts (below) |
| `stock_directory` | `R` | `stock`, `marketCategory`, `financialStatus`, `roundLotSize`, `roundLotsOnly` | Once per subscribed symbol, on each subscribe (`go-feed/internal/session/handler.go:138-177`) |
| `add_order` | `A` | `stock`, `orderRef`, `side`, `shares`, `price` | An order joins the book without an MPID |
| `add_order_mpid` | `F` | as `add_order`, plus `mpid` | An order joins the book with an MPID (`go-feed/internal/orderbook/simulator.go:448-462`) |
| `order_executed` | `E` | `orderRef`, `shares`, `matchNumber` | A resting order is filled. This is the only message a fill produces (`go-feed/internal/orderbook/simulator.go:375-410`) |
| `order_cancel` | `X` | `orderRef`, `shares` (cancelled) | Part of an order is cancelled |
| `order_delete` | `D` | `orderRef` | An order leaves the book (cancel, level trim, age-out, regime pull) |
| `order_replace` | `U` | `origOrderRef`, `orderRef`, `shares`, `price` | An order is re-priced or re-sized under a new ref |
| `book_snapshot` | `G` (extension) | `stock`, `orders` | Only in answer to a `book` request (below) |

The binary encoder writes the full ITCH stock-directory body. JSON carries only the fields listed
above (`go-feed/internal/itch/binary.go:75-90`, `go-feed/internal/itch/json.go:38-48`).

**Defined but never sent.** `stock_trading_action` (`H`) and `trade` (`P`) have encoders
(`go-feed/internal/itch/json.go:50-57,122-133`), but nothing in the server creates either
message. There are no halts. Every order is displayed, so every fill is an `E`
(`go-feed/internal/orderbook/simulator.go:378-383`).

**The BLITZ burst marker.** While BLITZ is in its burst phase and its intensity is above 0.9, each
BLITZ step is followed by a `system_event` with `eventCode` `"Q"` and BLITZ's `stockLocate`
(`go-feed/cmd/feedsim/main.go:242-250`). It goes only to clients subscribed to BLITZ, and it can
repeat many times in a row. Treat it as a load marker, not as ITCH's once-a-day "start of market".

### Timestamps

Each message's timestamp comes from one server-wide clock under one lock, and each message is
enqueued in stamp order (`go-feed/internal/session/manager.go:196-230`,
`go-feed/internal/itch/clock.go:69-95`):

- **Within one session date, timestamps on a connection never decrease.**
- **Every message gets a fresh, strictly greater timestamp,** except that the executions of one
  aggressive order share one timestamp (`go-feed/internal/itch/clock.go:74-77`).
- **The timestamp is wall-clock time** when the message is stamped, not a simulated clock
  (`go-feed/internal/itch/clock.go:40,101-105`).

#### Session date (extension to ITCH JSON)

A `timestamp` is a time of day. The **session start** message says which day it is. It is a
market-wide `system_event` with `eventCode` `"O"` and `stockLocate` `0`, plus two fields that
standard ITCH does not have (`go-feed/internal/itch/messages.go:107-114`,
`go-feed/internal/itch/json.go:30-35`):

```json
{"type":"system_event","eventCode":"O","stockLocate":0,"timestamp":13287284657891,"date":"2026-12-02","tz":"UTC"}
```

- **`date` and `tz`.** `date` is `YYYY-MM-DD`: the day whose midnight every following `timestamp`
  counts from. `tz` is always `UTC`. The server derives both `date` and `timestamp` from one clock
  reading (`go-feed/internal/itch/clock.go:101-120`).
- **On subscribe**, it is the first message, before the `stock_directory` burst and before any
  market data (`go-feed/internal/session/manager.go:251-265`).
- **At midnight**, a new one goes to every client with any subscription, before that client's
  first message of the new day. `timestamp` then restarts near zero
  (`go-feed/internal/session/manager.go:216-229,328-337`).
- **On a format switch** by a subscribed client, a fresh one is sent in the new format
  (`go-feed/internal/session/manager.go:270-277`).
- **Binary clients** receive it as the plain 12-byte ITCH system event `O`, without the date
  (`go-feed/internal/itch/binary.go:63-73`).
- **It is never silently dropped.** If it cannot be queued because your send buffer is full, the
  server closes the connection with code 1013 and a reason. Reconnect and resubscribe
  (`go-feed/internal/session/manager.go:347-396`).

#### Book snapshot (extension to ITCH)

`/api/book/{ticker}` is aggregated depth (L2) and is not tied to any point in the stream. So a
client that joins mid-session cannot build an order-by-order (L3) book from it: later executions,
cancels and replaces name orders it never saw. Instead, ask the feed itself:

```json
{"action":"book","symbols":["NEXO"]}
```

The feed answers on the same connection and in your format. It sends one `book_snapshot` for each
requested symbol you are subscribed to (`go-feed/internal/session/manager.go:92-132`):

```json
{"type":"book_snapshot","timestamp":34200000000123,"stockLocate":1,"stock":"NEXO",
 "orders":[{"orderRef":11,"side":"B","shares":300,"price":"125.5000"},
           {"orderRef":12,"side":"S","shares":100,"price":"125.5100"}]}
```

- **`orders`** is every order resting on the book: bids best price first, then asks best price
  first, each price level oldest first (`go-feed/internal/orderbook/book.go:225`). An empty book
  is `[]`.
- **It is stamped at its point in your stream.** It is the book after every message for that
  symbol that reached you before it, and before every one after it. It is taken under the same
  lock that ties each book change to its broadcast
  (`go-feed/internal/session/manager.go:76-90,116-132`).
  - **To rebuild:** replace your book for `stockLocate` with `orders`, discard that symbol's
    earlier messages, and apply everything after.
- **On demand only.** Subscribing does not send one.
  - `"*"` means every symbol you are subscribed to.
  - A symbol you are not subscribed to is skipped, because its live messages would never reach
    you (`go-feed/internal/session/handler.go:102-118`).
- **It is never silently dropped.** If your send buffer cannot take it, the server closes the
  connection with code 1013 and a reason. That beats leaving you to apply live messages to orders
  you were never sent.
  - Live messages *after* it are ordinary frames, and are dropped when your buffer is full. That
    leaves a rebuilt book wrong; request the book again to recover.
- **Binary:** type `G`, which ITCH 5.0 does not use.
  - Header: `Type(1) StockLocate(2) TrackingNum(2) Timestamp(6) Stock(8) OrderCount(2)`.
  - Then, per order: `OrderRef(8) Side(1) Shares(4) Price(4)`
    (`go-feed/internal/itch/binary.go:240`).
  - The `decoder` tool prints it.

### Slow clients

Each client has a send buffer of `SEND_BUFFER` frames, default 4096
(`go-feed/internal/config/config.go:65`, `go-feed/internal/session/client.go:51`). When it is
full:

- **Ordinary frames are dropped** and counted (`go-feed/internal/session/client.go:138-151`).
- **A session start or a book snapshot** that cannot be queued closes the connection instead
  (above).

---

## What the simulator does

### Symbols

There are 30 hard-coded symbols, with locate codes 1-30 (`go-feed/internal/symbol/symbol.go:30-78`).
Each symbol has:

- a sector label
- a base price
- a tick size of `0.01`
- a volatility multiplier

| Sector label | Symbols | Volatility multiplier |
|--------|---------|------------|
| Tech | NEXO, QBIT, FLUX, SYNK, PULS, CYRA | 1.2 - 1.7 |
| Finance | LEDG, VALT, CRDT, MNTX, FNDX | 0.6 - 0.9 |
| Healthcare | HELX, CURA, GENX, BIOS | 0.5 - 0.7 |
| Energy | VOLT, SOLR, FUSE, WATT | 1.0 - 1.2 |
| Consumer | BRND, LUXE, DLVR, RSTK | 0.7 - 0.9 |
| Industrial | FORG, BLDR, MACH, ALOY | 1.0 - 1.2 |
| Stress | BLITZ | 2.0 |
| ETF | MKTS, GRWT | 0.4 - 0.5 |

The sector label shows in `/api/symbols` and is stored in the `symbols` table. As
[Price model](#price-model) explains, it does not make symbols move together.

### Runners

Each symbol has its own goroutine (`go-feed/cmd/feedsim/main.go:105-112`):

- **The 29 ordinary symbols** step on a 100 ms ticker (`go-feed/internal/config/config.go:83`,
  `go-feed/cmd/feedsim/main.go:164-197`). Each step:
  1. advances the price once;
  2. runs 1-3 book actions, the count being `1 + (resting orders mod 3)`
     (`go-feed/cmd/feedsim/main.go:180-186`);
  3. then runs the behaviour regimes.
- **BLITZ** steps on a variable interval set by its stress controller
  (`go-feed/cmd/feedsim/main.go:200-254`, see [BLITZ](#blitz)).

The book change and its broadcast happen as one step under the symbol's lock
(`go-feed/cmd/feedsim/main.go:188-194`, `go-feed/internal/session/manager.go:76-90`).

### Price model

Each step multiplies the price by `exp(vol * z)` and rounds the result to the tick
(`go-feed/internal/engine/market.go:58-89`):

```
vol = 0.02 / sqrt(86400) * volatilityMultiplier      (market.go:70)
z   = 0.6 * sectorShock + 0.4 * idiosyncraticShock    (market.go:73-75; both standard normal)
price = round(price * exp(vol * z) / tick) * tick,  floored at one tick   (market.go:82-85)
```

Drift is zero (`go-feed/internal/engine/market.go:13`). The price path is driven by the generator
alone: `Tick` never reads the book, so trades do not move it. The book follows the price, because
new orders are placed around it (below).

What this model does **not** do:

- **There is no cross-symbol (sector) correlation.**
  - Every runner calls `GenerateSectorShocks()` immediately before its own `Tick`
    (`go-feed/cmd/feedsim/main.go:174,177,230,233`).
  - That call redraws every sector's shock (`go-feed/internal/engine/market.go:48-54`).
  - So the "sector" shock a symbol uses is drawn for that symbol's step, and is not shared with
    its sector's other symbols.
  - Two runners can still interleave and occasionally read the same draw. That is a race, not a
    design.
  - The engine would correlate a sector if one shock were drawn per cycle for all symbols. Its
    unit test drives it that way (`go-feed/internal/engine/market_test.go:57-107`), but the server
    does not.
- **It is not calibrated to 2% daily volatility**, although the constant is named that way
  (`go-feed/internal/engine/market.go:11`). Three things make the realised volatility differ:
  - **Step rate.** The per-step scale assumes one step per second (`ticksPerDay = 86400`,
    `go-feed/internal/engine/market.go:14`). Ordinary symbols step every 100 ms, and BLITZ steps
    every 1-50 ms.
  - **Blended shock.** The 0.6/0.4 blend of two independent normals has a standard deviation of
    about 0.72, not 1.
  - **Rounding.** Rounding to the tick discards any step smaller than half a tick, instead of
    accumulating it. Low-priced, low-multiplier symbols are therefore close to frozen. For
    example, BIOS (55.25, multiplier 0.5) has a per-step standard deviation of about $0.0014,
    against a half-tick of $0.005 (about 3.7σ). Its price changes on roughly 0.02% of steps.

### Order book

Each symbol has a price-time priority book (`go-feed/internal/orderbook/book.go`):

- **At most 10 price levels per side** (`go-feed/internal/orderbook/book.go:11`). An insert that
  makes an 11th level trims the farthest level and publishes an `order_delete` for each order on
  it (`go-feed/internal/orderbook/simulator.go:206-231`).
- **At most 12 orders per level.** A level pushed past 12 ages out its oldest eligible order as
  an `order_delete` (`go-feed/internal/orderbook/book.go:23`,
  `go-feed/internal/orderbook/simulator.go:233-262`).
- **On a fresh start**, each side is seeded with 10 levels one tick apart around the base price,
  with 3 orders per level (`go-feed/internal/orderbook/simulator.go:67-118`). Each order is
  100-1000 shares, rounded down to round lots, and 30% carry an MPID.
- **On restart**, the book is loaded from the last snapshot instead
  (`go-feed/cmd/feedsim/main.go:78-91`).

Each book action is picked by weight (`go-feed/internal/orderbook/simulator.go:11-17,122-146`):

| Action | Weight | What it does |
|--------|--------|-------------|
| Add | 30% | One order on a random side, 1-10 ticks from the engine price, 100-1000 shares. 20% carry an MPID (`simulator.go:170-204`) |
| Cancel | 20% | A random resting order. An order of ≥ 200 shares is partly cancelled (`order_cancel`, whole lots, at least one lot left) 35% of the time. Otherwise the order is deleted (`order_delete`) (`simulator.go:264-314`) |
| Replace | 15% | A random order moves -2..+2 ticks and gets a new size of 100-1000 shares, as `order_replace` (`simulator.go:316-373`) |
| Trade | 15% | An aggressor on a random side fills part or all of the **first order at the opposite touch**, 100 shares up to its size (`simulator.go:384-410`) |
| Replenish | 20% | One order 1-5 ticks from the engine price, 200-1000 shares. 25% carry an MPID (`simulator.go:412-446`) |

Rules that apply to these actions:

- **Resting orders never cross the book.** A resting order priced at or through the far touch is
  pulled back to one tick inside it (`go-feed/internal/orderbook/simulator.go:148-168`).
- **Regime orders are exempt.** Random cancels and replaces skip orders owned by a running regime
  (`go-feed/internal/orderbook/simulator.go:281,332`).
- **MPIDs** are drawn from `GSCO, MSCO, JPMS, CITI, BARK, SUSQ, VIRT, CITD`
  (`go-feed/internal/orderbook/simulator.go:32`).

### Behaviour regimes

On top of the random actions, four regimes (`go-feed/internal/orderbook/regimes.go`) produce
order-flow shapes. Each regime starts with a per-step probability
(`go-feed/internal/orderbook/regimes.go:44-49,107-130`). A step is one runner step of one symbol,
so BLITZ, stepping faster, sees regimes more often per second.

At most one iceberg and one large order are active per symbol at a time
(`go-feed/internal/orderbook/regimes.go:112-123`). A rate of `0` turns a regime off, and
`FEED_REGIMES=off` turns all four off (`go-feed/internal/config/config.go:86-88`).

| Regime | Default rate / step | ≈ per ordinary symbol | Wire signature |
|--------|--------------------|---------------------|----------------|
| Sweep | `0.002` | one per 50 s | One aggressor reaches 2, 3 or 4 levels; it aims for those with probability 65/25/10%. It takes every order on each level before the last, and part or all of the front order on the last level. The result is a run of `order_executed` on one side, at ≥ 2 prices, sharing one timestamp, with consecutive match numbers. It skips the side a running iceberg is on, stops short at a level holding a regime order, and it always leaves one more level standing behind the last, so a side is never emptied. If fewer than 2 levels qualify on either side, there is no sweep (`regimes.go:199-266`) |
| Iceberg | `0.001` (start, while none is active) | at most one per 100 s | Two displayed slices of 200-500 shares join the touch, improving it by a tick when the spread allows. They are backed by a hidden reserve of about 4x the level's displayed size. While the level is the touch, an aggressor trades against it on about 60% of steps. Each slice executed away is reloaded with a new `add_order` at the same price in the same batch. It ends in one of three ways: it loses the touch, it reaches 200 steps (both pull the slices), or its reserve runs out, which leaves the last slices resting as ordinary orders (`regimes.go:282-430`) |
| Fleeting | `0.004` | one per 25 s | A burst of 2-6 adds, each 1-3 ticks from the engine price on one side, and every one deleted (`order_delete`) within the same batch (`regimes.go:436-475`) |
| Large order | `0.001` (start, while none is active) | at most one per 100 s | One order of 8 000-25 000 shares joins the touch and rests 30-150 steps. Then, with even odds, it is either pulled (`order_delete`) or traded away by aggressive chunks of 1 000-5 000 shares that take everything ahead of it. If that has not finished within 100 steps, the rest is pulled. Chunks reach only 3 levels deep. Ordinary flow can also fill it meanwhile (`regimes.go:478-560`) |

The ≈-per-symbol column is the rate times 10 steps per second. For iceberg and large order it is
an upper bound, because neither can start while one is already running
(`regimes.go:112-123`). Regime state is not in the
persisted snapshot. After a restart, the orders a regime placed rest on as ordinary orders.

### BLITZ

BLITZ (locate 28) is the stress symbol. Its runner sleeps for an interval chosen each step by a
stress controller (`go-feed/internal/engine/stress.go:85-146`).

**Intensity.** Each step the controller computes an intensity in [0, 1]
(`go-feed/internal/engine/stress.go:86-105`). It is:

- a slow sine wave,
- plus a mean-reverting random walk,
- forced to 1 with probability 0.001 per step.

**Phase.** The phase changes only when the current phase's wall-clock duration has elapsed
(`go-feed/internal/engine/stress.go:108-115,158-169`). The intensity at that moment picks the
next phase:

| Phase | Chosen when intensity | Lasts | Step interval (default) | Actions per step |
|---|---|---|---|---|
| calm | < 0.3 | 30-120 s | 10-50 ms | 1 (2 only at intensity 1.0) |
| active | 0.3 - 0.7 | 10-60 s | 2-10 ms | 3-4 (5 only at intensity 1.0) |
| burst | ≥ 0.7 | 5-30 s | 1 ms in practice | 5-9 (10 only at intensity 1.0) |

Within a phase, higher intensity means a shorter interval and more actions
(`go-feed/internal/engine/stress.go:118-139`). Both are truncated to integers. With the default
1-2 ms burst bounds, any intensity above 0 truncates to 1 ms. The interval bounds are the `-stress-*` flags
(`go-feed/internal/config/config.go:74-79`). The controller logs its phase every 5 s
(`go-feed/cmd/feedsim/main.go:222-227`). For the `"Q"` marker it sends during bursts, see
[Message types](#message-types).

### Randomness and reproducibility

All randomness comes from one PCG-XSH-RR generator (`go-feed/internal/engine/random.go:10-38`). It
is shared by the price engine, every simulator and the BLITZ controller
(`go-feed/cmd/feedsim/main.go:43,53,59,209`). `-seed`/`FEED_SEED` sets its starting state, and
`0`, the default, seeds it from the current time (`go-feed/internal/engine/random.go:21-25`).

**A seed does not make a run reproducible.**

- **Draw order depends on scheduling.** Thirty goroutines draw from the one generator in whatever
  order the scheduler runs them.
- **The wall clock drives part of the simulation.** It sets BLITZ's phase changes
  (`go-feed/internal/engine/stress.go:108-115`) and every message timestamp.
- **A restart ignores the seed.** On restart the generator state saved in the last snapshot
  replaces it (`go-feed/internal/persist/snapshot.go:230-235`).

The seed fixes where the generator starts, not what the feed emits.

---

## REST API

The routes below answer JSON. Their errors are `{"error": "<message>"}` with an HTTP status
(`go-feed/internal/api/api.go:67-77`). Four responses are not JSON:

- A CORS `OPTIONS` preflight gets an empty 204 (`go-feed/cmd/feedsim/main.go:262-264`).
- An unknown path gets Go `ServeMux`'s plain-text 404.
- A wrong method gets Go `ServeMux`'s plain-text 405.
- A request to `/feed` without a WebSocket upgrade gets the upgrader's plain-text 400
  (`go-feed/internal/session/handler.go:36-40`).

| Endpoint | Returns |
|----------|-------------|
| `GET /api/symbols` | Array of `{locateCode, ticker, name, sector, price, bestBid, bestAsk, spread}`. `price` is the engine price; the others come from the book (`go-feed/internal/api/handlers.go:12-46`) |
| `GET /api/symbols/{ticker}` | The same object for one symbol. Unknown ticker → 404 (`handlers.go:49-72`) |
| `GET /api/book/{ticker}` | Aggregated depth, up to 10 levels per side: `{ticker, bids, asks, bestBid, bestAsk, midPrice, spread}`. Each level is `{price, orders, totalShares}` (`handlers.go:74-124`). Not tied to the stream; see [Book snapshot](#book-snapshot-extension-to-itch) |
| `GET /api/trades/{ticker}` | Trades newest first: `{matchNumber, ticker, price, shares, aggressor, executedAt}` (`go-feed/internal/persist/queries.go:13-18`, `handlers.go:130-191`) |
| `GET /api/candles/{ticker}` | OHLCV bars newest first: `{t, o, h, l, c, v, n}` (`queries.go:43-49`, `handlers.go:194-258`) |
| `GET /api/stats` | `{uptime, clients, symbols, totalOrders, totalTrades, totalVolume, dbSizeBytes, dbTradesBytes, dbIndexBytes, dbPctOf2GB, dbBudgetBytes}` (`handlers.go:260-309`) |
| `GET /api/history/meta` | `{retentionDays, archiveEnabled, archiveMinDay?, archiveMaxDay?}` (`go-feed/internal/archive/history.go:133-159`) |
| `GET /health` | `{status:"ok", clients, symbols, dbSizeBytes, dbPctOf2GB}`. Always 200; the size fields are 0 if the size query fails (`handlers.go:331-357`) |

Some fields need care:

- **`executedAt` is insert time.** It is the time the trade writer inserted the row
  (`go-feed/internal/persist/snapshot.go:254-261`), not the ITCH timestamp of the
  `order_executed`.
- **`aggressor` is the aggressor's side,** `B` or `S` (`go-feed/cmd/feedsim/main.go:279-310`).
- **Stats count the live table only.** `totalTrades` and `totalVolume` do not include archived
  trades (`queries.go:329`).

### Query parameters

| Param | Applies to | Default | Behaviour |
|-------|---|---------|-------------|
| `limit` | trades, candles | 100 | Above 1000 clamps to 1000. ≤ 0 means 100 (`queries.go:94-106`) |
| `offset` | trades | 0 | Negative floors at 0 (`handlers.go:161,181`) |
| `from`, `to` | trades, candles | none | RFC3339. Both ends are **inclusive** (`queries.go:153-154,237-238`) |
| `interval` | candles | `1m` | `1m`, `5m`, `15m`, `1h`, `4h`, `1d`; anything else is 400 (`queries.go:113-125`, `handlers.go:201-207`) |
| `before` | candles | none | RFC3339. Meant for the `X-Next-Cursor` value (see below) |
| `fill` | candles | none | `zero` emits zero-volume bars for empty buckets. Empty or `none` skips gaps. Anything else is 400 (`go-feed/internal/api/api.go:158-170`) |

A malformed `limit`, `offset`, `from`, `to` or `before` is a 400, not ignored
(`go-feed/internal/api/api.go:143-185`). Exceptions:

- **The trades endpoint never reads `interval`, `before` or `fill`,** so it ignores them.
- **The candles endpoint ignores `offset`.**
- **Any error while computing candles returns 400**, database errors included
  (`handlers.go:245-247`).

**The trades `{ticker}`** may be one symbol, a comma-separated list (`NEXO,VALT`), or `*`
(`go-feed/internal/api/api.go:100-141`).

- An unknown ticker in a list is a 404, and a list with no tickers is a 400.
- Multi-symbol results are ordered newest first, with ticker as the tiebreak
  (`queries.go:196`). Multi-symbol queries read **the live table only** (below).
- Candles take exactly one ticker.

**Candle pagination.** When a candle page is full (`limit` rows), the response carries
`X-Next-Cursor`: the oldest bucket's start, in UTC RFC3339. Pass it back as `?before=<cursor>` for
the next older page (`handlers.go:250-255`). Candles are computed per request; there is no rollup
table.

**How `before` filters depends on the store, and the two disagree** for a value that is not a
bucket start:

- **The live table filters trades.** It keeps trades strictly before `before`
  (`queries.go:239`). So the bucket containing `before` comes back as a partial bar.
- **The archive filters buckets.** It drops every bucket starting at or after `before`
  (`go-feed/internal/archive/candles.go:105-107`).

An `X-Next-Cursor` value is always a bucket start, so paging with it gets the same result from
both stores.

**Trade pagination.** Trades have no cursor. To walk back, pass `?to=<oldest executedAt seen>`.
Because `to` is inclusive, each page repeats the boundary trade, so drop it by `matchNumber`.

### History: live table and archive

When `ARCHIVE_DIR` is unset, trades older than the retention window are deleted from PostgreSQL
(see [Storage budget](#storage-budget)). When it is set, retention deletes nothing, and an archiver
moves whole UTC days from the live table to disk instead (`go-feed/internal/archive/archiver.go:62-148`):

- **It archives whole days** that ended more than `ARCHIVE_AFTER_HOURS` ago. A cursor in
  `sim_state` records the first day it has not archived yet.
- **Each day becomes one file**, `ARCHIVE_DIR/trades/YYYY/MM/DD.jsonl.gz`, of gzipped NDJSON in
  time order. The file is written to a temporary name and then renamed into place (`archiver.go:386-439`).
- **A file is never replaced, only extended.** If the day already has a file, the new file is
  the time-ordered merge of the old file and the live rows, each match number once (`archiver.go:231-310`).
- **A trade leaves the live table only in the transaction that archived it.** Reading the day,
  deleting it and moving the cursor share one `REPEATABLE READ` transaction, so the delete removes
  exactly the rows that went into the file, and the cursor moves only if the delete commits
  (`archiver.go:173-229`).
- **Late trades are folded in.** A trade can commit into a day after that day was archived (its
  `executed_at` is stamped when it is written, `go-feed/internal/persist/snapshot.go:254-262`).
  Each run first merges every live trade older than the cursor into its day's file, visiting each
  day once (`archiver.go:116-148`). Until that run, such a trade is in the live table but behind
  the history split below, so the API does not return it. If a day's file cannot be read, that
  day's late trades stay live, the error is logged, and the file is left as it is; the rest of the
  run goes on, and the day is retried on the next run.
- **It runs** at startup and then every `ARCHIVE_INTERVAL_HOURS` (`archiver.go:42-60`).
- **It rotates.** It deletes the oldest day-files while the archive exceeds `ARCHIVE_MAX_GB`
  (`archiver.go:484-525`). This is the only way archived trades are lost.

`ARCHIVE_DIR` is empty by default, and then nothing is archived
(`go-feed/cmd/feedsim/main.go:122-126`).

**Single-symbol `/api/trades/{ticker}` and `/api/candles/{ticker}` read both stores**
(`go-feed/internal/archive/history.go`):

- **Where the stores split.** The split is the start of the day after the archive's newest day.
  The archive answers for everything before it and the live table for everything from it on
  (`history.go:30-39`). The split is read from the archive's file tree on every request, not
  computed from a clock or from `TRADE_RETENTION_DAYS`.
- **The live table is read first.** The archive is read only if live did not fill the page.
  Archived day-files are then streamed, so memory is bounded by `limit`, not by the time range
  (`history.go:192-234`, `go-feed/internal/archive/reader.go`).
- **Candles split on the same day boundary**, so every bar comes from exactly one store
  (`history.go:60-129`). `interval`, `before`, `fill` and the 1000 clamp apply across both stores.
- **Trade `offset + limit` is capped at 1000 once the archive is in play.** On the merged path
  the server gathers at most 1000 trades before applying `offset` (`history.go:175-180`). So
  `offset ≥ 1000` returns `[]`, and `offset + limit > 1000` returns a short page. When nothing is
  archived yet, the request goes straight to SQL and `offset` is unbounded
  (`history.go:188-189`, `queries.go:156`).

The archive is **not** consulted in two cases, and requests then read the live table only:

- `ARCHIVE_DIR` is unset.
- Nothing has been archived yet.

`TRADE_RETENTION_DAYS` does not decide whether the archive is read (`history.go:41-58`). With
`0`, keep forever, and an archive directory set, the archiver still moves whole days to disk, and
those days are served from the archive.

**Multi-symbol and `*` trade queries are live-only.** `History` does not override
`QueryTradesMulti` (`history.go:23-24`, `queries.go:190-198`), so archived days are silently
absent from those results.

`/api/history/meta` reports the retention setting and the oldest and newest archived days. The
two day fields are omitted when nothing is archived (`history.go:133-159`).

---

## Persistence

- **Trades.** Each `order_executed` becomes one trade record with its match number, price,
  shares and aggressor side (`go-feed/cmd/feedsim/main.go:279-310`).
  - Records go through a channel of capacity 4096 to 2 writer goroutines
    (`go-feed/cmd/feedsim/main.go:99-103,312-322`).
  - **If the channel is full, the trade is dropped** rather than block the runner
    (`go-feed/cmd/feedsim/main.go:284-292`). The trade log can therefore miss fills that were on
    the wire.
  - A duplicate match number is ignored (`go-feed/internal/persist/snapshot.go:259`).
- **State snapshot.** Every 30 s, one transaction saves:
  - every symbol's current price,
  - every resting order,
  - the generator state,
  - the order-id and match-number counters.

  (`go-feed/internal/config/config.go:84`, `go-feed/internal/persist/snapshot.go:42-153`.) On
  startup, a non-empty `symbols` table means "restore" (`snapshot.go:155-251`).
  - **On shutdown, one more save is attempted** (`snapshot.go:47-57`). `main` does not wait for
    it: it returns once the HTTP server stops and closes the pool
    (`go-feed/cmd/feedsim/main.go:69,147-160`). So that save may not complete.
  - **Anything after the last completed snapshot is lost** on a restart.
- **Connection pool.** The pool is pgx's default; `store.go` sets no size
  (`go-feed/internal/persist/store.go:18`). Use `pool_max_conns` in `DATABASE_URL` to change it.
  The trade writers, snapshotter, retention loop, archiver and API share it.

### Schema

The schema is applied at startup by `store.Migrate` (`go-feed/cmd/feedsim/main.go:71`). There is
no migration tool. The DDL is in `go-feed/internal/persist/schema.go`:

- **`symbols`**: locate code, ticker, name, sector, base and current price, tick size,
  volatility, stress flag.
- **`orders`**: the resting orders as of the last snapshot. The snapshot replaces the whole table
  each time.
- **`trades`**: the trade log, keyed by `match_number`. Indexed on `(symbol_locate, executed_at)`.
- **`sim_state`**: key/value rows: the generator state, the counters and the archiver's cursor
  (`go-feed/internal/archive/archiver.go:441-482`).

### Storage budget

The live database is watched against a fixed **2 GiB** budget
(`go-feed/internal/persist/size.go:14`). Retention is the only control: there is no size-aware
eviction.

- **Retention.** `TRADE_RETENTION_DAYS`, default `2`, deletes trades older than *now − N days*.
  It runs at startup and then hourly (`go-feed/internal/persist/retention.go:12-53,122-146`).
  `0` disables it. While `ARCHIVE_DIR` is set it deletes nothing (see below).
- **Size log.** Each hourly tick logs the database size and its percentage of the budget. From
  the second tick on, while the database is growing, it also logs an estimated days-to-cap
  (`retention.go:64-103`).
- **High-water warning.** A one-shot `WARN` is logged on crossing **80%** of the budget. It
  re-arms 5 points below (`retention.go:91-118`, `size.go:25`).
- **`dbPctOf2GB`** in `/health` and `/api/stats` is the **whole database**
  (`pg_database_size`) over 2 GiB, not just the trades table (`size.go:55-73`).

**Retuning.** `SafeRetentionDays(bytesPerTrade, tradesPerSec, budgetBytes)` is
`budget / (bytesPerTrade × tradesPerSec × 86400)` (`size.go:39-45`).

1. Get your real bytes per trade from `/api/stats`: `(dbTradesBytes + dbIndexBytes)` over the row
   count.
2. Get your real trade rate by sampling `totalTrades` twice.
3. Plug both into the formula, and set `TRADE_RETENTION_DAYS` to the result rounded down.

The constants `BytesPerTradeEstimate` (150) and `TradesPerSecEstimate` (75) in `size.go:29-33`
are not read by the running server. With those values, 2 days is about 1.81 GiB, roughly 90% of
the budget. So the default of 2 does not follow from them; measure your own.

**With archiving on, retention deletes nothing.** The archiver deletes exactly the rows it
archives, in the same transaction, so any row retention could still find is one that is not
archived. The size log and high-water warning keep running (`go-feed/internal/persist/retention.go:12-53,134-146`).

- **What bounds the live table then.** A day stays in the live table until the archiver takes it,
  `ARCHIVE_AFTER_HOURS` after the day ends plus up to `ARCHIVE_INTERVAL_HOURS`. At the defaults
  that is up to 54 hours after the day's start, longer than the 48 hours retention alone would
  keep. `TRADE_RETENTION_DAYS` has no effect on it.
- **If the archiver stops working**, the live table grows past the budget rather than lose
  trades; the size log and high-water warning show it. A forward-pass day that fails (for
  example, a re-run day whose existing file is unreadable) stops each run at that day.

---

## Running it

PostgreSQL is required. The server exits if it cannot connect
(`go-feed/cmd/feedsim/main.go:65-68`). It creates its tables; it does not create the database.

### Local build

`go.mod` declares `go 1.23` with `toolchain go1.24.2`.

```bash
cd go-feed
createdb feedsim                       # or point DATABASE_URL at an existing database
go build -o feedsim ./cmd/feedsim
./feedsim                              # ws://localhost:8100/feed
```

### Docker Compose (the hosted shape)

```bash
cd go-feed
docker compose up -d
```

This is the configuration for the public host, not a local dev setup
(`go-feed/docker-compose.yml`). It starts three containers:

- **PostgreSQL 16.** The image creates the `feedsim` database.
- **feedsim**, with archiving on (`ARCHIVE_DIR=/data/archive`) and `GOMEMLIMIT=450MiB`. Port 8100
  is only `expose`d inside the compose network, not published to the host.
- **Caddy** on host ports 80 and 443, terminating TLS for `feed-sim.v3m.xyz`
  (`go-feed/Caddyfile`).

To reach feedsim locally through compose, publish port 8100 yourself.

### Configuration

Configuration is flags and environment variables only (`go-feed/internal/config/config.go:50-91`).
No config file is read. An environment value that does not parse is silently replaced by the
default (`config.go:100-140`). `FEED_REGIMES` also accepts `on` and `off`; the `-regimes` flag does
not (`config.go:127-140`).

| Flag | Env var | Default | Description |
|------|---------|---------|-------------|
| `-port` | `FEED_PORT` | `8100` | HTTP/WebSocket listen port |
| `-host` | `FEED_HOST` | `0.0.0.0` | Listen address |
| `-database-url` | `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/feedsim?sslmode=disable` | PostgreSQL URL |
| `-seed` | `FEED_SEED` | `0` (time-seeded) | Generator starting state. Does not make runs reproducible; see [Randomness](#randomness-and-reproducibility) |
| `-send-buffer` | `SEND_BUFFER` | `4096` | Per-client send buffer, in frames |
| `-regimes` | `FEED_REGIMES` | `true` | `false` (or env `off`) turns all four regimes off, whatever the rates |
| `-regime-sweep-rate` | `REGIME_SWEEP_RATE` | `0.002` | Per-step probability of a sweep (`0` = off) |
| `-regime-iceberg-rate` | `REGIME_ICEBERG_RATE` | `0.001` | Per-step probability of starting an iceberg (`0` = off) |
| `-regime-fleeting-rate` | `REGIME_FLEETING_RATE` | `0.004` | Per-step probability of a fleeting burst (`0` = off) |
| `-regime-large-rate` | `REGIME_LARGE_RATE` | `0.001` | Per-step probability of a large order (`0` = off) |
| `-trade-retention` | `TRADE_RETENTION_DAYS` | `2` | Live trade retention in days (`0` = keep forever) |
| `-archive-dir` | `ARCHIVE_DIR` | `""` | Archive directory (empty = archiving off) |
| `-archive-after` | `ARCHIVE_AFTER_HOURS` | `24` | Archive whole UTC days that ended at least this many hours ago |
| `-archive-interval` | `ARCHIVE_INTERVAL_HOURS` | `6` | Hours between archive runs |
| `-archive-max-gb` | `ARCHIVE_MAX_GB` | `4` | Archive size above which the oldest day-files are deleted |
| `-stress-calm-min` / `-stress-calm-max` | none | `10` / `50` | BLITZ calm-phase interval bounds, ms |
| `-stress-active-min` / `-stress-active-max` | none | `2` / `10` | BLITZ active-phase interval bounds, ms |
| `-stress-burst-min` / `-stress-burst-max` | none | `1` / `2` | BLITZ burst-phase interval bounds, ms |

Two intervals are fixed in code rather than configurable: the 100 ms ordinary-symbol tick and the
30 s snapshot (`config.go:83-84`).

### Decoder tool

`cmd/decoder` connects to a feed, subscribes, and prints decoded messages
(`go-feed/cmd/decoder/main.go`).

```bash
cd go-feed
go build -o decoder ./cmd/decoder
./decoder                          # all symbols, binary
./decoder -symbols BLITZ,NEXO -json
./decoder -stats 5                 # msg/sec every 5 s
./decoder -hex                     # raw hex alongside
```

| Flag | Default | Description |
|------|---------|-------------|
| `-url` | `ws://localhost:8100/feed` | WebSocket endpoint |
| `-symbols` | `*` | Comma-separated tickers or `*` |
| `-json` | `false` | Request JSON instead of binary |
| `-stats` | `0` | Print msg/sec every N seconds (0 = off) |
| `-hex` | `false` | Print raw hex alongside decoded output |

(`go-feed/cmd/decoder/main.go:30-34`)

---

## Developer guide

### Layout

```
go-feed/
  cmd/feedsim/main.go        Wires everything; symbol and BLITZ runners; trade writers; CORS
  cmd/decoder/main.go        Feed-inspection CLI
  internal/
    api/        api.go (routes, helpers), handlers.go (8 handlers)
    archive/    archiver.go (day-files), catalog.go (file tree), reader.go (streaming reads),
                candles.go (bucketing archived trades), history.go (live + archive reader)
    config/     config.go (flags + env)
    engine/     market.go (price step), random.go (PCG-XSH-RR), stress.go (BLITZ controller)
    itch/       messages.go, binary.go, json.go (encoders), clock.go (timestamps + session date)
    orderbook/  book.go (price-time book), simulator.go (book actions), regimes.go, order.go
    persist/    store.go, schema.go, snapshot.go (state + trade insert), queries.go,
                retention.go, size.go
    session/    handler.go (upgrade + control), manager.go (fan-out, stamping, book requests),
                client.go (per-connection state)
    symbol/     symbol.go (the 30 symbols)
```

### Build and test

```bash
cd go-feed
go build ./... && go vet ./... && go test ./...
```

The database-backed tests skip unless `TEST_DATABASE_URL` is set, and need `-p 1` when it is.
See `CLAUDE.md` for this and for the test that is known to fail.

### Adding a symbol

Add an entry to `AllSymbols()` in `go-feed/internal/symbol/symbol.go:30-78`. The fields, in order,
are locate code, ticker, name, sector, base price, tick size, volatility multiplier and is-stress:

```go
{31, "TICK", "My New Symbol Inc", SectorTech, 100.00, 0.01, 1.0, false},
```

On the next start it gets a book, a runner, persistence and API visibility
(`go-feed/cmd/feedsim/main.go:49-112`). Against a database that already holds a snapshot, startup
restores instead of seeding, so the new symbol starts with an **empty** book
(`go-feed/cmd/feedsim/main.go:85-91`). `go-feed/internal/symbol/symbol_test.go` asserts exactly
30 symbols with locate codes 1-30, so update it too.

### Adding an API endpoint

1. Write the handler in `go-feed/internal/api/handlers.go`.
2. Register it in `Server.Register` (`go-feed/internal/api/api.go:56-65`).
3. Use the helpers in `api.go`: `writeJSON`, `writeError`, `badRequest`, `resolveTicker`,
   `parseIntParam`, `parseTimeParam`.
