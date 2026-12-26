# Spring-boot-web-socket backlog (autopilot)

## Open
- CLOSED (batch dayalert, not tested): a `\u0000` in one `LIVE_FEED_INIT` filter may fail that snapshot query; only
  the sender of the malformed filter is affected. No change.
(none proven; next: the files in PROGRESS.md "Scan coverage" not re-read)
- CLOSED 2026-12-25 (batch ui3, by reading): after a failed catch-up in the trigger re-check the first retry is
  immediate. It is one extra query, then the normal 30 s spacing. No change.
- FIXED in batch spring-err (proven, see PROGRESS.md; needs a `ws` rebuild): an `Error` ended the listener thread.

## Fixed (edited, NOT rebuilt)
- 2026-12-25 batch cachestale: cached latest candle served after a newer broadcast; `filterObjects:[null]` answered
  `query_failed`. Needs a `ws` rebuild (PROGRESS.md).
- 2026-12-25 batch catchoverlap: reconnect catch-up missed a row committed during the gap by an earlier-started
  transaction. Needs a `ws` rebuild (PROGRESS.md).
- 2026-12-24 batch subord: repeated `LIVE_FEED_INIT` on one socket (queued older init replaced the newer; new ticks held
  behind an in-flight older query; old tick sent after a newer one). Needs a `ws` rebuild (PROGRESS.md).
- 2026-12-24 batch lferr, `live_feed.html`: info panel showed `[object Object]`/blank after Load; a failed interval said
  "No data available" (PROGRESS.md).
- 2026-12-24 batch poolq: subscribe-time snapshot queries ran on the main DB pool, not the live-feed pool (PROGRESS.md).
- 2026-12-24 `live_feed.html`: live rows ignored when the symbol's letter case differed (PROGRESS.md, batch b67).

## Report only
- Real jar, DB refusing connections mid-run: `/actuator/health` gave no answer within 60 s (two pools x 30 s connection
  timeout). Check whether any healthcheck or monitor has a shorter limit before changing anything.
- By reading only (batch listen1): no catch-up after the FIRST successful LISTEN, so a client that subscribed just before
  it (or while the first LISTEN was being retried) misses the last update of a candle that closed in between. A forming
  candle is repaired by its next update. Not changed: narrow, and a startup catch-up would add broadcasts.
- A SAME-DAY backfill of more than 5000 rows written while the listener is disconnected still fills the catch-up cap,
  so live candles from that gap can be missed (older-date backfills no longer can; batch 2f).
- `live_feed.html` hard-codes `ws://` (breaks only if the page is ever served behind TLS).
- FIXED 2026-12-25 (batch livedate2, needs a `ws` rebuild): `live_feed.html` took "today" from the UTC date.

## NEEDS HUMAN DECISION
- (2026-12-26, by reading only, not tested) A `LIVE_FEED_INIT{latestOnly:true}` whose snapshot query fails gets no
  reply (only a server log); one-shot queries answer `query_failed`. Live ticks still follow once the DB is back.
  Sending `{"error":"query_failed"}` here too would change what clients receive: your choice.
- A one-shot reply or `query_timeout` notice is silently lost if `queryExecutor`'s queue is full
  (`whenCompleteAsync(..., queryExecutor)`; by reading, not tested). Listed as "still open" in `CLAUDE.md`, so batches
  skip it: say if you want it fixed.
- `fetchChunk` swallowed failure, inline catch-up retry, tick buffer overflow (see CLAUDE.md fifth pass).
- FIXED 2026-12-25 (batch lfrows, needs a `ws` rebuild): `live_feed.html` showed an earlier day's snapshot candle as a
  bare time; `server_busy` left the page unsubscribed. Seen, not changed: candles missed while the socket is down are
  not refetched until Reload.
- FIXED 2026-12-25 (batch lfrows): `live_feed.html` Reload after midnight asked for the previous day.
