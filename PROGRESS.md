# Spring-boot-web-socket progress (autopilot)

## 2026-12-25 20:26 UTC, batch lfrows: live page (edited, NOT rebuilt - needs a `ws` rebuild)
File: `src/main/resources/static/live_feed.html`. Backup: `backend_server_algo/AUTOPILOT/scratch/backups/20261225-2030-lfrows/Spring-boot-web-socket/live_feed.html`.
1. `formatTime`: the `latestOnly` snapshot has no date bound, so before the open the previous day's last candle joined
   today's table showing only `HH:MM`. A row from another day now reads `DD/MM HH:MM`; today's rows are unchanged.
2. `socket.onmessage`: after `server_busy` the page stayed "Live" with no subscription. It now sends `LIVE_FEED_INIT`
   again after `retry_after_ms` (default 1000), only on the same open socket. Other error frames as before.
Verified (node:22, no network, fake DOM/WebSocket/clock, not a browser): `scratch/lfrows/t.js` 4 FAIL before, all pass
after; `spring/live_feed_test.js`, `lferr/info_test.js`, `verify-1739/case_test2.js`, `livedate/t.js` pass; syntax ok.
3. (same batch) `_today` and the request URL were fixed at page load, so Reload the next day asked for the old date.
   The date is now taken on each Load. `scratch/lfrows/day.js` 2 FAIL before, 4/4 after. Backup:
   `backend_server_algo/AUTOPILOT/scratch/backups/20261225-2035-lfday/`. `livedate/t.js` reads the removed line;
   its adapted copy `lfrows/livedate2.js` passes (UTC).

## Done

### Batch catchoverlap, 2026-12-25 20:06 UTC (edited, NOT rebuilt; needs a `ws` rebuild)
File: `src/main/java/org/example/algosocket/service/PostgresNotificationListener.java` (`runCatchUp`). The writer stamps
`updated_at = NOW()` = transaction START. A transaction that began before the last delivered row but committed while the
LISTEN connection was down fell below the marker and was never re-sent. Catch-up now looks 60 s further back
(`CATCHUP_OVERLAP`); rows are read fresh, so a repeat carries current data. The window is narrow (a disconnect during a
writer's commit); a transaction open for more than 60 s can still be missed.
Verified (`backend_server_algo/AUTOPILOT/scratch/spragap/`, real jar + throwaway postgres:18, no network): new scenario
FAIL before, PASS after; the sprpg gap scenario 3/3 PASS; builder, handler, ListenerError and RecheckCatchUp tests
20/20 (context test left out).
Repeats on the consumer side, by reading: the live query joins `app_info`, so a re-sent row carries the stock's CURRENT
ltp/quote; the strategy fallback (`market_data._upsert`) drops an older bar and replaces the same bar; `live_feed.html`
updates the row with the same `start_time`. One edge: in fallback mode a re-sent index row counts as a new index tick
(`*_index_tick_seq`) even if the feeder is dead. The feeder runs at least 2 writers (`DB_PARALLELISM`, `Launcher.java:66`).
Overlap rows count against the 5000-row cap; the query is newest-first, so they are the first dropped. Backup: `backend_server_algo/AUTOPILOT/scratch/backups/20261225-2004-catchoverlap/Spring-boot-web-socket/`.

### Batch livedate2, 2026-12-25 01:11 UTC (edited, NOT rebuilt - needs a `ws` rebuild; finishes the abandoned `livedate` claim)
File: `src/main/resources/static/live_feed.html` (one line, `_today`). The page took "today" from the UTC date, so
between 00:00 and 05:30 IST it loaded the previous day. It now uses the IST date (fixed +5:30, any browser time zone).
Visible change: in those hours it requests the new, still empty day, as it already did from 05:30 to 09:15.
Verified (node:22, no network, fake clock/DOM, not a real browser): `scratch/livedate/t.js` in UTC, Asia/Kolkata and
America/New_York: 2 of 4 FAIL before, 4/4 PASS after in each. After the edit `scratch/spring/live_feed_test.js` 5/5,
`scratch/lferr/info_test.js` 4/4, `scratch/verify-1739/case_test2.js` 4/4.
Backup of the page: `backend_server_algo/AUTOPILOT/scratch/backups/20261224-2320-livedate/...` (`cmp` identical before
the edit). Notes (this file, BACKLOG.md, CLAUDE.md) edited without a backup copy (`cp` needed approval).

### Batch sprctx, 2026-12-24 ~18:25-18:30 UTC: full application start, 0 code changes (this note added without a backup)
Built the current source in a throwaway `gradle:8.7-jdk21` container (read-only mount; property lines naming
password/secret/token/username/datasource URL/credential removed) and ran the jar with `--network none` and an unreachable
DB URL. Started in 4.1 s; `/actuator/health` 503 with `db` (both pools) and `liveFeed` DOWN ("disconnected,
reconnecting"); `/index.html` and `/live_feed.html` 200; process alive after 45 s; stopped at once on TERM (exit 143).
No bug found. NOT covered: a start against a real Postgres (trigger creation, catch-up, queries), because
`docker run -d` needed approval. Method: `docker run` with the whole project mounted read-only, network on (not a
`docker build` scratch copy). Scripts: `backend_server_algo/AUTOPILOT/scratch/sprctx/`. Jar and image removed.

### Batch lferr, 2026-12-24 ~18:22 UTC (edited, NOT rebuilt - needs a `ws` rebuild; notes edited without a backup, insert-only)
File: `src/main/resources/static/live_feed.html`.
- `findLatestInfo`: after "Load", the quote/LTP/snapshot panel showed `[object Object]` or blanks, because the historical
  reply carries each field as a list of `{recorded_at, value}` per candle and the page treated it as a string. It now
  shows the newest value of each field (live rows, which carry strings, are handled as before).
- `renderData`: an interval that failed on the server (`"<iv> error"`, HTTP 200) said "No data available"; it now says
  "Failed to load data".
Verified (node:22, no network, fake DOM, not a real browser): `backend_server_algo/AUTOPILOT/scratch/lferr/info_test.js`
3 of 4 FAIL before, 4/4 PASS after; `scratch/spring/live_feed_test.js` 5/5 and `scratch/verify-1739/case_test2.js` 4/4
pass after.
Backup (`cmp` identical before the edit):
`backend_server_algo/AUTOPILOT/scratch/backups/20261224-1822-lferr/Spring-boot-web-socket/live_feed.html`.

### Batch poolq, 2026-12-24 ~18:14-18:17 UTC (edited, NOT rebuilt; this file and CLAUDE.md edited without a backup)
File: `src/main/java/org/example/algosocket/config/LiveFeedDataSourceConfig.java` (`@Qualifier("liveFeedDataSource")` on
the `liveFeedJdbcTemplate` parameter, plus its import). Why: `@Primary` wins over the parameter name, so the template
wrapped the main pool (15) and subscribe-time snapshot queries never used the live-feed pool written for them. The
listener was already qualified. Verified: `backend_server_algo/AUTOPILOT/scratch/poolq/PoolWiringTest.java` failed before
and passes after; with it, the 16 existing builder/handler tests pass (17/17, throwaway `gradle:8.7-jdk21`, no resources,
no database; `AlgosocketApplicationTests` left out). Not measured: latency or load.
**Capacity changes at run time:** snapshot queries now use the live-feed pool. Its `application.properties` default is 24,
which covers 1 LISTEN + 16 fetch workers + 4 query threads. `docker-compose.yml` has no override; `.env` was not read,
so check that `LIVEFEED_DB_POOL_SIZE`, if set there, is at least 21.
Backup (`cmp` identical before the edit):
`backend_server_algo/AUTOPILOT/scratch/backups/20261224-1814-poolq/websocket/Spring-boot-web-socket/src/main/java/org/example/algosocket/config/LiveFeedDataSourceConfig.java`.

### Batch catchup-window (2f), 2026-12-24 approx. 20:20 UTC (edited, NOT rebuilt; needs a `ws` rebuild; this file edited without a backup)
Later rerun with the listener tests too (`scratch/sprpg/listener.sh`: builder, handler, `ListenerErrorTest`,
`RecheckCatchUpTest`): 20/20 pass.
File: `src/main/java/org/example/algosocket/service/PostgresNotificationListener.java` (`runCatchUp`). The catch-up
query had no `start_time` window, so old rows written during a gap (a backfill) filled the 5000-row cap and were then
dropped by `fetchChunk`; live candles written in the same gap were never sent. It now uses the fetch's window.
Test (`backend_server_algo/AUTOPILOT/scratch/sprpg/`, real jar + throwaway postgres:18, 6000-row backfill): FAIL before,
3/3 PASS after; catch-up query median ~108 -> ~2 ms on that synthetic data. 16 builder/handler tests pass (context test
left out). Not covered: a same-day backfill over 5000 rows still fills the cap. Backup (`cmp` identical before the edit):
`backend_server_algo/AUTOPILOT/scratch/backups/20261224-2020-catchup/PostgresNotificationListener.java`.

### Batch spring-err, 2026-12-24 ~18:05-18:09 UTC (edited, NOT rebuilt; this file and BACKLOG.md edited without a backup)
File: `src/main/java/org/example/algosocket/service/PostgresNotificationListener.java` (`run()`, one line:
`catch (Exception e)` -> `catch (Throwable e)`). Why: an `Error` (e.g. `OutOfMemoryError`) ended the listener thread,
so no live candles until a manual restart (the image has no `ExitOnOutOfMemoryError`); it now reconnects with the usual
backoff. Test: `backend_server_algo/AUTOPILOT/scratch/spring-err/ListenerErrorTest.java` (fake DataSource throws an
`Error`; no retry = fail): failed on the old code, passes now. With it, the 16 existing builder/handler tests pass
(17/17, throwaway `gradle:8.7-jdk21` container, Java sources only; `AlgosocketApplicationTests` left out, it needs config
and a database). Backup (compared identical before the edit):
`backend_server_algo/AUTOPILOT/scratch/backups/20261224-1813-spring-err/Spring-boot-web-socket/PostgresNotificationListener.java`.

### Batch 2026-12-24 (edited, NOT rebuilt - static files are inside the jar)
File: `src/main/resources/static/live_feed.html`. Backup: `backend_server_algo/AUTOPILOT/scratch/backups/20261224-163555/Spring-boot-web-socket/src/main/resources/static/live_feed.html`.
Test: `backend_server_algo/AUTOPILOT/scratch/spring/live_feed_test.js` (node:22 container, fake DOM and WebSocket, no network; not a real browser). 5 checks failed before, 5 pass after.

- 2026-12-24 ~16:55 "Reload" stayed disabled after a successful load (only the failure path re-enabled it). Now re-enabled.
- 2026-12-24 ~16:55 (latent: with Reload disabled a user could not normally trigger it; enabling the button would have exposed it) Re-opening the live socket left the old socket's auto-reconnect attached, so old and new kept closing each other (12 sockets after one reload in the test; 2 now). The old `onclose` is detached and a pending retry cancelled; a real drop still reconnects.
- 2026-12-24 ~16:55 Stock name and symbol were put into `innerHTML` unescaped (chips and card header). Now use the page's `escapeHtml`.

### Batch "pass 11", 2026-12-24 16:53-16:56 UTC (edited, NOT rebuilt)
File: `src/main/java/org/example/algosocket/service/PostgresNotificationListener.java` (`recheckTrigger`).
When the periodic check recreated a missing NOTIFY trigger and the catch-up query failed, the failure was ignored: the
next NOTIFY moved the marker past the gap and those rows were never broadcast. The gap start is now kept in
`catchUpPendingSince` (an earlier pending one wins) and retried by the listen loop, as after a reconnect. Side effect:
this path now shares the known inline-retry behaviour (up to the query timeout on the listener thread). Here the first
retry runs on the very next loop pass, because the retry time set at connect has already expired by the 5-minute
trigger check (by reading); later retries are 30 s apart.
Verified in throwaway `docker build --target build` images (removed afterwards; no DB): new test failed on the old code
(expected 10:00 pending, got null); after the edit the full suite passes (1 + 6 + 10 existing, 3 new). The retry itself
in the listen loop is existing code and was not run. Test: `backend_server_algo/AUTOPILOT/scratch/ap11/`.
Backup: `backend_server_algo/AUTOPILOT/scratch/backups/20261224-1656-ap11/Spring-boot-web-socket/PostgresNotificationListener.java`.

### Batch b67, 2026-12-24 ~17:58 UTC (edited, NOT rebuilt - needs a `ws` rebuild by the human)
File: `src/main/resources/static/live_feed.html`. Element ids were built from the symbol in whatever case it arrived, so
when the tracked symbol and the stored candle symbol differ only in case (`Nifty 50` / `NIFTY 50`) live rows and the
quote/LTP panel were silently ignored. New `symbolKey()` upper-cases the symbol in the 6 id constructions only; the
badge, chips and requests are unchanged. Low severity: whether any live tracked symbol is mixed-case was not checked.
Verified (node:22, no network, fake DOM, not a real browser): `scratch/verify-1739/case_test2.js` 2 of 4 cases failed
before, 4 of 4 pass after; `scratch/spring/live_feed_test.js` 5/5 pass after.
Backup: `backend_server_algo/AUTOPILOT/scratch/backups/20261224-1800-b67/Spring-boot-web-socket/live_feed.html`
(written with the Write tool because `cp` is refused here; `cmp` identical, 44376 bytes, before the edit).

## Scan coverage
Read in batch 1: WebSocket handler, `HistoricalDataService`, both static pages. Read in pass 11: listener, query builder,
repository, row mapper, `FilterCriteria`, the three config classes, Dockerfile (nothing else proven).
NOT re-read: `Application`, `JacksonConfig`, `HistoricalData`, the existing tests, compose and scripts.
Pass 14 (2026-12-24 ~17:00 UTC, NO source edits): read `Application`, `JacksonConfig`, `HistoricalData`, row mapper,
`FilterCriteria`; no provable bug. Still unread: the existing tests, compose and scripts.
Pass 23 (2026-12-24 ~17:15 UTC, NO source edits): read the three test classes, `build.gradle`, `index.html`, `run.cmd`,
`log.sh`, `browse_files.sh`; nothing new (`index.html` throwing on an error frame is already in CLAUDE.md). Compose was
read in an earlier pass (STATUS 0y).
Pass 28 (2026-12-24 ~17:14 UTC, NO source edits, nothing built or run): re-read the WebSocket handler and the NOTIFY
listener for slow clients, cleanup and disconnect races; no new proven bug. Backup of this file:
`backend_server_algo/AUTOPILOT/scratch/backups/20261224-1718-p28-spring-PROGRESS.md`.

## 2026-12-24 18:43-18:47 UTC, batch subord: repeated LIVE_FEED_INIT could leave the OLD filters active (edited, NOT rebuilt)
- File: `src/main/java/org/example/algosocket/websocket/HistoricalDataWebSocketHandler.java`.
- Bug: a `latestOnly` init registers later, on the query pool. If the same socket sent a newer init meanwhile (a plain
  one registers at once), the queued older one then replaced it: the client got ticks for the old filters only.
- Fix: each init is numbered on arrival; one older than the registered one is ignored (`initSequence`, `registeredInit`,
  cleared on evict). A rejected (queue full) init still leaves the previous subscription as it was.
- Test: `backend_server_algo/AUTOPILOT/scratch/subord/` (throwaway `gradle:8.7-jdk21` container, sources read-only).
  Before: 18 run, 1 FAIL (the plain-second case; the snapshot-second case passed). After: 18 run, 0 FAIL. The
  `@SpringBootTest` context test is left out (needs config and a database). Not tried with a real client.
- Backup (`cmp` identical before the edit):
  `backend_server_algo/AUTOPILOT/scratch/backups/20261224-1845-subord/websocket/HistoricalDataWebSocketHandler.java`.
- Needs a `ws` rebuild.

## 2026-12-24 18:50-18:56 UTC, batch subord: re-init while the older snapshot query was running (edited, NOT rebuilt)
- File: the same handler. Two bugs, both older than the fix above: after a plain re-init, new live ticks were held in
  the old buffer until the old query returned; after a `latestOnly` re-init, a tick buffered for the old one could be
  sent after a newer tick.
- Fix: on re-init the old buffer's ticks go to the send lane in order, then it is closed and emptied (`flushPending`
  now clears the lists, so the old query's `finally` resends nothing).
- Test: `AUTOPILOT/scratch/subord/InFlightInitTest.java`. Before: 21 run, 2 FAIL; after: 21 run, 0 FAIL (one of the
  three new cases passed both times). Timing-based, one run each way; context test left out; no real client.
- Backup (`cmp` identical to the file before this edit):
  `backend_server_algo/AUTOPILOT/scratch/backups/20261224-1853-subord2/websocket/`. It was rebuilt from the 1845 backup
  plus the first fix (`scratch/subord/replay_edits.py`).

## 2026-12-25 ~18:00 UTC, batch ui3: re-scan by reading only, NO source edits, nothing built or run
Read `PostgresNotificationListener.java` from line 100 to the end. Nothing new and provable. BACKLOG.md edit: closed the
"immediate first catch-up retry" lead (one extra query, then 30 s spacing). No backup of that one-line note edit.

## 2026-12-25 19:33 UTC, batch ui5 - read only, NO source edits (by reading, nothing run)
`PostgresNotificationListener.java` and `HistoricalDataWebSocketHandler.java` (all, comments stripped). Nothing new
provable beyond the items already in BACKLOG.md / CLAUDE.md.

## 2026-12-25 20:35 UTC, batch listen1: read only, NO source edits
First-LISTEN path of `PostgresNotificationListener` read (see BACKLOG.md "Report only"). Nothing built or run.

## 2026-12-25 20:47 UTC, batch cachestale (edited, NOT rebuilt)
Backups: `backend_server_algo/AUTOPILOT/scratch/backups/20261225-2045-cachestale/websocket/`. Tests:
`AUTOPILOT/scratch/cachestale/` (throwaway `gradle:8.7-jdk21`, fake repository; context test left out; no database, no
real client).
1. `service/HistoricalDataService.java`, `websocket/HistoricalDataWebSocketHandler.java`: the 300 ms latest-candle
   cache could give a new `latestOnly` subscriber a row older than an update already broadcast (which it therefore never
   got; a final candle update stayed wrong until Reload). `broadcastRealTimeData` now marks the key changed before
   looking up subscribers; a cached row whose query started before that is not used. Before: 25 run, 3 FAIL; after: 25
   run, 0 FAIL (the fourth new case, unchanged keys still make one query, passed both times). Cost: a key that changed
   within the last 300 ms is queried again on subscribe (not measured).
2. `repository/HistoricalDataQueryBuilder.java`: a one-shot `filterObjects:[null]` answered `query_failed` (NPE); now
   `invalid_request`. Before: 26 run, 1 FAIL; after: 26 run, 0 FAIL.

## 2026-12-25 22:20 UTC, batch ui8: no source edits
- Stress test (mock sessions and service, throwaway `gradle:8.7-jdk21`, no resources copied, context test left out):
  3000 sessions re-subscribing, closing, some failing to send, under broadcasts: all five subscription maps end empty.
  Existing 16 tests pass. Scripts: `../../backend_server_algo/AUTOPILOT/scratch/wsrace/`.

## 2026-12-26 00:08 UTC, batch b1226: read only, NO source edits, nothing built or run
Slow or failing database angle: notification listener, data source config, repository, service. Nothing proven. The
WebSocket handler was not re-read this batch.

## 2026-12-26, batch b12260158, by reading only: nothing proven, no edit, nothing run
Read the WebSocket handler's message/subscribe path, `HistoricalDataQueryBuilder`, `FilterCriteria`, `WebSocketConfig`.

## 2026-12-26 ~02:52 UTC, batch frames: test only, no source edit
`AUTOPILOT/scratch/frames/` (throwaway `gradle:8.7-jdk21`, no resources, mock service, real handler and query builder):
odd and oversized frames (bad JSON, 5000-deep nesting, wrong-typed filters and times, over 300 filters). Nothing escaped
`handleTextMessage`, no `query_failed`; the only silent frames were `LIVE_FEED_INIT` without `latestOnly`, which by design
sends no snapshot. 16 existing tests pass.

## 2026-12-26 04:32 UTC, batch uiqa: read only, nothing proven, no edit
- Read `HistoricalDataService`, `HistoricalDataRepository`, `HistoricalDataQueryBuilder`, the `model/` classes,
  `LiveFeedDataSourceConfig`, `LiveFeedHealthIndicator`. Nothing built or run.

## 2026-12-26 11:30 UTC, batch nonerow: runtime startup / DB-outage / SIGTERM test (no edit)
Real jar built from a scratch copy (dummy DB password) + throwaway postgres:18, no network: `AUTOPILOT/scratch/sprrun/run.sh`
(T.java; delete nothing, rebuild app.jar with `scratch/spragap/build.sh`). Passed: app starts with the DB refusing
connections (health 503), turns UP ~20 s after it returns; live push works; after a mid-run outage health UP again ~10 s
and live push resumes; SIGTERM with a normal client and a second client that did not read (a blocked send was NOT
confirmed) exits in 0.3 s. The test's subscribes did not set `latestOnly`, so no snapshot query ran and no reply was expected.
Noted: (1) by reading only, a `latestOnly` subscribe whose snapshot query fails gets no reply (BACKLOG); (2) during the outage
`/actuator/health` did not answer within 60 s (two pools x 30 s connection timeout); (3) clients see close 1006 on stop.

## 2026-12-26 12:41 UTC, batch rescan: read only, nothing proven, no source edit, nothing run
`PostgresNotificationListener.java` 150-520 (stop, listen loop, NOTIFY payloads, fetch, time zone: JVM set to IST).

NOT read in batch rescan: `HistoricalDataWebSocketHandler.java` (so this was not a full re-scan).

## 2026-12-26 13:34 UTC, batch oneshot - test only, no source edit
- `AUTOPILOT/scratch/oneshot/run.sh`: jar built from the current sources (dummy password) + throwaway postgres:18, no
  network. 17 awkward one-shot queries (mixed case, null list entries, empty filter object, time range with
  filter_objects, offsets, wrong types) and one mixed-case `latestOnly` subscribe: results as expected.
- Only oddity: `from_time` "+999999999-01-01T00:00:00" answers `query_failed` rather than `invalid_request` (no real
  client sends it; not changed). A `from_time` ending in "Z" is read as IST wall-clock (Jackson default; the contract is
  naive IST).
- Closed: hung one-shot queries are bounded (10 s query timeout on both pools). By reading only: no shipped client
  re-subscribes on an open socket except after `server_busy`, so a newer snapshot overtaking older queued ticks was not
  pursued (not tested).

## 2026-12-26 15:46 UTC, batch tokcollide: read only, nothing proven, no source edit
Reconnect and catch-up error paths of `PostgresNotificationListener` (whole file). Only the already-logged `fetchChunk`
swallow case. Angle closed.
