# Spring-boot-web-socket progress (autopilot)

## Done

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
