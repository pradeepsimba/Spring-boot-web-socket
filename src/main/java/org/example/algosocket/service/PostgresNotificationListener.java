package org.example.algosocket.service;

import org.example.algosocket.model.HistoricalDataRowMapper;
import org.example.algosocket.repository.HistoricalDataQueryBuilder;
import org.example.algosocket.websocket.HistoricalDataWebSocketHandler;
import org.example.algosocket.model.HistoricalData;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.ContextRefreshedEvent;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
public class PostgresNotificationListener implements Runnable, ApplicationListener<ContextRefreshedEvent> {
    private static final Logger LOGGER = LoggerFactory.getLogger(PostgresNotificationListener.class);

    private static final String FETCH_BY_IDS_SQL_PREFIX =
            HistoricalDataQueryBuilder.BASE_SELECT + " WHERE h.id IN (";

    private static final long INITIAL_BACKOFF_MS = 1_000;
    private static final long MAX_BACKOFF_MS = 30_000;
    // getNotifications(timeout) is a blocking socket read, not a periodic poll - it returns the
    // instant a NOTIFY arrives, so this value does NOT add latency to real notification delivery
    // during actual trading activity. It only bounds how long the loop can sit idle (affecting how
    // soon `running`/the keepalive check gets re-evaluated) during a genuinely quiet gap with zero
    // notifications. Lowered from 1000ms as a zero-downside safety margin, not because it was
    // actually delaying live ticks.
    private static final long NOTIFICATION_POLL_TIMEOUT_MS = 200;

    // How often, while otherwise idle inside the LISTEN poll loop, this connection is actively
    // probed for liveness. getNotifications()/LISTEN rely entirely on an I/O exception to detect a
    // dead connection - but a connection silently dropped by a NAT/firewall/load-balancer idle
    // timeout (no RST sent) produces no I/O exception at all: getNotifications() just keeps
    // returning null/empty forever, indistinguishable from a healthy-but-quiet feed. Running a
    // trivial round trip on this schedule forces that failure to surface promptly instead of never.
    private static final long KEEPALIVE_INTERVAL_MS = 30_000;

    // Hard cap on the number of rows a single post-reconnect catch-up query may return. Postgres
    // NOTIFY is fire-and-forget and not queued for a disconnected/not-yet-listening client, so any
    // insert/update that happened during a dropped connection would otherwise be silently and
    // permanently lost - this bounds that one recovery query the same way MAX_FETCH_BATCH_SIZE
    // bounds a normal notification batch, so an unusually long outage can't build one huge query.
    private static final int CATCHUP_MAX_ROWS = 5_000;

    // The writer stamps updated_at = NOW(), which is its transaction START time, not the commit time. A
    // transaction that started before the last row seen here but committed while disconnected has an
    // updated_at below the marker, so catch-up looks this much further back. Re-sent rows are read
    // fresh from the table (current state), so sending one twice is harmless.
    private static final Duration CATCHUP_OVERLAP = Duration.ofSeconds(60);

    private final HistoricalDataWebSocketHandler webSocketHandler;
    // The live-feed-dedicated pool (see LiveFeedDataSourceConfig) - NOT the main spring.datasource
    // pool JdbcTemplate uses. Supplies both this listener's one permanent LISTEN connection and
    // every parallel fetch worker's own borrowed connection (see fetchChunk).
    private final DataSource dataSource;

    // Same bound as spring.jdbc.template.query-timeout, reused here because fetchAndBroadcast uses
    // a raw JDBC PreparedStatement rather than the auto-configured JdbcTemplate that property binds
    // to - without setting it explicitly on this statement too, a stuck fetch (lock contention, a
    // long-running competing write) has no timeout at all and stalls this single-threaded listen
    // loop indefinitely, silently starving every notification behind it.
    @Value("${spring.jdbc.template.query-timeout:10}")
    private int queryTimeoutSeconds;

    // How many chunks of one NOTIFY batch may be fetched from Postgres concurrently. The DB round
    // trip used to be this pipeline's serial bottleneck: one chunk's query had to fully return
    // before the next chunk's query could even start, even though the chunks are independent reads
    // with no ordering requirement between each other (ordering only matters once results are
    // broadcast - see fetchAndBroadcast's sort). Must stay below the live-feed pool size, which
    // reserves one slot for this listener's own permanent LISTEN connection.
    @Value("${livefeed.fetch-parallelism:4}")
    private int fetchParallelism;

    private ExecutorService fetchExecutor;

    @PostConstruct
    public void initFetchExecutor() {
        fetchExecutor = Executors.newFixedThreadPool(Math.max(1, fetchParallelism));
    }

    private Thread listenerThread;
    private volatile boolean running = true;
    private volatile boolean connected = false;
    private volatile boolean triggerConfirmed = false;
    // Once the trigger/function have been confirmed present on ANY connection, skip re-running the
    // DDL on every subsequent reconnect - a transient network blip used to re-execute
    // CREATE OR REPLACE FUNCTION (invalidating dependent plan caches) and the trigger-existence
    // check/create on every single reconnect, not just at startup.
    private volatile boolean triggerEverConfirmed = false;

    public PostgresNotificationListener(HistoricalDataWebSocketHandler webSocketHandler,
                                         @Qualifier("liveFeedDataSource") DataSource dataSource) {
        this.webSocketHandler = webSocketHandler;
        this.dataSource = dataSource;
    }

    @Override
    public void onApplicationEvent(ContextRefreshedEvent event) {
        start();
    }

    public void start() {
        // ContextRefreshedEvent is documented to fire once per context refresh - normally exactly
        // once - but guard against a second listener thread ever running concurrently (some
        // Actuator/DevTools restart paths, multi-context setups) rather than assume it. Two live
        // listeners would double-broadcast every tick and double the trigger-creation race below.
        if (listenerThread != null && listenerThread.isAlive()) {
            LOGGER.warn("start() called while a listener thread is already running - ignoring.");
            return;
        }
        listenerThread = new Thread(this, "PG-Notification-Listener");
        listenerThread.setDaemon(true);
        listenerThread.start();
    }

    @PreDestroy
    public void stop() {
        running = false;
        if (listenerThread != null) {
            listenerThread.interrupt();
            // Without joining, @PreDestroy could return - and the Spring context (and its
            // DataSource) start tearing down - while this thread is still mid-listenOnce(), racing
            // a connection close against the DataSource shutting down under it. Bounded so a thread
            // stuck in a slow query doesn't hang application shutdown indefinitely.
            try {
                listenerThread.join(2_000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
        if (fetchExecutor != null) {
            fetchExecutor.shutdown();
            // Without awaiting, this method (and therefore @PreDestroy) could return while a
            // fetchChunk task is still mid-executeQuery() on a connection borrowed from
            // liveFeedDataSource - Spring's destroy-order guarantee covers bean destroy() calls,
            // not background threads a bean spawned, so the live-feed pool could be closed by the
            // container right out from under that still-running query. Bounded so a stuck fetch
            // can't hang shutdown indefinitely.
            try {
                if (!fetchExecutor.awaitTermination(2, java.util.concurrent.TimeUnit.SECONDS)) {
                    fetchExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                fetchExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Reflects whether the listener currently holds a live LISTEN connection AND successfully
     * confirmed the NOTIFY trigger exists, for health checks. Being "connected" without the
     * trigger in place (e.g. the DB role lacks CREATE privilege) means notifications will never
     * arrive even though the listener looks healthy - surface that as DOWN, not UP.
     */
    public boolean isConnected() {
        return connected && triggerConfirmed;
    }

    // Reset by listenOnce() the moment a connection is successfully established, so backoff only
    // grows across consecutive failures and starts fresh after any healthy connection. (Resetting
    // it after listenOnce() returns would be dead code: the inner loop only exits on shutdown.)
    private volatile long backoffMs = INITIAL_BACKOFF_MS;

    // Marks how far this listener has caught up: the latest updated_at it has either (a) actually
    // processed via a normal NOTIFY-driven fetch, or (b) established as a safe starting point at the
    // moment a LISTEN connection first came up (see listenOnce). Only ever read/written from this
    // listener's own single thread (run()/listenOnce()/fetchAndBroadcast() all execute serially on
    // it - fetchChunk's futures are joined before fetchAndBroadcast returns), so no synchronization
    // is needed beyond volatile visibility for isConnected()-style external reads. Null only before
    // this listener's very first successful connection, when there is nothing yet to catch up from.
    private volatile LocalDateTime lastProcessedMarker;

    /** Start of a reconnect gap whose catch-up query failed; retried every CATCHUP_RETRY_INTERVAL_MS until it succeeds. */
    private volatile LocalDateTime catchUpPendingSince;
    private static final long CATCHUP_RETRY_INTERVAL_MS = 30_000;

    @Override
    public void run() {
        while (running) {
            try {
                listenOnce();
            } catch (Throwable e) { // an Error (e.g. OOM) must not end this thread and leave the feed dead
                LOGGER.warn("PostgresNotificationListener connection lost: {}", e.getMessage(), e);
            } finally {
                connected = false;
                triggerConfirmed = false;
            }

            if (!running) break;

            LOGGER.info("Reconnecting to PostgreSQL notifications in {} ms...", backoffMs);
            if (!sleepInterruptibly(backoffMs)) break;
            backoffMs = Math.min(backoffMs * 2, MAX_BACKOFF_MS);
        }
    }

    private void listenOnce() throws Exception {
        try (Connection conn = dataSource.getConnection()) {
            triggerConfirmed = triggerEverConfirmed || createTriggerIfNeeded(conn);
            if (triggerConfirmed) {
                triggerEverConfirmed = true;
            } else {
                // LISTEN would "succeed" but no NOTIFY could ever fire, leaving a silently-dead
                // feed for the life of this connection. Throw instead so run() retries with
                // backoff - a transient permission/lock failure then self-heals on a later attempt.
                throw new IllegalStateException(
                        "NOTIFY trigger/function could not be created; retrying via reconnect loop");
            }

            PGConnection pgConn = conn.unwrap(PGConnection.class);
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("LISTEN new_historical_data");
            }
            connected = true;
            backoffMs = INITIAL_BACKOFF_MS; // healthy connection established - reset backoff
            LOGGER.info("Started listening for PostgreSQL notifications on 'new_historical_data'.");

            // Catch up on anything that changed while this listener was disconnected (network blip,
            // DB restart, dropped connection) - NOTIFY gives no queue/replay for a listener that
            // wasn't connected/listening at the time, so without this, a row inserted/updated during
            // that gap would never be broadcast at all, with no signal anything was missed. Skipped
            // only on this listener's very first-ever connection, when there is no prior marker and
            // therefore nothing yet to have missed.
            LocalDateTime catchUpSince = lastProcessedMarker;
            LocalDateTime listenEstablishedAt = LocalDateTime.now();
            boolean catchUpOk = true;
            if (catchUpSince != null) {
                catchUpOk = runCatchUp(catchUpSince);
            }
            lastProcessedMarker = listenEstablishedAt;
            // A failed catch-up query (e.g. timeout) must not lose the gap: remember where it started
            // and retry it from the loop below until it succeeds. (Keeping the OLD marker is not
            // enough - the first live NOTIFY batch moves the marker to the newest updated_at within
            // milliseconds, so the gap would be skipped anyway.)
            if (!catchUpOk && catchUpSince != null
                    && (catchUpPendingSince == null || catchUpSince.isBefore(catchUpPendingSince))) {
                catchUpPendingSince = catchUpSince;
            }
            long nextCatchUpRetryAtMs = System.currentTimeMillis() + CATCHUP_RETRY_INTERVAL_MS;

            long lastKeepAliveAtMs = System.currentTimeMillis();
            long nextTriggerCheckAtMs = lastKeepAliveAtMs + TRIGGER_RECHECK_INTERVAL_MS;
            while (running) {
                PGNotification[] notifications = pgConn.getNotifications((int) NOTIFICATION_POLL_TIMEOUT_MS);

                long nowMs = System.currentTimeMillis();
                if (nowMs - lastKeepAliveAtMs >= KEEPALIVE_INTERVAL_MS) {
                    // Forces a real round trip on this connection so a silent drop (no RST, e.g. a
                    // NAT/firewall/LB idle timeout) is detected here instead of leaving the listener
                    // believing it's still connected indefinitely with a dead feed - getNotifications()
                    // alone would keep returning null/empty forever in that scenario. isValid() issues
                    // exactly the trivial no-op round trip this is meant to be.
                    if (!conn.isValid(queryTimeoutSeconds)) {
                        throw new java.sql.SQLException(
                                "Live-feed LISTEN connection failed keepalive check (isValid returned false)");
                    }
                    lastKeepAliveAtMs = nowMs;
                }

                LocalDateTime pendingGap = catchUpPendingSince;
                if (pendingGap != null && nowMs >= nextCatchUpRetryAtMs) {
                    if (runCatchUp(pendingGap)) {
                        catchUpPendingSince = null;
                    }
                    nextCatchUpRetryAtMs = System.currentTimeMillis() + CATCHUP_RETRY_INTERVAL_MS;
                }

                if (nowMs >= nextTriggerCheckAtMs) {
                    // A dropped/rebuilt app_historical_data silently loses its trigger: LISTEN stays
                    // healthy but NOTIFY never fires again. Re-verify periodically (and recreate).
                    boolean ok = recheckTrigger(conn);
                    nextTriggerCheckAtMs = nowMs + (ok ? TRIGGER_RECHECK_INTERVAL_MS : TRIGGER_RETRY_INTERVAL_MS);
                }

                if (notifications == null || notifications.length == 0) continue;

                // LinkedHashSet, not a List: the NOTIFY trigger fires on every INSERT OR UPDATE, and
                // a single in-progress candle gets updated repeatedly as ticks arrive within its
                // interval window - same row id, many notifications, all within the same 1s poll.
                // A re-SELECT always returns that row's CURRENT state regardless of which duplicate
                // triggered it, so processing the same id more than once here is pure waste - not
                // just inefficient but the actual cause of unbounded lag growth under real trading
                // volume: with hundreds of actively-ticking (stock, interval) combos each firing
                // multiple redundant NOTIFYs per second, the un-deduplicated id list can run into
                // the thousands per poll, and this loop must fully drain the current poll's ids
                // before it can call getNotifications() again - so a growing backlog compounds
                // instead of draining, and every extra second of lag is extra staleness the
                // eventual broadcast delivers to clients (or, if a client already disconnected by
                // then, just work for nobody).
                Set<Long> ids = new LinkedHashSet<>(notifications.length);
                for (PGNotification notification : notifications) {
                    String payload = notification.getParameter();
                    LOGGER.debug("Received NOTIFY: {}", payload);
                    try {
                        ids.add(Long.parseLong(payload));
                    } catch (NumberFormatException e) {
                        LOGGER.warn("Ignoring non-numeric NOTIFY payload: {}", payload);
                    }
                }
                if (ids.isEmpty()) continue;

                fetchAndBroadcast(new ArrayList<>(ids));
            }
        }
    }

    /** How often the NOTIFY trigger is re-verified while connected; faster retry while it is missing. */
    private static final long TRIGGER_RECHECK_INTERVAL_MS = 300_000;
    private static final long TRIGGER_RETRY_INTERVAL_MS = 30_000;

    /**
     * Re-verifies (and if needed recreates) the NOTIFY trigger on the LISTEN connection. Never
     * throws and never drops the connection: while the trigger is missing and cannot be recreated
     * the health indicator reports DOWN (triggerConfirmed=false) and this is retried sooner.
     * After a successful RECREATE, rows written while NOTIFY was dead are recovered via catch-up.
     *
     * @return true if the trigger is present (or was recreated) after this call
     */
    private boolean recheckTrigger(Connection conn) {
        try {
            if (triggerExists(conn)) {
                triggerConfirmed = true;
                triggerEverConfirmed = true;
                return true;
            }
            LOGGER.warn("NOTIFY trigger 'app_historical_data_notify' is missing on app_historical_data "
                    + "(table dropped/rebuilt?) - recreating it.");
            triggerEverConfirmed = false;
            if (createTriggerIfNeeded(conn)) {
                triggerConfirmed = true;
                triggerEverConfirmed = true;
                LocalDateTime since = lastProcessedMarker;
                // Recover rows written while NOTIFY was not firing. A failed query is remembered
                // and retried by the listen loop, like a failed reconnect catch-up.
                if (since != null && !runCatchUp(since)
                        && (catchUpPendingSince == null || since.isBefore(catchUpPendingSince))) {
                    catchUpPendingSince = since;
                }
                return true;
            }
            triggerConfirmed = false;
            return false;
        } catch (Exception e) {
            LOGGER.warn("Periodic NOTIFY trigger re-check failed: {}", e.getMessage(), e);
            return false;
        }
    }

    private boolean triggerExists(Connection conn) {
        try (Statement stmt = conn.createStatement()) {
            stmt.setQueryTimeout(queryTimeoutSeconds);
            try (ResultSet rs = stmt.executeQuery(TRIGGER_EXISTS_SQL)) {
                return rs.next();
            }
        } catch (Exception e) {
            // e.g. the table does not exist at all right now - treated as "not present".
            LOGGER.warn("Could not check for the NOTIFY trigger: {}", e.getMessage());
            return false;
        }
    }

    // Scoped to THIS table (tgrelid) - matching on tgname alone could be satisfied by a same-named
    // trigger on some other table/schema, leaving app_historical_data without NOTIFY.
    private static final String TRIGGER_EXISTS_SQL =
            "SELECT 1 FROM pg_trigger WHERE tgname = 'app_historical_data_notify' "
                    + "AND tgrelid = 'app_historical_data'::regclass AND NOT tgisinternal";

    /** Above this, a batch's fetch-and-broadcast lag is logged at WARN instead of DEBUG. */
    private static final long LAG_WARN_THRESHOLD_MS = 5_000;

    // Caps the IN-clause size of any single fetch query. Unlike client-supplied filters (bounded
    // via MAX_FILTER_LIST_SIZE/MAX_FILTER_OBJECTS), the number of ids pulled out of one
    // getNotifications() poll has no cap of its own - a burst (a bulk backfill, a reconnect-
    // triggered replay hitting the trigger, a busy trading session) could hand this an arbitrarily
    // large list, building one very large single query. Chunking bounds worst-case query size
    // regardless of burst size, at the cost of a few more round trips for a big burst.
    private static final int MAX_FETCH_BATCH_SIZE = 500;

    private void fetchAndBroadcast(List<Long> ids) {
        List<List<Long>> chunks = new ArrayList<>();
        for (int start = 0; start < ids.size(); start += MAX_FETCH_BATCH_SIZE) {
            chunks.add(ids.subList(start, Math.min(start + MAX_FETCH_BATCH_SIZE, ids.size())));
        }

        // Fetch every chunk concurrently (each on its own borrowed connection - see fetchChunk).
        // The DB round trip used to be this pipeline's serial bottleneck: one chunk's query had to
        // fully return before the next chunk's query could even start, even though the chunks are
        // independent reads with no ordering requirement between each other.
        List<CompletableFuture<List<HistoricalData>>> futures = new ArrayList<>(chunks.size());
        for (List<Long> chunk : chunks) {
            futures.add(CompletableFuture.supplyAsync(() -> fetchChunk(chunk), fetchExecutor));
        }

        List<HistoricalData> rows = new ArrayList<>(ids.size());
        for (CompletableFuture<List<HistoricalData>> future : futures) {
            try {
                rows.addAll(future.join());
            } catch (Exception e) {
                LOGGER.warn("Error fetching a chunk of live data: {}", e.getMessage(), e);
            }
        }

        // Fetching out of order is fine; broadcasting out of order is not. Two rows sharing the
        // same (stockname, stock_symbol, interval) - e.g. an old candle closing and a new one
        // opening at the same interval boundary, which happens for every actively-ticking combo at
        // every minute mark - must always reach a subscribed client in the order they actually
        // happened. Sorting by id (insertion order) before broadcasting guarantees that regardless
        // of which chunk's fetch happened to finish first.
        rows.sort(Comparator.comparingLong(HistoricalData::getId));

        long maxLagMs = 0;
        LocalDateTime maxUpdatedAt = null;
        for (HistoricalData data : rows) {
            // updated_at is stamped by the writer at insert/update time, so now - updated_at
            // approximates end-to-end lag (write -> NOTIFY -> this fetch) - the metric that matters
            // for "is the live feed keeping up", not just how long this one query took.
            if (data.getUpdatedAt() != null) {
                long lagMs = Duration.between(data.getUpdatedAt(), LocalDateTime.now()).toMillis();
                if (lagMs > maxLagMs) maxLagMs = lagMs;
                if (maxUpdatedAt == null || data.getUpdatedAt().isAfter(maxUpdatedAt)) {
                    maxUpdatedAt = data.getUpdatedAt();
                }
            }
            webSocketHandler.broadcastRealTimeData(data);
        }

        // Advance the catch-up marker as normal notifications are processed (not just at connection
        // start) so that if THIS connection later drops, the next reconnect's catch-up query only
        // has to cover the true gap since the last row actually seen, rather than redoing this
        // entire (possibly hours-long) connected session's worth of already-broadcast rows.
        if (maxUpdatedAt != null && (lastProcessedMarker == null || maxUpdatedAt.isAfter(lastProcessedMarker))) {
            lastProcessedMarker = maxUpdatedAt;
        }

        if (maxLagMs > LAG_WARN_THRESHOLD_MS) {
            LOGGER.warn("Notification-to-broadcast lag reached {} ms for a batch of {} row(s) - " +
                    "the live feed may be falling behind.", maxLagMs, ids.size());
        } else {
            LOGGER.debug("Notification-to-broadcast lag: {} ms for a batch of {} row(s).", maxLagMs, ids.size());
        }
    }

    /**
     * Fetches one chunk on its own connection, borrowed from the live-feed pool - deliberately NOT
     * this listener's dedicated LISTEN connection, which must stay free to keep polling
     * notifications, and which a single JDBC Connection couldn't safely serve to concurrently
     * running fetch workers anyway.
     */
    private List<HistoricalData> fetchChunk(List<Long> ids) {
        String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
        // The start_time bounds exist purely for partition pruning. app_historical_data is range
        // partitioned by start_time (daily, per interval) and `h.id` alone is not a partition key, so
        // without them every call planned and probed ALL ~720 partitions: measured on the live DB,
        // 263 ms (202 ms of it planning) vs 10.9 ms with the bounds (25 partitions), identical rows.
        // This query was ~85% planning time and the largest single consumer of database time. A
        // live update only ever touches the current session's candles, so [yesterday, day-after-
        // tomorrow) (IST wall-clock, matching the naive column) covers everything the live writer
        // produces; the upper bound also excludes the pre-created future partitions. Candles older
        // than that window (e.g. a multi-day backfill) are no longer re-broadcast as "live".
        String sql = FETCH_BY_IDS_SQL_PREFIX + placeholders + ") AND h.start_time >= ? AND h.start_time < ?";
        java.time.LocalDate todayIst = java.time.LocalDate.now(java.time.ZoneId.of("Asia/Kolkata"));
        java.time.LocalDateTime windowStart = todayIst.minusDays(1).atStartOfDay();
        java.time.LocalDateTime windowEnd = todayIst.plusDays(2).atStartOfDay();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(queryTimeoutSeconds);
            for (int i = 0; i < ids.size(); i++) {
                ps.setLong(i + 1, ids.get(i));
            }
            ps.setObject(ids.size() + 1, windowStart);
            ps.setObject(ids.size() + 2, windowEnd);
            List<HistoricalData> result = new ArrayList<>(ids.size());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(HistoricalDataRowMapper.mapRow(rs));
                }
            }
            consecutiveFetchFailures.set(0);
            return result;
        } catch (Exception e) {
            // This borrows from the SAME liveFeedDataSource pool the LISTEN connection uses but is
            // otherwise invisible to isConnected() - a pool exhausted/stuck here would silently
            // drop every NOTIFY batch it touches while the health check kept reporting UP (the
            // LISTEN connection is a different pool slot with different failure characteristics).
            // Tracked so LiveFeedHealthIndicator can surface this failure mode too.
            lastFetchFailureAtMs = System.currentTimeMillis();
            consecutiveFetchFailures.incrementAndGet();
            LOGGER.warn("Error fetching live data for ids {}: {}", ids, e.getMessage(), e);
            return List.of();
        }
    }

    /**
     * After a (re)connect, runs one bounded query for rows whose updated_at is after {@code since}
     * and feeds the resulting ids through the same {@link #fetchAndBroadcast} path used for normal
     * notifications - see the KEEPALIVE_INTERVAL_MS/CATCHUP_MAX_ROWS javadoc above and the call site
     * in listenOnce for why this exists. Runs on a connection borrowed from the live-feed pool
     * (mirrors fetchChunk), never the dedicated LISTEN connection, which must stay free to keep
     * polling notifications.
     */
    private boolean runCatchUp(LocalDateTime since) {
        String sql = "SELECT h.id FROM app_historical_data h WHERE h.updated_at > ? "
                // Same start_time window as fetchChunk: rows outside it are never broadcast, so they must not
                // use up the row cap (a backfill during the gap pushed out the live candles).
                + "AND h.start_time >= ? AND h.start_time < ? "
                // DESC: when more than CATCHUP_MAX_ROWS rows changed, keep the MOST RECENT ones (the cap
                // warning below says "older than the N most recent may not have been recovered"). It used
                // to be ASC, which kept the oldest rows and permanently lost the newest.
                + "ORDER BY h.updated_at DESC LIMIT " + CATCHUP_MAX_ROWS;
        List<Long> ids = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(queryTimeoutSeconds);
            ps.setObject(1, since.minus(CATCHUP_OVERLAP));
            java.time.LocalDate todayIst = java.time.LocalDate.now(java.time.ZoneId.of("Asia/Kolkata"));
            ps.setObject(2, todayIst.minusDays(1).atStartOfDay());
            ps.setObject(3, todayIst.plusDays(2).atStartOfDay());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    ids.add(rs.getLong("id"));
                }
            }
        } catch (Exception e) {
            LOGGER.warn("Catch-up query for rows changed since {} failed - any updates missed while " +
                    "disconnected will NOT be recovered for this reconnect: {}", since, e.getMessage(), e);
            return false;
        }

        if (ids.isEmpty()) {
            LOGGER.info("Catch-up after reconnect: no rows changed since {}.", since);
            return true;
        }
        // The query returns newest-first; broadcast oldest-first as before.
        java.util.Collections.reverse(ids);

        if (ids.size() >= CATCHUP_MAX_ROWS) {
            LOGGER.warn("Catch-up after reconnect hit the {}-row cap for changes since {} - some missed " +
                    "updates older than the {} most recent may not have been recovered.",
                    CATCHUP_MAX_ROWS, since, CATCHUP_MAX_ROWS);
        } else {
            LOGGER.info("Catch-up after reconnect: recovering {} row(s) changed since {}.", ids.size(), since);
        }
        fetchAndBroadcast(ids);
        return true;
    }

    /** Above this many consecutive fetchChunk failures, the fetch path is reported unhealthy. */
    private static final int FETCH_FAILURE_HEALTH_THRESHOLD = 3;
    private final java.util.concurrent.atomic.AtomicInteger consecutiveFetchFailures = new java.util.concurrent.atomic.AtomicInteger();

    /**
     * A failure streak older than this with no newer failure is no longer reported. The counter is
     * only reset by a later SUCCESSFUL fetch, and in a quiet market (nights, weekends, holidays)
     * there is no fetch at all - the old logic then kept health DOWN indefinitely after a transient
     * failure. If the path is still broken, the next fetch fails again and re-reports DOWN.
     */
    private static final long FETCH_FAILURE_HEALTH_WINDOW_MS = 120_000;
    private volatile long lastFetchFailureAtMs;

    /** @return true unless the fetch path (separate from the LISTEN connection) has been failing repeatedly and recently. */
    public boolean isFetchHealthy() {
        return consecutiveFetchFailures.get() < FETCH_FAILURE_HEALTH_THRESHOLD
                || System.currentTimeMillis() - lastFetchFailureAtMs > FETCH_FAILURE_HEALTH_WINDOW_MS;
    }

    /**
     * @return true if the sleep completed normally, false if interrupted/shutting down.
     */
    private boolean sleepInterruptibly(long millis) {
        try {
            Thread.sleep(millis);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** @return true if the trigger/function were confirmed present (created now or already existed). */
    private boolean createTriggerIfNeeded(Connection conn) {
        try (Statement stmt = conn.createStatement()) {
            // Bounded: CREATE TRIGGER needs a table lock, and while it waits behind a long
            // transaction it also queues every writer's INSERT/UPDATE behind itself. Now that this
            // can run mid-session from the poll loop (recheckTrigger), an unbounded wait would also
            // freeze notification polling. On timeout the exception below makes this return false
            // and the caller retries later.
            stmt.setQueryTimeout(Math.max(queryTimeoutSeconds, 30));
            try {
                stmt.executeUpdate("""
                    CREATE OR REPLACE FUNCTION notify_new_historical_data() RETURNS trigger AS $$
                    BEGIN
                      PERFORM pg_notify('new_historical_data', NEW.id::text);
                      RETURN NEW;
                    END;
                    $$ LANGUAGE plpgsql;
                    """);
            } catch (Exception functionError) {
                // CREATE OR REPLACE needs ownership (or CREATE on the schema). If the function is
                // already there - e.g. created by another role - it is usable as-is, so carry on to
                // the trigger step instead of leaving the listener DOWN forever. Only give up when
                // the function does not exist at all.
                LOGGER.warn("Could not create/replace function notify_new_historical_data() ({}); "
                        + "checking whether it already exists.", functionError.getMessage());
                boolean functionExists;
                try (ResultSet rs = stmt.executeQuery(
                        "SELECT 1 FROM pg_proc WHERE proname = 'notify_new_historical_data'")) {
                    functionExists = rs.next();
                }
                if (!functionExists) {
                    throw functionError;
                }
            }
            stmt.executeUpdate("""
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM pg_trigger
                        WHERE tgname = 'app_historical_data_notify'
                          AND tgrelid = 'app_historical_data'::regclass
                          AND NOT tgisinternal
                    ) THEN
                        BEGIN
                            EXECUTE 'CREATE TRIGGER app_historical_data_notify AFTER INSERT OR UPDATE ON app_historical_data FOR EACH ROW EXECUTE FUNCTION notify_new_historical_data();';
                        EXCEPTION WHEN duplicate_object THEN
                            -- Another instance's connection won the race and created it between
                            -- our existence check above and this CREATE (e.g. two pods starting up
                            -- at once, or even this same app racing a fast reconnect) - the trigger
                            -- exists either way, so treat this exactly like the IF branch not
                            -- firing at all instead of surfacing it as a failure.
                            NULL;
                        END;
                    END IF;
                END$$;
                """);
            LOGGER.info("Checked/created PostgreSQL trigger for NOTIFY on app_historical_data.");
            return true;
        } catch (Exception e) {
            LOGGER.error("Error creating trigger/function - live feed notifications will NOT work " +
                    "until this is fixed (check the DB role has CREATE privilege): {}", e.getMessage(), e);
            return false;
        }
    }

}
