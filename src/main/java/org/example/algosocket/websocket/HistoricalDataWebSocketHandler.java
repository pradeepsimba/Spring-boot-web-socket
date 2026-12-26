package org.example.algosocket.websocket;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.algosocket.model.FilterCriteria;
import org.example.algosocket.model.HistoricalData;
import org.example.algosocket.repository.HistoricalDataQueryBuilder;
import org.example.algosocket.service.HistoricalDataService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import com.fasterxml.jackson.core.type.TypeReference;

import java.io.IOException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

import jakarta.annotation.PreDestroy;

@Component
public class HistoricalDataWebSocketHandler extends TextWebSocketHandler {

    private static final Logger LOGGER = LoggerFactory.getLogger(HistoricalDataWebSocketHandler.class);

    /**
     * Bounds the per-session filter list. Originally justified as "so a misbehaving client can't
     * inflate broadcast scan cost" - that scan is gone now (broadcastRealTimeData does an O(1)
     * liveFeedIndex lookup, not a scan of every session's filters), so this is now purely a
     * per-connection subscription-count cap. Raised from 50 to support a ~10,000-stock universe
     * with a manageable connection count: at 50, covering 10,000 stocks needs ~750 concurrent
     * WebSocket connections from one client (see manoranjan-stratergy's _MAX_SYMBOLS_PER_WS, which
     * MUST stay paired with this value); at 300 that drops to ~125. Kept well under the whole
     * universe in one connection so a single connection drop only ever affects this many symbols'
     * live feed during its reconnect gap, not all 10,000 - still a real tradeoff, revisit with load
     * data if per-connection tick volume against SEND_BUFFER_SIZE_LIMIT_BYTES becomes a problem.
     */
    private static final int MAX_FILTER_OBJECTS = 300;

    /** Guards a session from a slow/stalled consumer: max time a send may block, and max buffered bytes. */
    private static final int SEND_TIME_LIMIT_MS = 10_000;
    private static final int SEND_BUFFER_SIZE_LIMIT_BYTES = 512 * 1024;

    private final HistoricalDataService historicalDataService;
    private final ObjectMapper objectMapper;

    // Live-feed subscription filters only. Kept separate from one-shot query criteria so a later
    // one-shot query on the same socket can't silently clobber (and thereby kill) the live feed.
    private final Map<String, FilterCriteria> liveFeedFilters = new ConcurrentHashMap<>();
    // Arrival order of LIVE_FEED_INIT messages, and the one each session is registered under: a
    // latestOnly init waits in queryExecutor's queue and must not overwrite a newer one.
    private final AtomicLong initSequence = new AtomicLong();
    private final Map<String, Long> registeredInit = new ConcurrentHashMap<>();
    // Every send for a given session goes through the SAME decorator instance so concurrent sends
    // from the broadcast thread and the WebSocket container's own dispatch thread are serialized.
    private final Map<String, ConcurrentWebSocketSessionDecorator> sessionSenders = new ConcurrentHashMap<>();
    // Reverse index: (stockname, stock_symbol, interval) -> sessions subscribed to exactly that
    // triple. broadcastRealTimeData used to scan every live session x every one of its filters
    // (O(sessions x filters) per tick) - with thousands of ticks/sec and dozens of sessions each
    // with dozens of filters, that scan dominated tick-handling cost. A tick now does one map
    // lookup instead.
    private final Map<FilterKey, CopyOnWriteArrayList<WebSocketSession>> liveFeedIndex = new ConcurrentHashMap<>();

    // broadcastRealTimeData runs on PostgresNotificationListener's single dedicated listener
    // thread. ConcurrentWebSocketSessionDecorator's SEND_TIME_LIMIT_MS only aborts a send that
    // OVERLAPS a second concurrent send to the SAME session - a lone blocking write (a dead TCP
    // peer that stopped ACKing: sleeping laptop, dropped Wi-Fi, a slow-reading client) has nothing
    // to race against and can block for however long the OS/TCP stack allows, often minutes. While
    // blocked, this was the ONE thread that drains Postgres NOTIFYs - every other live session,
    // regardless of filter, stopped receiving ticks for as long as that one client stayed stuck.
    // Sends are dispatched here instead, hash-partitioned by session id across a fixed pool of
    // single-thread bounded-queue executors (mirrors AngelOne_parallel_server's wsExecutors
    // sharding pattern) - EVERY session's sends always land on the SAME executor, so ordering
    // within one session's live feed is preserved, while different sessions run on different
    // threads so one stuck session can only ever block the (at most 1/broadcastParallelism) share
    // of sessions hashed to the same executor, never the listener thread itself.
    //
    // Deliberately NOT tied to CPU core count: a send is I/O-bound (waiting on a client's socket),
    // not CPU-bound, so running more lanes than cores costs idle threads, not CPU - and a higher
    // count shrinks the fraction of sessions any one stuck/slow client can affect. Configurable
    // (websocket.broadcast-parallelism) with a fixed default rather than Runtime.availableProcessors(),
    // so a small VM with few cores doesn't end up with a needlessly small lane count.
    private static final int DEFAULT_BROADCAST_PARALLELISM = 16;
    private static final int BROADCAST_QUEUE_CAPACITY = 5_000;
    private final AtomicLong droppedBroadcasts = new AtomicLong();
    private final int broadcastParallelism;
    private final ExecutorService[] broadcastExecutors;

    // One-shot queries (the "else" branch of handleTextMessage) used to run the DB query directly
    // on the WebSocket container's own dispatch thread. Unlike the broadcast path above, that
    // thread pool is shared across every session's incoming frames (not one dedicated thread per
    // session) - a single slow client's one-shot query blocked that thread for the query's full
    // duration, which could delay OTHER sessions' frames (including their own LIVE_FEED_INIT
    // messages) if the container's shared pool was small/saturated. Isolated onto its own bounded
    // pool with a timeout so a slow query only ever costs this session, never the dispatch pool.
    private static final int QUERY_EXECUTOR_THREADS = 4;
    private static final int QUERY_QUEUE_CAPACITY = 200;
    private static final long QUERY_TIMEOUT_MS = 15_000;
    private final ExecutorService queryExecutor = new ThreadPoolExecutor(
            QUERY_EXECUTOR_THREADS, QUERY_EXECUTOR_THREADS, 0L, TimeUnit.MILLISECONDS,
            new LinkedBlockingQueue<>(QUERY_QUEUE_CAPACITY));

    private ExecutorService[] buildBroadcastExecutors(int parallelism) {
        ExecutorService[] executors = new ExecutorService[parallelism];
        for (int i = 0; i < parallelism; i++) {
            ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                    new LinkedBlockingQueue<>(BROADCAST_QUEUE_CAPACITY));
            executor.setRejectedExecutionHandler((task, exec) -> {
                long dropped = droppedBroadcasts.incrementAndGet();
                if (dropped % 1000 == 1) {
                    LOGGER.warn("Broadcast executor queue full; dropped {} sends so far.", dropped);
                }
            });
            executors[i] = executor;
        }
        return executors;
    }

    @PreDestroy
    public void shutdownBroadcastExecutors() {
        // shutdown() alone only stops accepting NEW tasks - it doesn't wait for in-flight ones.
        // Spring's destroy-order guarantee covers bean destroy() calls, not background threads a
        // bean spawned (same reasoning as PostgresNotificationListener.stop()'s awaitTermination),
        // so without waiting here a broadcastExecutor worker can still be mid-blocking
        // sendMessage(), or a queryExecutor worker mid-DB-query, when this method returns and the
        // container proceeds to tear down the DataSource/JdbcTemplate beans out from under it.
        // Bounded so a stuck send/query can't hang shutdown indefinitely.
        for (ExecutorService executor : broadcastExecutors) {
            executor.shutdown();
        }
        queryExecutor.shutdown();
        // ONE shared deadline for all lanes + the query executor (it used to be 2 s EACH, i.e.
        // up to ~2 s x (lanes + 1) when many lanes were stuck in blocking writes - far beyond the
        // 20 s spring.lifecycle.timeout-per-shutdown-phase / 25 s compose stop_grace_period, which
        // do not bound @PreDestroy hooks). Once the budget is spent, remaining executors get
        // shutdownNow() immediately.
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(SHUTDOWN_BUDGET_SECONDS);
        for (ExecutorService executor : broadcastExecutors) {
            awaitOrForceShutdown(executor, deadlineNanos);
        }
        awaitOrForceShutdown(queryExecutor, deadlineNanos);
    }

    private static final long SHUTDOWN_BUDGET_SECONDS = 5;

    private static void awaitOrForceShutdown(ExecutorService executor, long deadlineNanos) {
        try {
            long remainingNanos = Math.max(0L, deadlineNanos - System.nanoTime());
            if (!executor.awaitTermination(remainingNanos, TimeUnit.NANOSECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private void submitSend(WebSocketSession session, String payload) {
        int idx = Math.floorMod(session.getId().hashCode(), broadcastExecutors.length);
        broadcastExecutors[idx].execute(() -> send(session, payload));
    }

    private record FilterKey(String stockname, String stockSymbol, String interval) {
        // stockname/stock_symbol normalized to uppercase on both sides of this key (client filter
        // AND broadcast data) so a client subscribing with different casing than what's actually
        // stored still matches - mirrors the Django backend's get_historical_data, which filters
        // these two case-insensitively (__iexact) and has a purpose-built expression index for it
        // (app_histori_upper_covering_idx). Without this, a client using the same mixed-case
        // values the Django API's own docstring example uses ("hdfc bank") would never receive any
        // live ticks for that filter, silently - no error, just permanent non-delivery. interval
        // stays as-is: it's a fixed lowercase token ("1m"/"5m"/"1d"), never user-typed with varying
        // case, matching Django's own exact (non-iexact) interval filter.
        private static String normalize(String s) {
            return s == null ? null : s.toUpperCase(java.util.Locale.ROOT);
        }
        static FilterKey of(FilterCriteria.FilterObject fo) {
            return new FilterKey(normalize(fo.getStockname()), normalize(fo.getStockSymbol()), fo.getInterval());
        }
        static FilterKey of(HistoricalData d) {
            return new FilterKey(normalize(d.getStockname()), normalize(d.getStockSymbol()), d.getInterval());
        }
    }

    // Convenience overload (tests, manual construction) - same default the @Value-driven
    // constructor below falls back to when the property isn't set.
    public HistoricalDataWebSocketHandler(HistoricalDataService historicalDataService, ObjectMapper objectMapper) {
        this(historicalDataService, objectMapper, DEFAULT_BROADCAST_PARALLELISM);
    }

    @Autowired
    public HistoricalDataWebSocketHandler(HistoricalDataService historicalDataService, ObjectMapper objectMapper,
                                           @Value("${websocket.broadcast-parallelism:16}") int broadcastParallelism) {
        this.historicalDataService = historicalDataService;
        this.objectMapper = objectMapper;
        this.broadcastParallelism = Math.max(2, broadcastParallelism);
        this.broadcastExecutors = buildBroadcastExecutors(this.broadcastParallelism);
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        LOGGER.info("WebSocket connection established from: {}", session.getRemoteAddress());
        sessionSenders.put(session.getId(),
                new ConcurrentWebSocketSessionDecorator(session, SEND_TIME_LIMIT_MS, SEND_BUFFER_SIZE_LIMIT_BYTES));
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) throws IOException {
        LOGGER.debug("Received message: {}", message.getPayload());
        try {
            Map<String, Object> messageMap = objectMapper.readValue(message.getPayload(), new TypeReference<>() {});

            if ("LIVE_FEED_INIT".equals(messageMap.get("type"))) {
                initLiveFeed(session, messageMap);
            } else {
                FilterCriteria filterCriteria = objectMapper.readValue(message.getPayload(), FilterCriteria.class);
                runOneShotQuery(session, filterCriteria);
            }
        } catch (Exception e) {
            LOGGER.warn("Failed to process message from session {}: {}", session.getId(), e.getMessage(), e);
            send(session, "{\"error\":\"invalid_request\"}");
        }
    }

    private void runOneShotQuery(WebSocketSession session, FilterCriteria filterCriteria) {
        try {
            CompletableFuture
                    .supplyAsync(() -> historicalDataService.getHistoricalDataAsJson(filterCriteria), queryExecutor)
                    .orTimeout(QUERY_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                    .whenCompleteAsync((json, ex) -> {
                        if (ex == null) {
                            send(session, json);
                        } else if (ex instanceof TimeoutException) {
                            LOGGER.warn("One-shot query timed out for session {}", session.getId());
                            send(session, "{\"error\":\"query_timeout\"}");
                        } else {
                            // supplyAsync wraps a task failure in CompletionException - unwrap to see
                            // the real cause.
                            Throwable cause = (ex instanceof CompletionException && ex.getCause() != null)
                                    ? ex.getCause() : ex;
                            if (cause instanceof HistoricalDataQueryBuilder.NoFilterCriteriaException
                                    || cause instanceof HistoricalDataQueryBuilder.FilterTooLargeException) {
                                // The CLIENT's request was unusable (no criteria at all, or a list over
                                // the 300 cap) - same code as every other malformed request, not a
                                // server-side query failure.
                                LOGGER.warn("One-shot query rejected for session {}: {}", session.getId(), cause.getMessage());
                                send(session, "{\"error\":\"invalid_request\"}");
                            } else {
                                LOGGER.warn("One-shot query failed for session {}: {}", session.getId(), ex.getMessage(), ex);
                                send(session, "{\"error\":\"query_failed\"}");
                            }
                        }
                    }, queryExecutor);
        } catch (RejectedExecutionException e) {
            LOGGER.warn("Query executor queue full; rejecting one-shot query for session {}", session.getId());
            send(session, "{\"error\":\"server_busy\"}");
        }
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        LOGGER.info("WebSocket connection closed from: {}", session.getRemoteAddress());
        evict(session);
    }

    public void broadcastRealTimeData(HistoricalData data) {
        historicalDataService.markChanged(data);
        List<WebSocketSession> sessions = liveFeedIndex.get(FilterKey.of(data));
        if (sessions == null || sessions.isEmpty()) return;

        String json = serializeSingleton(data);
        if (json == null) return; // serialization failed; already logged

        for (WebSocketSession session : sessions) {
            // A session still waiting for its bootstrap snapshot to be sent buffers live ticks
            // instead (see initLiveFeedTail); offer() returns false once the buffer is closed,
            // i.e. the snapshot is out and the buffered ticks were already handed to the lane.
            PendingSnapshot pending = pendingSnapshots.get(session.getId());
            if (pending != null && pending.offer(data, json)) continue;
            submitSend(session, json);
        }
    }

    private String serializeSingleton(HistoricalData data) {
        try {
            return objectMapper.writeValueAsString(List.of(data));
        } catch (Exception e) {
            LOGGER.warn("Failed to serialize real-time data: {}", e.getMessage(), e);
            return null;
        }
    }

    private void send(WebSocketSession session, String payload) {
        ConcurrentWebSocketSessionDecorator sender = sessionSenders.get(session.getId());
        if (sender == null) return; // session already evicted
        try {
            sender.sendMessage(new TextMessage(payload));
        } catch (Exception e) {
            LOGGER.warn("Failed to send message to session {}, evicting: {}", session.getId(), e.getMessage(), e);
            evict(session);
            // Evicting only drops the server-side indexes. Without closing the socket the client
            // stays connected but silently unsubscribed (zombie) and never learns it must
            // reconnect/resubscribe. (A decorator limit breach already closes the session itself;
            // the isOpen() check makes this a no-op then.)
            try {
                if (session.isOpen()) {
                    session.close(CloseStatus.SERVER_ERROR);
                }
            } catch (Exception closeEx) {
                LOGGER.debug("Closing session {} after send failure also failed: {}", session.getId(), closeEx.getMessage());
            }
        }
    }

    private void evict(WebSocketSession session) {
        // synchronized(session): evict() can run on the PG-listener thread (send() failing mid-
        // broadcast) at the same time initLiveFeed() runs on this session's own WS dispatch thread
        // (a client re-subscribing with new filters). Without a shared lock, evict()'s
        // removeFromIndex could run between initLiveFeed's liveFeedFilters.put() and its
        // addToIndex() - removeFromIndex would find nothing to remove (not indexed yet under the
        // new filter), sessionSenders.remove() would already have run, and then initLiveFeed's
        // addToIndex would still re-insert the now-dead session into liveFeedIndex with nothing
        // left to ever clean it up (no further message/close event fires on a dead socket).
        // WebSocketSession is stable for the connection's lifetime, so it's a safe lock object.
        synchronized (session) {
            FilterCriteria previous = liveFeedFilters.remove(session.getId());
            removeFromIndex(session, previous);
            sessionSenders.remove(session.getId());
            pendingSnapshots.remove(session.getId());
            registeredInit.remove(session.getId());
        }
    }

    private void addToIndex(WebSocketSession session, List<FilterCriteria.FilterObject> filterObjects) {
        for (FilterCriteria.FilterObject fo : filterObjects) {
            // compute() (not computeIfAbsent + addIfAbsent): the add must happen under the map's per-key
            // lock, otherwise a concurrent removeFromIndex can drop the just-emptied list from the map
            // between the lookup and the add, leaving this session in an orphaned list that never
            // receives ticks.
            liveFeedIndex.compute(FilterKey.of(fo), (k, sessions) -> {
                CopyOnWriteArrayList<WebSocketSession> list = sessions != null ? sessions : new CopyOnWriteArrayList<>();
                list.addIfAbsent(session);
                return list;
            });
        }
    }

    private void removeFromIndex(WebSocketSession session, FilterCriteria previous) {
        if (previous == null || previous.getFilterObjects() == null) return;
        for (FilterCriteria.FilterObject fo : previous.getFilterObjects()) {
            // computeIfPresent (not a plain get()+remove()) so removing the last session for a
            // FilterKey also drops the map entry itself - otherwise every distinct
            // (stockname, stockSymbol, interval) triple ever subscribed to leaves a permanent
            // (eventually empty) CopyOnWriteArrayList behind for the life of the process. A single
            // client repeatedly subscribing with different filter values then disconnecting is an
            // unbounded-memory growth path with no cap (MAX_FILTER_OBJECTS only bounds one
            // message's filter count, not the number of distinct filters ever seen).
            liveFeedIndex.computeIfPresent(FilterKey.of(fo), (k, sessions) -> {
                sessions.remove(session);
                return sessions.isEmpty() ? null : sessions;
            });
        }
    }

    private void initLiveFeed(WebSocketSession session, Map<String, Object> messageMap) {
        LOGGER.info("Live feed session initialized: {}", session.getId());

        Object filtersObj = messageMap.get("filters");
        if (!(filtersObj instanceof List<?> filters)) {
            // Let the caller's catch-all send {"error":"invalid_request"} instead of silently
            // registering an empty-filter session that will never receive anything.
            throw new IllegalArgumentException("LIVE_FEED_INIT requires a non-empty 'filters' list");
        }

        List<FilterCriteria.FilterObject> filterObjects = new ArrayList<>();
        for (Object filter : filters) {
            if (filterObjects.size() >= MAX_FILTER_OBJECTS) {
                LOGGER.warn("Session {} sent more than {} filters; truncating.", session.getId(), MAX_FILTER_OBJECTS);
                break;
            }
            if (filter instanceof Map<?, ?> filterMap) {
                FilterCriteria.FilterObject fo = new FilterCriteria.FilterObject();
                if (filterMap.get("stockname") != null) fo.setStockname(filterMap.get("stockname").toString());
                if (filterMap.get("stock_symbol") != null) fo.setStockSymbol(filterMap.get("stock_symbol").toString());
                if (filterMap.get("interval") != null) fo.setInterval(filterMap.get("interval").toString());
                // FilterKey.of() (used for both this session's registration and every broadcast
                // match) requires stockname+stockSymbol+interval ALL present - a real DB row never
                // has any of the three null. A filter object missing one (e.g. {} or {"interval":
                // "5m"} with no stockname/stock_symbol) can therefore never match anything; the
                // old code let it through as long as the outer 'filters' LIST was non-empty,
                // silently registering a session that would never receive a single tick.
                if (fo.getStockname() == null || fo.getStockSymbol() == null || fo.getInterval() == null) {
                    LOGGER.warn("Session {} sent an incomplete filter object (missing stockname/stock_symbol/"
                            + "interval); skipping it: {}", session.getId(), filterMap);
                    continue;
                }
                filterObjects.add(fo);
            }
        }

        if (filterObjects.isEmpty()) {
            // Non-empty 'filters' list but nothing usable in it (non-map entries, or all fields
            // blank). Don't register a session that could never match anything - surface an error.
            throw new IllegalArgumentException("LIVE_FEED_INIT 'filters' contained no valid filter objects");
        }

        boolean latestOnly = Boolean.TRUE.equals(messageMap.get("latestOnly"));
        long sequence = initSequence.incrementAndGet();
        if (latestOnly) {
            // Only THIS path touches the DB (the bootstrap-snapshot query) - the same hazard
            // runOneShotQuery was already fixed for: a reconnect storm (up to ~125 concurrent
            // LIVE_FEED_INIT{latestOnly:true} messages per LiveFeedDataSourceConfig's own sizing
            // comment) blocks the shared dispatch thread on DB round-trips plus a potentially-
            // stalled client send, delaying every OTHER session's frames. Dispatched onto
            // queryExecutor instead; ordering (snapshot fully sent before this session is
            // registered for live broadcasts - see initLiveFeedTail) is preserved by keeping both
            // steps in one task instead of racing two.
            //
            // Was unconditionally dispatching initLiveFeedTail here regardless of latestOnly -
            // the plain (non-snapshot) case does nothing but fast, in-memory registration with NO
            // I/O, so there was nothing to isolate from the dispatch thread. Deferring it to
            // queryExecutor anyway opened a real gap: a broadcast for the exact filter just
            // subscribed to could arrive and find nothing in liveFeedIndex yet (registration
            // hadn't run), silently dropping that tick for a session that, from the client's
            // perspective, had already finished subscribing. Keeping the no-DB-query path
            // synchronous (below) closes that gap and matches the original guarantee.
            try {
                queryExecutor.execute(() -> initLiveFeedTail(session, filterObjects, true, sequence));
            } catch (RejectedExecutionException e) {
                LOGGER.warn("Query executor queue full; rejecting LIVE_FEED_INIT for session {}", session.getId());
                // Nothing was changed for this session: any PREVIOUS subscription stays active
                // exactly as it was, and a session with none stays unsubscribed. retry_after_ms
                // is an additive hint - the client should resend LIVE_FEED_INIT after that delay.
                send(session, "{\"error\":\"server_busy\",\"retry_after_ms\":1000}");
            }
        } else {
            initLiveFeedTail(session, filterObjects, false, sequence);
        }
    }

    private void initLiveFeedTail(WebSocketSession session, List<FilterCriteria.FilterObject> filterObjects,
                                   boolean latestOnly, long sequence) {
        // Registration happens FIRST, but a latestOnly session is registered together with a
        // PendingSnapshot buffer: live ticks that arrive between registration and the end of the
        // snapshot send are held back and only released AFTER the snapshot has been sent. That keeps
        // the original guarantee (a client never sees a live tick before the bootstrap snapshot, so
        // an older snapshot can't overwrite a newer candle) while closing the old gap where a tick
        // broadcast between the snapshot read and a register-after-send reached nobody and was never
        // replayed. Buffered ticks the snapshot already reflects (same row id, snapshot updated_at
        // >= tick updated_at) are dropped instead of being re-sent as stale (see flushPending).
        FilterCriteria filterCriteria = new FilterCriteria();
        filterCriteria.setFilterObjects(filterObjects);
        PendingSnapshot pending = latestOnly ? new PendingSnapshot() : null;
        // synchronized(session), matching evict(): without it, an eviction triggered by an
        // unrelated broadcast's send() failure (on the PG-listener thread) could interleave with
        // this swap and get re-registered into liveFeedIndex a moment later with nothing left to
        // ever clean it up (see evict()'s comment). The sessionSenders check inside the lock closes
        // the remaining gap even for evictions that complete just BEFORE this block acquires the
        // lock (not just ones interleaved during it): if the session's already gone, don't
        // resurrect it - a message that arrived just as the connection died is already stale.
        synchronized (session) {
            if (!sessionSenders.containsKey(session.getId())) {
                return;
            }
            Long registered = registeredInit.get(session.getId());
            if (registered != null && registered > sequence) {
                return; // a newer LIVE_FEED_INIT already replaced this one while it was queued
            }
            registeredInit.put(session.getId(), sequence);
            // An older init's snapshot query may still be running: release what it buffered now, so
            // those ticks stay ahead of newer ones and this subscription is not held back by it.
            PendingSnapshot stale = pendingSnapshots.get(session.getId());
            if (stale != null) {
                flushPending(session, stale, null);
            }
            // The buffer must be visible BEFORE the session becomes visible in liveFeedIndex.
            if (pending != null) {
                pendingSnapshots.put(session.getId(), pending);
            }
            // A client re-sending LIVE_FEED_INIT on the same socket replaces its filters rather
            // than adding to them - remove the old index entries (using the filters actually
            // indexed under, not whatever the client sends this time) before indexing the new
            // ones, or a re-subscribe with a different filter set would leave the session
            // receiving ticks for both the old and new filters forever.
            FilterCriteria previous = liveFeedFilters.put(session.getId(), filterCriteria);
            removeFromIndex(session, previous);
            addToIndex(session, filterObjects);
        }

        if (pending == null) {
            return;
        }

        String snapshotJson = null;
        try {
            snapshotJson = historicalDataService.getLatestPerFilterAsJson(filterObjects);
            if (snapshotJson != null) {
                if (liveFeedFilters.get(session.getId()) == filterCriteria) {
                    send(session, snapshotJson);
                } else {
                    // Superseded: the client re-sent LIVE_FEED_INIT (or the session was evicted) while
                    // this read was in flight. This snapshot predates the newer subscription's own
                    // snapshot and could reach the client AFTER it, overwriting fresher data with
                    // stale. It was never sent, so it must not be used to de-duplicate buffered ticks.
                    LOGGER.debug("Skipping superseded bootstrap snapshot for session {}", session.getId());
                    snapshotJson = null;
                }
            }
        } catch (Exception e) {
            LOGGER.warn("Failed to send live-feed bootstrap snapshot to session {}: {}",
                    session.getId(), e.getMessage(), e);
        } finally {
            // Always release the buffer (even if the snapshot failed) so the session never stays
            // in the buffering state and silently swallows live ticks.
            flushPending(session, pending, snapshotJson);
        }
    }

    /**
     * Releases ticks buffered while the bootstrap snapshot was being read/sent, oldest first, onto
     * the session's broadcast lane, then closes the buffer so later ticks go straight to the lane.
     * Done under the buffer's lock so a concurrent broadcast either lands in the buffer (and is
     * flushed here, in order) or sees it closed and is queued on the lane after the flushed ones.
     */
    private void flushPending(WebSocketSession session, PendingSnapshot pending, String snapshotJson) {
        Map<Long, LocalDateTime> snapshotUpdatedAt = parseSnapshotUpdatedAt(snapshotJson);
        int dropped;
        synchronized (pending) {
            for (int i = 0; i < pending.rows.size(); i++) {
                if (isSupersededBySnapshot(pending.rows.get(i), snapshotUpdatedAt)) continue;
                submitSend(session, pending.payloads.get(i));
            }
            pending.closed = true;
            dropped = pending.dropped;
            // Emptied so a second flush (a re-init, then the old query finishing) resends nothing.
            pending.rows.clear();
            pending.payloads.clear();
            pending.dropped = 0;
        }
        pendingSnapshots.remove(session.getId(), pending);
        if (dropped > 0) {
            LOGGER.warn("Session {} buffered more than {} live ticks while waiting for its snapshot; dropped {}.",
                    session.getId(), MAX_PENDING_LIVE_TICKS, dropped);
        }
    }

    private static boolean isSupersededBySnapshot(HistoricalData tick, Map<Long, LocalDateTime> snapshotUpdatedAt) {
        if (tick.getId() == null || tick.getUpdatedAt() == null) return false;
        LocalDateTime snapshotTime = snapshotUpdatedAt.get(tick.getId());
        return snapshotTime != null && !tick.getUpdatedAt().isAfter(snapshotTime);
    }

    /** row id -> updated_at of the rows in the snapshot JSON; empty if it can't be parsed (then nothing is deduped). */
    private Map<Long, LocalDateTime> parseSnapshotUpdatedAt(String snapshotJson) {
        Map<Long, LocalDateTime> result = new HashMap<>();
        if (snapshotJson == null) return result;
        try {
            List<Map<String, Object>> rows = objectMapper.readValue(
                    snapshotJson, new TypeReference<List<Map<String, Object>>>() {});
            for (Map<String, Object> row : rows) {
                Object id = row.get("id");
                Object updatedAt = row.get("updated_at");
                if (id instanceof Number number && updatedAt instanceof String text) {
                    result.put(number.longValue(), LocalDateTime.parse(text));
                }
            }
        } catch (Exception e) {
            LOGGER.debug("Could not parse snapshot for de-duplication: {}", e.getMessage());
        }
        return result;
    }

    /** Max live ticks held per session while its bootstrap snapshot is outstanding. */
    private static final int MAX_PENDING_LIVE_TICKS = 2_000;

    // Sessions currently between "registered" and "snapshot sent" (latestOnly init only).
    private final Map<String, PendingSnapshot> pendingSnapshots = new ConcurrentHashMap<>();

    private static final class PendingSnapshot {
        private final List<HistoricalData> rows = new ArrayList<>();
        private final List<String> payloads = new ArrayList<>();
        private boolean closed;
        private int dropped;

        /** @return false if the buffer is already closed (caller must send directly). */
        synchronized boolean offer(HistoricalData data, String payload) {
            if (closed) return false;
            if (payloads.size() >= MAX_PENDING_LIVE_TICKS) {
                dropped++;
                return true;
            }
            rows.add(data);
            payloads.add(payload);
            return true;
        }
    }
}
