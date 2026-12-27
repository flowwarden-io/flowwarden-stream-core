/*
 * Copyright 2026 FlowWarden
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.flowwarden.stream.internal.reactive;

import com.mongodb.MongoCommandException;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.FullDocument;
import com.mongodb.client.model.changestream.FullDocumentBeforeChange;
import io.flowwarden.stream.DeploymentMode;
import io.flowwarden.stream.ErrorAction;
import io.flowwarden.stream.FlowWardenMetrics;
import io.flowwarden.stream.HistoryLostException;
import io.flowwarden.stream.FullDocumentBeforeChangeMode;
import io.flowwarden.stream.FullDocumentMode;
import io.flowwarden.stream.OnHistoryLost;
import io.flowwarden.stream.OperationType;
import io.flowwarden.stream.StartPosition;
import io.flowwarden.stream.core.FlowWardenStreamManager;
import io.flowwarden.stream.annotation.DeadLetterQueue;
import io.flowwarden.stream.annotation.MongoDlqOptions;
import io.flowwarden.stream.internal.DefaultChangeStreamContext;
import io.flowwarden.stream.internal.MongoTemplateRegistry;
import io.flowwarden.stream.internal.discovery.ChangeStreamDefinition;
import io.flowwarden.stream.internal.retry.RetryPolicyConfig;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;
import io.flowwarden.stream.internal.discovery.StreamRegistry;
import io.flowwarden.stream.internal.discovery.HandlerMethod;
import io.flowwarden.stream.internal.discovery.PipelineMethod;
import io.flowwarden.stream.StreamStuckException;
import io.flowwarden.stream.internal.StreamRestarter;
import io.flowwarden.stream.internal.checkpoint.HeartbeatProbe;
import io.flowwarden.stream.internal.checkpoint.HistoryLostErrors;
import io.flowwarden.stream.internal.checkpoint.LivenessGate;
import io.flowwarden.stream.internal.checkpoint.StreamLiveness;
import io.flowwarden.stream.internal.restart.RestartPolicyConfig;
import io.flowwarden.stream.internal.lock.LeaderElectionCoordinator;
import io.flowwarden.stream.spi.ChangeEventMetadata;
import io.flowwarden.stream.internal.checkpoint.CheckpointHeartbeat;
import io.flowwarden.stream.internal.checkpoint.ProcessedAnchorPolicy;
import io.flowwarden.stream.internal.checkpoint.ResumeCascade;
import io.flowwarden.stream.internal.checkpoint.ResumeContext;
import io.flowwarden.stream.internal.discovery.ReconcileMethod;
import io.flowwarden.stream.internal.checkpoint.TokenSnapshot;
import io.flowwarden.stream.spi.CheckpointStore;
import io.flowwarden.stream.spi.DlqPolicy;
import io.flowwarden.stream.spi.DlqStore;
import io.flowwarden.stream.spi.DlqStreamRegistration;
import io.flowwarden.stream.spi.FailedEvent;
import io.flowwarden.stream.spi.StopReason;
import io.flowwarden.stream.spi.StreamConfiguration;
import jakarta.annotation.PreDestroy;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.springframework.data.mongodb.core.aggregation.Aggregation;
import org.springframework.data.mongodb.core.aggregation.AggregationOperation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.mongodb.core.ChangeStreamOptions;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import reactor.core.Disposable;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.lang.reflect.InvocationTargetException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Manages Change Stream subscriptions in REACTIVE mode using
 * {@link ReactiveMongoTemplate} and Project Reactor {@code Flux}.
 *
 * <p>This class is internal and not part of the public API.</p>
 */
public class ReactiveStreamManager implements FlowWardenStreamManager {

    private static final Logger log = LoggerFactory.getLogger(ReactiveStreamManager.class);

    /**
     * How long a graceful stop waits for a processed-anchor save already in
     * flight before tearing the stream down.
     */
    private static final Duration STOP_IN_FLIGHT_SAVE_TIMEOUT = Duration.ofSeconds(5);

    /**
     * How long {@link #shutdown()} waits after disposing the cursors: the
     * server's default {@code awaitData} window (1 s) plus a margin for the
     * reply and the deferred close.
     */
    private static final Duration SHUTDOWN_CURSOR_DRAIN = Duration.ofMillis(1_200);

    private final MongoTemplateRegistry templateRegistry;
    private final ReactiveMongoTemplate defaultReactiveTemplate;
    private final StreamRegistry registry;
    private final CheckpointStore checkpointStore;
    // save() (the hot path) is invoked from event processing; count() only
    // ever runs on the stats thread (startup, periodic tick, coalesced
    // post-write refresh). The remaining read methods are cold-path API for
    // downstream consumers.
    private final DlqStore dlqWriter;
    private final LeaderElectionCoordinator leaderElection; // nullable
    private final Map<String, ReactiveStreamState> streams = new ConcurrentHashMap<>();
    private final Map<String, ProcessedAnchorPolicy> processedPolicies = new ConcurrentHashMap<>();
    private final Map<String, AtomicReference<TokenSnapshot>> latestTokens = new ConcurrentHashMap<>();
    private final Map<String, Instant> lastActivityTimes = new ConcurrentHashMap<>();
    /**
     * {@link System#nanoTime()} of the last disposal of a live cursor, or
     * {@code null} if none was disposed. Read by {@link #shutdown()}, which
     * must outlast that cursor's {@code getMore} whatever disposed it — a
     * {@code stopStream} shortly before the context closes included.
     */
    private final AtomicReference<Long> lastCursorDisposalNanos = new AtomicReference<>();
    private final Map<String, ScheduledFuture<?>> intervalTasks = new ConcurrentHashMap<>();
    private final Map<String, ScheduledFuture<?>> idleProbeTasks = new ConcurrentHashMap<>();
    private final Map<String, CheckpointHeartbeat> heartbeats = new ConcurrentHashMap<>();
    /**
     * Streams whose last generation of the current restart cycle resumed at
     * the oldest oplog entry ({@code RESUME_FROM_OPLOG_START}) and died with
     * a history-lost error before establishing a position — see the
     * imperative manager's twin field. Mutated on the death path alone: the
     * death of a {@linkplain ReactiveStreamState#proven proven} generation
     * closes the cycle and clears the entry first; an operator stop clears
     * it too.
     */
    private final Set<String> degradeOplogStart = ConcurrentHashMap.newKeySet();
    /**
     * Signature of the last runtime death of each stream within the current
     * restart cycle — a repeat logs one WARN line instead of an ERROR with
     * the stack trace; see the imperative manager's twin field. Written on
     * the death path alone and only consulted for the death of a generation
     * that never {@linkplain ReactiveStreamState#proven proved} itself.
     * Never touched by {@code subscribe()} returning (the aggregate
     * completes asynchronously) nor by any proof-of-life signal.
     */
    private final Map<String, String> lastDeathSignatures = new ConcurrentHashMap<>();
    private final ScheduledExecutorService intervalScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "fw-checkpoint-interval-reactive");
                t.setDaemon(true);
                return t;
            });
    /**
     * Dedicated single thread for heartbeat probes: bounds the concurrent
     * probe count to one per instance, prevents two probes of the same
     * stream from overlapping, provides natural backpressure (excess probes
     * queue among themselves) — and keeps blocking probe I/O off the flush
     * scheduler, so one slow probe never delays other streams' flush cadence.
     */
    private final ScheduledExecutorService probeScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "fw-heartbeat-probe-reactive");
                t.setDaemon(true);
                return t;
            });
    /**
     * Dedicated single thread for observability collection (periodic oplog
     * stats, DLQ backlog counts): unbounded backend I/O that must never ride
     * the flush scheduler (checkpoint coalescing) nor the probe thread. A
     * blocked count blocks only this thread — flushes, probes and event
     * processing keep advancing. Single-threaded on purpose: periodic
     * refreshes never overlap themselves, and fresh post-DLQ-write emits
     * serialize with them.
     */
    private final ScheduledExecutorService statsScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "fw-stats-reactive");
                t.setDaemon(true);
                return t;
            });

    /**
     * Per-stream state. The invalidate bookkeeping lives HERE, per
     * generation — see the imperative manager's twin record for the full
     * rationale (a late delivery from an old subscription must never repair,
     * terminate or classify the generation that replaced it).
     */
    private record ReactiveStreamState(
            AtomicReference<Disposable> disposableHolder,
            ChangeStreamDefinition definition,
            AtomicBoolean gracefulStop,
            AtomicReference<Throwable> lastError,
            HeartbeatProbe probe,
            AtomicReference<OperationType> pendingInvalidateCause,
            AtomicBoolean invalidatedTerminal,
            AtomicBoolean terminated,
            LivenessGate dispatchGate,
            /** This generation resumed at the oldest oplog entry (recovery not yet established). */
            AtomicBoolean oplogStartRecovery,
            /**
             * This generation's OWN cursor delivered an event — the only open
             * signal Reactor exposes. Read by this generation's death.
             */
            AtomicBoolean proven) {
    }

    /**
     * Managed resubscription after a runtime termination (cursor error or
     * unexpected completion — e.g. an invalidate): full startup path (resume
     * cascade included) with capped exponential backoff. Terminal failures
     * stop the loop and, under SINGLE_LEADER, release the lock.
     */
    private final StreamRestarter restarter =
            new StreamRestarter("fw-stream-restart-reactive", new StreamRestarter.Callbacks() {
                @Override
                public RestartPolicyConfig policyFor(String streamName) {
                    return registry.findByName(streamName)
                            .map(ChangeStreamDefinition::restartPolicyAnnotation)
                            .map(RestartPolicyConfig::fromAnnotation)
                            .orElse(RestartPolicyConfig.DEFAULTS);
                }

                @Override
                public void startStream(String streamName) {
                    ReactiveStreamManager.this.startStream(streamName);
                }

                @Override
                public boolean isInstalled(String streamName) {
                    return streams.containsKey(streamName);
                }

                @Override
                public Object installedGeneration(String streamName) {
                    return streams.get(streamName); // the ReactiveStreamState IS the generation's identity
                }

                @Override
                public void onTerminalGiveUp(String streamName) {
                    // The lease must not be renewed for a stream the loop
                    // gave up on — release it so a standby's operator at
                    // least sees the same terminal failure honestly.
                    releaseSingleLeaderLease(streamName);
                }
            });

    public ReactiveStreamManager(MongoTemplateRegistry templateRegistry,
                                  StreamRegistry registry,
                                  CheckpointStore checkpointStore,
                                  DlqStore dlqWriter,
                                  LeaderElectionCoordinator leaderElection) {
        this.templateRegistry = templateRegistry;
        this.defaultReactiveTemplate = templateRegistry.getDefaultReactiveTemplate();
        this.registry = registry;
        this.checkpointStore = checkpointStore;
        this.dlqWriter = dlqWriter;
        this.leaderElection = leaderElection;
    }

    private ReactiveMongoTemplate templateFor(ChangeStreamDefinition def) {
        return templateRegistry.resolveReactive(def.config().mongoTemplateRef());
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        registerDlqCollections();
        if (!registry.isAutoStartEnabled()) {
            log.info("FlowWarden auto-start is disabled (@EnableFlowWarden(enabled = false)): "
                    + "{} registered stream(s) stay stopped until started explicitly",
                    registry.getDefinitions().size());
            scheduleStatsRefresh();
            return;
        }
        for (ChangeStreamDefinition def : registry.getDefinitions()) {
            if (!def.config().autoStart() || !def.config().enabled()) {
                continue;
            }
            if (def.config().deploymentMode() == DeploymentMode.SINGLE_LEADER && leaderElection != null) {
                String name = def.streamName();
                leaderElection.startElection(name,
                        () -> startStream(name),
                        () -> stopStream(name));
            } else {
                startAtBoot(def.streamName());
            }
        }
        scheduleStatsRefresh();
    }

    /**
     * Boot start of an {@code ALL_INSTANCES} stream, under the same contract
     * as the leader callback of a {@code SINGLE_LEADER} stream: a failure is
     * this stream's problem, never the application's. A terminal failure
     * (the resume cascade escalated to {@code OnHistoryLost.FAIL}, or a
     * {@code @Reconcile} hook failed) is reported as {@code CRASHED} and left
     * to an operator; any other failure (backend unreachable, probe timeout)
     * is handed to the restart loop exactly like a runtime death. Either way
     * the next stream starts and the application comes up, with this stream
     * reported DOWN by the health indicator. Letting the exception escape
     * the {@code ApplicationReadyEvent} listener would instead fail the whole
     * startup and leave every following stream unstarted and unreported.
     */
    private void startAtBoot(String streamName) {
        try {
            startStream(streamName);
        } catch (HistoryLostException e) {
            log.error("Stream '{}' failed to start at boot terminally — not retried, "
                    + "operator action required: {}", streamName, e.getMessage(), e);
            emitBootCrash(streamName, e);
        } catch (RuntimeException e) {
            log.warn("Stream '{}' failed to start at boot — handing it to the restart loop: {}",
                    streamName, e.getMessage(), e);
            emitBootCrash(streamName, e);
            restarter.onRuntimeDeath(streamName, e);
        }
    }

    private void emitBootCrash(String streamName, Throwable cause) {
        try {
            FlowWardenMetrics.get().onStreamStopped(streamName, StopReason.CRASHED, cause);
        } catch (Exception metricsError) {
            log.warn("Metrics provider failed on crash signal for stream '{}': {}",
                    streamName, metricsError.getMessage());
        }
    }

    /**
     * The stream's {@code @Reconcile} hook bound to its bean, for the resume
     * cascade — {@code null} when the stream declares none.
     */
    private static ResumeCascade.ReconcileHook reconcileHookFor(ChangeStreamDefinition def) {
        ReconcileMethod hook = def.reconcileMethod();
        return hook == null ? null : ctx -> hook.invoke(def.bean(), ctx);
    }

    /**
     * Per-stream lifecycle serialization: manual starts, operator stops and
     * managed restart attempts are mutually exclusive for a given stream —
     * see the imperative manager's twin field for the full rationale.
     */
    private final Map<String, Object> lifecycleLocks = new ConcurrentHashMap<>();

    private Object lifecycleLock(String streamName) {
        return lifecycleLocks.computeIfAbsent(streamName, k -> new Object());
    }

    @Override
    public void startStream(String streamName) {
        synchronized (lifecycleLock(streamName)) {
            doStartStream(streamName);
        }
    }

    private void doStartStream(String streamName) {
        if (streams.containsKey(streamName)) {
            log.warn("Stream '{}' is already running", streamName);
            return;
        }

        ChangeStreamDefinition def = findDefinition(streamName);
        ReactiveMongoTemplate streamTemplate = templateFor(def);

        ChangeStreamOptions.ChangeStreamOptionsBuilder optionsBuilder = ChangeStreamOptions.builder();

        // Resolve the @Pipeline stages once: the main stream and the heartbeat
        // probe MUST observe the exact same pipeline documents.
        List<Document> resolvedPipeline = def.resolvePipeline();
        HeartbeatProbe probe = createHeartbeatProbe(streamTemplate, def, resolvedPipeline);

        ResumeContext resumeContext = ResumeContext.NONE;
        if (def.checkpointAnnotation() != null
                && def.checkpointAnnotation().startPosition() == StartPosition.RESUME) {
            resumeContext = ResumeCascade.resolve(streamName, def.checkpointAnnotation(),
                    checkpointStore, probe,
                    token -> isTokenValid(def.collection(), token, streamTemplate, streamName),
                    () -> getOldestOplogTimestamp(streamTemplate),
                    !degradeOplogStart.contains(streamName),
                    reconcileHookFor(def));
            if (resumeContext.seedToken() != null) {
                optionsBuilder.resumeAfter(resumeContext.seedToken());
            } else if (resumeContext.initialOperationTime() != null) {
                // The full BsonTimestamp, increment included: the oldest
                // oplog entry is (t, i ≥ 1), and (t, 0) would be rejected
                // as fallen off the oplog on every attempt.
                optionsBuilder.resumeAt(resumeContext.initialOperationTime());
            }
        }
        BsonDocument seedToken = resumeContext.seedToken();

        if (def.config().fullDocument() != FullDocumentMode.DEFAULT) {
            optionsBuilder.fullDocumentLookup(FullDocument.valueOf(def.config().fullDocument().name()));
        }
        if (def.config().fullDocumentBeforeChange() != FullDocumentBeforeChangeMode.OFF) {
            optionsBuilder.fullDocumentBeforeChangeLookup(
                    FullDocumentBeforeChange.valueOf(def.config().fullDocumentBeforeChange().name()));
        }

        if (!resolvedPipeline.isEmpty()) {
            List<AggregationOperation> ops = resolvedPipeline.stream()
                    .<AggregationOperation>map(doc -> ctx -> doc)
                    .toList();
            optionsBuilder.filter(Aggregation.newAggregation(ops));
            log.debug("Applied @Pipeline with {} stages to stream '{}'",
                    resolvedPipeline.size(), streamName);
        }

        ChangeStreamOptions options = optionsBuilder.build();

        AtomicBoolean gracefulStop = new AtomicBoolean(false);
        AtomicReference<Throwable> lastError = new AtomicReference<>();
        // The pipeline can terminate synchronously during subscribe() (e.g. a
        // synchronous aggregate error). State is therefore installed BEFORE
        // subscribing, the doFinally cleans it through the maps, and the
        // termination flag tells the code below that cleanup already ran —
        // otherwise a dead stream would keep a scheduled heartbeat forever.
        AtomicReference<Disposable> disposableHolder = new AtomicReference<>();
        // Termination flag of THIS generation — part of the state so that
        // isRunning() and the invalidate handling can flip it immediately,
        // before any repair I/O.
        AtomicBoolean terminated = new AtomicBoolean(false);

        if (seedToken != null) {
            // Seed the in-memory snapshot with the resume position so the first
            // heartbeat probe chains from it instead of waiting for an event.
            // SEED, not EVENT: a resume position is not a settlement and
            // must never be flushed as a processed anchor.
            latestTokens.computeIfAbsent(streamName, k -> new AtomicReference<>())
                    .set(new TokenSnapshot(seedToken, Instant.now(), TokenSnapshot.Source.SEED));
        }

        ReactiveStreamState state =
                new ReactiveStreamState(disposableHolder, def, gracefulStop, lastError, probe,
                        new AtomicReference<>(), new AtomicBoolean(false), terminated,
                        new LivenessGate(),
                        new AtomicBoolean(resumeContext.initialOperationTime() != null),
                        new AtomicBoolean(false));
        // The processed-anchor policy is installed before any delivery can
        // settle: the delivery path, the flush timer and the manual save
        // all serialize their writes through it.
        if (def.checkpointAnnotation() != null) {
            processedPolicies.put(streamName, new ProcessedAnchorPolicy(
                    streamName, checkpointStore, def.checkpointAnnotation().saveEveryN()));
        }
        streams.put(streamName, state);
        scheduleIntervalCheckpoint(def, probe, resumeContext, state);

        Disposable disposable = stampedForStream(streamTemplate, streamName)
                .changeStream(def.collection(), options, Document.class)
                // Single off-loop boundary around the whole synchronous
                // dispatch: @Filter evaluation, handler resolution and
                // invocation, ctx.saveCheckpointNow() and the off-pipeline
                // settlements can all reach a BLOCKING checkpoint write, and
                // none of it may run on the driver thread that delivered the
                // event — a block() there can wait on a reply that needs the
                // very thread it is blocking, wedging the cursor permanently.
                // concatMap still awaits each inner Mono, so per-stream
                // ordering is preserved. The terminal publishOn inside
                // handleEventReactive stays: a user-returned Mono may complete
                // on any scheduler, and the settlement side-effects on its
                // completion need the same blocking-safe discipline.
                .concatMap(event -> {
                    ChangeStreamDocument<Document> raw = event.getRaw();
                    if (raw == null) {
                        return Mono.empty();
                    }
                    noteGenerationProven(state);
                    // A stop in progress may be waiting for a checkpoint
                    // save before disposing: an event admitted now would be
                    // handled with no anchor to follow. Dropped unsettled —
                    // the next start delivers it.
                    if (state.gracefulStop().get()) {
                        return Mono.empty();
                    }
                    // Dispatch gate for the stuck-stream verdict, claimed
                    // HERE — on receipt, before the boundedElastic hop — so
                    // an event waiting for a worker already counts as in
                    // flight. Held for the whole dispatch (filter, handler,
                    // retries, @OnError, settlement). A generation declared
                    // stuck drops the event; the restart applies
                    // StartPosition — redelivered under RESUME, skipped
                    // under LATEST.
                    if (!state.dispatchGate().enterHandling()) {
                        return Mono.empty();
                    }
                    // Released BEFORE the terminal signal propagates
                    // (doOnTerminate / doOnCancel, not doFinally): concatMap
                    // maps the next event as soon as this one completes, and
                    // its own enterHandling() must find the gate IDLE — a
                    // doFinally would run after that mapping and drop the
                    // event. The release is tied to THIS dispatch and
                    // idempotent across the two hooks.
                    AtomicBoolean released = new AtomicBoolean(false);
                    Runnable release = () -> {
                        if (released.compareAndSet(false, true)) {
                            state.dispatchGate().exitHandling();
                        }
                    };
                    return Mono.defer(() -> handleEventReactive(raw, def, state))
                            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                            .doOnTerminate(release)
                            .doOnCancel(release);
                })
                .doOnError(e -> {
                    lastError.set(e);
                    // The cycle state is decided HERE from this generation's
                    // own proof: Reactor serializes the signals, so no event
                    // of this subscription can follow its error.
                    logRuntimeDeath(streamName, state, e);
                    if (state.proven().get()) {
                        // A proven generation closes its restart cycle.
                        degradeOplogStart.remove(streamName);
                    }
                    if (state.oplogStartRecovery().get() && HistoryLostErrors.isHistoryLost(e)) {
                        // Resumed at the oldest oplog entry and died
                        // non-resumable before establishing a position: the
                        // entry rolled over between the read and the open.
                        // The next attempt of this cycle must not lose the
                        // same race.
                        degradeOplogStart.add(streamName);
                    }
                })
                // A cursor death is a stream-level failure: it is reported
                // once, as onStreamStopped(CRASHED, cause) from doFinally —
                // never as onEventError, whose contract is a handler failure
                // with a 1-based attempt and non-null event metadata. The
                // error is swallowed here so the pipeline completes and the
                // lifecycle commit below runs.
                .onErrorResume(e -> Mono.empty())
                .doFinally(signal -> {
                    // Lock-free termination signal FIRST: a startStream
                    // holding the lifecycle lock through subscribe() must be
                    // able to observe an asynchronous termination of its own
                    // subscription before reporting it as started.
                    terminated.set(true);
                    // The lifecycle COMMIT — ownership claim, eviction,
                    // hand-off — runs inside the lock: a concurrent
                    // stopStream is either fully before it (this termination
                    // loses ownership, or sees gracefulStop) or fully after
                    // it (its cancel() finds and kills the restart the
                    // hand-off just armed). Reentrant with the synchronous
                    // doFinally of a dispose() inside doStopStream (same
                    // thread). Lifecycle first, observables after: eviction
                    // and hand-off are guaranteed regardless of any metrics
                    // provider failure.
                    synchronized (lifecycleLock(streamName)) {
                        // Generation-safe eviction: this termination only
                        // owns the shared per-name resources if ITS state is
                        // still the registered one. A late doFinally of an
                        // old subscription must never dismantle the newer
                        // generation's tokens, heartbeat or tasks — nor arm
                        // a restart over a living stream. The heartbeat is
                        // invalidated BEFORE its task is cancelled.
                        boolean owner = streams.remove(streamName, state);
                        if (owner) {
                            lastActivityTimes.remove(streamName);
                            latestTokens.remove(streamName);
                            CheckpointHeartbeat heartbeat = heartbeats.remove(streamName);
                            if (heartbeat != null) {
                                heartbeat.cancel();
                            }
                            ProcessedAnchorPolicy policy = processedPolicies.remove(streamName);
                            if (policy != null) {
                                policy.cancel();
                            }
                            ScheduledFuture<?> task = intervalTasks.remove(streamName);
                            if (task != null) {
                                task.cancel(false);
                            }
                            ScheduledFuture<?> idleTask = idleProbeTasks.remove(streamName);
                            if (idleTask != null) {
                                idleTask.cancel(false);
                            }
                        }
                        boolean graceful = gracefulStop.get();
                        try {
                            FlowWardenMetrics.get().onStreamStopped(streamName,
                                    graceful ? StopReason.GRACEFUL : StopReason.CRASHED,
                                    graceful ? null : lastError.get());
                        } catch (Exception metricsError) {
                            log.warn("Metrics provider failed on stop signal for stream '{}': {}",
                                    streamName, metricsError.getMessage());
                        }
                        if (!graceful && owner) {
                            if (deathHandoffTestHook != null) {
                                deathHandoffTestHook.run();
                            }
                            if (state.invalidatedTerminal().get()) {
                                // Rename, or invalidation under FAIL: no
                                // restart — operator action required (the
                                // invalidate marker in the checkpoint keeps
                                // later boots honest too).
                                log.error("Stream '{}' stopped terminally after invalidation — "
                                        + "no automatic restart", streamName);
                                releaseSingleLeaderLease(streamName);
                            } else {
                                // Runtime death (cursor error or unexpected
                                // completion): hand the stream to the managed
                                // resubscription loop — it re-enters the full
                                // startup path, resume cascade included, with
                                // capped exponential backoff.
                                restarter.onRuntimeDeath(streamName, lastError.get());
                            }
                        }
                    }
                })
                .subscribe(v -> { }, lateError ->
                        // The in-band path terminates through onErrorResume /
                        // doFinally; only a LATE driver signal (an async
                        // getMore callback completing after the pipeline
                        // already terminated) can reach this consumer — absorb
                        // it instead of throwing ErrorCallbackNotImplemented
                        // into Reactor's global onErrorDropped hook.
                        log.debug("Late change stream signal for '{}' after termination: {}",
                                streamName, lateError.toString()));
        disposableHolder.set(disposable);

        if (terminated.get()) {
            // Terminated during subscribe(): doFinally already evicted the
            // state installed above — do not report the stream as started.
            disposable.dispose();
            log.warn("Reactive Change Stream '{}' terminated during subscription", streamName);
            return;
        }

        // NOT the end of the restart cycle: the aggregate completes in the
        // driver's callbacks, after subscribe() returned — a refused open
        // terminates the pipeline with the state already installed. The
        // cycle closes with the death of a generation that proved itself
        // (noteGenerationProven).
        log.info("Started reactive Change Stream '{}' on collection '{}'",
                streamName, def.collection());

        FlowWardenMetrics.get().onStreamStarted(streamName, buildStreamConfiguration(def, "REACTIVE"));
    }

    /**
     * Proof that this generation's OWN cursor opened on the server: its
     * first delivered event — the only signal Reactor exposes for the main
     * cursor (the aggregate and the getMores complete inside the driver). An
     * idle generation therefore stays unproven until it delivers, which can
     * only throttle a repeat of the previous cause to one WARN line — never
     * the reverse. A heartbeat probe proves nothing: it opens its own
     * cursor. Only a proven generation closes the log-throttling cycle, at
     * its death, and only a proven generation ends the restart loop's
     * cycle: the proof is handed to the restarter, which resets its attempt
     * counter and emits {@code onStreamRestarted}. An idle resubscribed
     * generation that never delivers is <em>assumed</em> alive by the
     * restarter once it outlives the policy's {@code maxDelay} — a
     * heuristic, not a guarantee. See the imperative manager's twin method.
     *
     * <p>Fenced by generation: Reactor serializes a subscription's signals,
     * so no event of this generation can follow its error — but a newer
     * registration may already have replaced it, and the lock-free check
     * here can be overtaken by a stop, a death and a new attempt. The
     * binding guarantee is the state object passed as the generation's
     * identity, which the restarter compares under its monitor with the
     * identity it recorded when the attempt committed.</p>
     */
    private void noteGenerationProven(ReactiveStreamState state) {
        if (!state.proven().compareAndSet(false, true)) {
            return;
        }
        String streamName = state.definition().streamName();
        if (!state.terminated().get() && streams.get(streamName) == state) {
            restarter.onGenerationProven(streamName, state);
        }
    }

    /**
     * ERROR with the full stack trace on the first death of a restart cycle;
     * one WARN line for every further death with the same signature. A loop
     * of identical deaths is one problem, not one problem per attempt. The
     * death of a proven generation opens a new cycle and is logged in full
     * whatever the previous signature; only an unproven generation — its
     * open refused, or dead before its first event — can repeat it.
     */
    private void logRuntimeDeath(String streamName, ReactiveStreamState state, Throwable error) {
        String signature = HistoryLostErrors.signatureOf(error);
        String previous = state.proven().get() ? null : lastDeathSignatures.get(streamName);
        lastDeathSignatures.put(streamName, signature);
        if (signature.equals(previous)) {
            log.warn("Reactive Change Stream '{}' died again (same cause as the previous death, "
                            + "stack trace omitted): {}",
                    streamName, error.getMessage());
        } else {
            log.error("Error in reactive Change Stream '{}': {}",
                    streamName, error.getMessage(), error);
        }
    }

    /**
     * Test hook: runs inside the lifecycle-locked death section, between the
     * ownership claim and the restarter hand-off.
     */
    volatile Runnable deathHandoffTestHook;

    /** Heartbeat probe factory — package-private seam for harness tests. */
    HeartbeatProbe createHeartbeatProbe(ReactiveMongoTemplate streamTemplate, ChangeStreamDefinition def,
                                        List<Document> resolvedPipeline) {
        return new ReactiveHeartbeatProbe(streamTemplate, def, resolvedPipeline);
    }

    /**
     * Stuck verdict from the idle heartbeat (probe scheduler thread): the
     * cursor stopped delivering without the driver ever saying so. The
     * verdict becomes the generation's {@code lastError} and the pipeline is
     * disposed: its termination path, running synchronously on this thread,
     * classifies a non-graceful termination as a runtime death — crash
     * signal with the verdict as cause, generation-safe eviction, restart
     * hand-off. The driver's hung {@code getMore} is cancelled
     * asynchronously and may hold its thread until the client's socket
     * timeout.
     */
    private void declareStuck(String streamName, ReactiveStreamState state, StreamStuckException cause) {
        if (streams.get(streamName) != state || state.terminated().get()) {
            return; // stale generation, or already terminating
        }
        state.lastError().set(cause);
        log.error("Change stream cursor appears dead for stream '{}': {}", streamName, cause.getMessage());
        Disposable disposable = state.disposableHolder().get();
        if (disposable != null) {
            disposable.dispose();
            lastCursorDisposalNanos.set(System.nanoTime());
        }
    }

    @Override
    public void stopStream(String streamName) {
        // The cancel runs INSIDE the lifecycle lock: the death hand-off is
        // itself lifecycle-locked, so either a death published its restart
        // before this section (the cancel finds and kills it) or the death
        // section runs after the stop and loses its ownership claim. An
        // in-flight restart attempt holding the lock via startStream is
        // waited out, then its installed generation is torn down here — the
        // operator stop is always the last lifecycle owner.
        synchronized (lifecycleLock(streamName)) {
            restarter.cancel(streamName);
            doStopStream(streamName);
        }
    }

    private void doStopStream(String streamName) {
        // Invalidate the heartbeat and the processed policy BEFORE
        // cancelling their tasks: cancel(false) lets an in-flight tick
        // finish, and it must not write for a stream being stopped.
        CheckpointHeartbeat heartbeat = heartbeats.remove(streamName);
        if (heartbeat != null) {
            heartbeat.cancel();
        }
        // Admission closes FIRST: from here on the generation takes no new
        // event (see the concatMap gate), so the wait below cannot let the
        // cursor deliver events whose anchor would never be written.
        ReactiveStreamState stopping = streams.get(streamName);
        if (stopping != null) {
            stopping.gracefulStop().set(true);
        }
        // The processed policy is invalidated only once a write already in
        // flight has finished: the dispose() below interrupts the worker
        // blocked in the store, and the anchor of an event whose handler
        // completed would be lost — the event delivered again after a clean
        // stop. Bounded, so a hung store cannot hold the stop. The policy
        // stays registered until it is invalidated: the one dispatch
        // admitted before the gate closed still reaches it if it settles
        // during the wait.
        ProcessedAnchorPolicy stoppedPolicy = processedPolicies.get(streamName);
        if (stoppedPolicy != null) {
            if (!stoppedPolicy.cancelAfterInFlightWrite(STOP_IN_FLIGHT_SAVE_TIMEOUT)) {
                log.warn("Stopping stream '{}' with a checkpoint save still in flight after {} ms: "
                                + "the save is abandoned, its event may be delivered again on the next start",
                        streamName, STOP_IN_FLIGHT_SAVE_TIMEOUT.toMillis());
            }
            processedPolicies.remove(streamName, stoppedPolicy);
        }
        ScheduledFuture<?> task = intervalTasks.remove(streamName);
        if (task != null) {
            task.cancel(false);
        }
        ScheduledFuture<?> idleTask = idleProbeTasks.remove(streamName);
        if (idleTask != null) {
            idleTask.cancel(false);
        }
        latestTokens.remove(streamName);
        // An operator stop ends the restart cycle — including one whose
        // restart was still pending (no state installed): the next start is
        // a new cycle, its first death logged in full.
        lastDeathSignatures.remove(streamName);
        degradeOplogStart.remove(streamName);

        ReactiveStreamState state = streams.remove(streamName);
        if (state == null) {
            log.warn("Stream '{}' is not running", streamName);
            return;
        }

        lastActivityTimes.remove(streamName);

        state.gracefulStop().set(true);
        try {
            Disposable disposable = state.disposableHolder().get();
            if (disposable != null) {
                disposable.dispose();
                lastCursorDisposalNanos.set(System.nanoTime());
            }
        } catch (Exception e) {
            log.warn("Error stopping stream '{}'", streamName, e);
        }

        // onStreamStopped(GRACEFUL) is emitted by the .doFinally hook on the pipeline
        // once the dispose() above triggers the CANCEL signal. The doFinally also
        // re-runs the state evictions above (idempotent) for the crash path.
        log.info("Stopped reactive Change Stream '{}'", streamName);
    }

    @Override
    public boolean isRunning(String streamName) {
        ReactiveStreamState state = streams.get(streamName);
        if (state == null || state.terminated().get()) {
            // The terminated flag flips at invalidate recognition, BEFORE the
            // repair I/O — a stream whose cursor is gone must never report
            // RUNNING while its post-mortem repair is still in flight.
            return false;
        }
        Disposable disposable = state.disposableHolder().get();
        return disposable != null && !disposable.isDisposed();
    }

    @Override
    public Set<String> getStreamNames() {
        return registry.getStreamNames();
    }

    @Override
    public java.util.Optional<StreamConfiguration> getStreamConfiguration(String streamName) {
        return registry.findByName(streamName).map(def -> buildStreamConfiguration(def, "REACTIVE"));
    }

    @Override
    public Instant getLastEventTime(String streamName) {
        return lastActivityTimes.get(streamName);
    }

    // --- package-private diagnostic hooks (down-window observability in tests) ---

    boolean hasLatestToken(String streamName) {
        return latestTokens.containsKey(streamName);
    }

    boolean hasIntervalTask(String streamName) {
        return intervalTasks.containsKey(streamName);
    }

    boolean hasHeartbeat(String streamName) {
        return heartbeats.containsKey(streamName);
    }

    boolean isRestartPending(String streamName) {
        return restarter.isRestartPending(streamName);
    }

    /** Whether the restart loop installed a generation whose proof of life is still awaited. */
    boolean isAwaitingProof(String streamName) {
        return restarter.isAwaitingProof(streamName);
    }

    /** Whether the installed generation's own cursor is known to have opened. */
    boolean isGenerationProven(String streamName) {
        ReactiveStreamState state = streams.get(streamName);
        return state != null && state.proven().get();
    }

    /**
     * Reaction to a delivered INVALIDATE event — see the imperative
     * manager's twin method for the full rationale (terminal on rename or
     * under FAIL, marker persisted; synchronous checkpoint self-repair
     * otherwise, so the restart cascades onto a sane position instead of
     * replaying the invalidate).
     */
    /**
     * Test hook: runs after the lock-free part of the invalidate handling
     * (signal, probe) and before the lifecycle-locked repair section — the
     * TOCTOU window a stop/start can race into.
     */
    volatile Runnable invalidateRepairTestHook;

    private Mono<Void> handleInvalidate(ChangeStreamDefinition def,
                                        ChangeStreamDocument<Document> raw,
                                        ReactiveStreamState state) {
        String streamName = def.streamName();
        // Generation fencing, cheap early exit — re-checked under the
        // lifecycle lock before any shared mutation.
        if (streams.get(streamName) != state) {
            log.debug("Ignoring INVALIDATE from a previous generation of stream '{}'", streamName);
            return Mono.empty();
        }
        // The RUNNING exit comes FIRST — before any external callback and any
        // network I/O: a stream whose cursor is gone must never keep
        // reporting healthy while its post-mortem repair runs.
        state.terminated().set(true);

        OperationType cause = state.pendingInvalidateCause().get() != null
                ? state.pendingInvalidateCause().get() : OperationType.DROP;
        log.error("Watched collection invalidated for stream '{}' (cause: {})", streamName, cause);
        try {
            FlowWardenMetrics.get().onStreamInvalidated(streamName, cause);
        } catch (Exception metricsError) {
            log.warn("Metrics provider failed on invalidate signal for stream '{}': {}",
                    streamName, metricsError.getMessage());
        }

        OnHistoryLost strategy = def.checkpointAnnotation() != null
                ? def.checkpointAnnotation().onHistoryLost() : null;
        boolean terminal = cause == OperationType.RENAME || strategy == OnHistoryLost.FAIL;
        BsonDocument invalidateToken = raw.getResumeToken();
        Instant now = Instant.now();

        if (terminal) {
            state.invalidatedTerminal().set(true); // this generation's field
            if (cause == OperationType.RENAME) {
                log.error("Stream '{}' stops terminally: the watched collection was renamed — "
                        + "redeploy with @ChangeStream pointing at the new collection", streamName);
            }
        }
        if (def.checkpointAnnotation() == null) {
            return Mono.empty(); // nothing persisted — the doFinally termination follows
        }
        // The repair (probe I/O + store writes) runs off the Reactor thread;
        // the caller's concatMap awaits this Mono, so the Flux completion
        // (and the restart armed by doFinally) strictly follows the repair.
        return Mono.<Void>fromRunnable(
                        () -> repairInvalidate(streamName, def, state, terminal, invalidateToken, now))
                .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());
    }

    private void repairInvalidate(String streamName, ChangeStreamDefinition def,
                                  ReactiveStreamState state, boolean terminal,
                                  BsonDocument invalidateToken, Instant now) {
        // Slow I/O OUTSIDE the lifecycle lock.
        BsonDocument fresh = null;
        RuntimeException probeFailure = null;
        if (!terminal) {
            try {
                fresh = state.probe().initialPosition();
            } catch (RuntimeException e) {
                probeFailure = e;
            }
        }

        if (invalidateRepairTestHook != null) {
            invalidateRepairTestHook.run();
        }

        synchronized (lifecycleLock(streamName)) {
            // TOCTOU fence: a stale generation must not touch the checkpoint
            // (it would even read the NEW generation's processed token as the
            // dead-guard and legitimately clear it) or the shared snapshot.
            if (streams.get(streamName) != state) {
                log.debug("Discarding invalidate repair of a previous generation of stream '{}'",
                        streamName);
                return;
            }
            if (terminal) {
                persistInvalidateMarker(streamName, def, invalidateToken, now);
            } else if (fresh != null) {
                try {
                    BsonDocument deadProcessed = checkpointStore.findByStreamName(streamName)
                            .map(io.flowwarden.stream.spi.Checkpoint::lastProcessedToken)
                            .orElse(null);
                    checkpointStore.resetAfterHistoryLost(streamName, fresh, deadProcessed, now);
                    latestTokens.computeIfAbsent(streamName, k -> new AtomicReference<>())
                            .set(new TokenSnapshot(fresh, now, TokenSnapshot.Source.SEED));
                    log.info("Stream '{}' checkpoint self-repaired after invalidate — the restart "
                            + "will resume from a fresh certified position", streamName);
                } catch (RuntimeException e) {
                    log.warn("Post-invalidate self-repair failed for stream '{}' ({}) — falling "
                            + "back to the level-3 marker", streamName, e.getMessage());
                    persistInvalidateMarker(streamName, def, invalidateToken, now);
                }
            } else {
                log.warn("Post-invalidate self-repair probe failed for stream '{}' ({}) — falling "
                        + "back to the level-3 marker", streamName,
                        probeFailure != null ? probeFailure.getMessage() : "no position");
                persistInvalidateMarker(streamName, def, invalidateToken, now);
            }
        }
    }

    /**
     * Durable invalidate marker — see the imperative manager's twin method:
     * seen = the (unusable) invalidate token, processed cleared atomically,
     * so every future cascade escalates to level 3 regardless of strategy.
     */
    private void persistInvalidateMarker(String streamName, ChangeStreamDefinition def,
                                         BsonDocument invalidateToken, Instant now) {
        if (def.checkpointAnnotation() == null || invalidateToken == null) {
            return;
        }
        try {
            BsonDocument deadProcessed = checkpointStore.findByStreamName(streamName)
                    .map(io.flowwarden.stream.spi.Checkpoint::lastProcessedToken)
                    .orElse(null);
            checkpointStore.resetAfterHistoryLost(streamName, invalidateToken, deadProcessed, now);
        } catch (RuntimeException e) {
            log.warn("Failed to persist the invalidate marker for stream '{}': {}",
                    streamName, e.getMessage());
        }
    }

    /**
     * Under {@code SINGLE_LEADER}, stop the election so the lock is released
     * instead of being renewed for a stream that terminally gave up.
     */
    private void releaseSingleLeaderLease(String streamName) {
        ChangeStreamDefinition def = registry.findByName(streamName).orElse(null);
        if (def != null && def.config().deploymentMode() == DeploymentMode.SINGLE_LEADER
                && leaderElection != null) {
            leaderElection.stop(streamName);
        }
    }

    @PreDestroy
    public void shutdown() {
        log.info("Shutting down FlowWarden ReactiveStreamManager ({} streams)", streams.size());
        restarter.shutdown();
        if (leaderElection != null) {
            leaderElection.shutdown();
        }
        // Snapshot before iterating: a crash eviction in doFinally mutates
        // the map concurrently, and the weakly-consistent iterator could
        // then skip a live stream (leaking its subscription).
        for (String streamName : new java.util.ArrayList<>(streams.keySet())) {
            stopStream(streamName);
        }
        intervalScheduler.shutdownNow();
        probeScheduler.shutdownNow();
        statsScheduler.shutdownNow();
        awaitCursorDrain();
    }

    /**
     * Gives the cursors disposed recently — by {@link #shutdown()} itself or
     * by a {@code stopStream} just before it — the time to finish their
     * {@code getMore} in flight before the context closes the MongoDB
     * client. Waits for what is left of the drain window since the last
     * disposal: nothing if no cursor was disposed, or long enough ago.
     *
     * <p>Disposing a change stream subscription does not abort the
     * {@code getMore} already sent: the driver defers the cursor's close
     * until the server answers, which an idle {@code awaitData} cursor does
     * after one second at most (the server default — no {@code maxAwaitTime}
     * is set on the main cursor). If the client is closed first, that
     * {@code getMore} fails on its closed connection, the driver takes the
     * failure for a resumable one and tries to reopen the cursor on a closed
     * cluster: {@code IllegalStateException: state should be: open}, logged
     * at ERROR with a stack trace by the driver on every clean shutdown.
     * Seen with the 5.x driver (5.5.2); the 4.11 line does not log it.</p>
     *
     * <p>A mitigation, not a guarantee: the driver gives no signal for the
     * end of a cancelled cursor, so the wait is a fixed window sized on the
     * server's {@code awaitData} delay. A reply slower than the margin
     * (network, loaded server) can still land after the client is closed.
     * Bounded on purpose — a shutdown must not hang on a cursor. Only at
     * shutdown: as long as the context stays up, the client stays open and
     * the {@code getMore} returns normally.</p>
     */
    private void awaitCursorDrain() {
        Long disposedAt = lastCursorDisposalNanos.get();
        if (disposedAt == null) {
            return;
        }
        long remainingNanos = SHUTDOWN_CURSOR_DRAIN.toNanos() - (System.nanoTime() - disposedAt);
        if (remainingNanos <= 0) {
            return;
        }
        try {
            TimeUnit.NANOSECONDS.sleep(remainingNanos);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private Mono<Void> handleEventReactive(ChangeStreamDocument<Document> raw,
                                           ChangeStreamDefinition def,
                                           ReactiveStreamState state) {
        // The event's token is NOT published to the heartbeat snapshot here:
        // a token observed at receipt is not a safe certification chain
        // source while its handler outcome is undecided (a probe chained
        // from it could certify past an event that later fails and must be
        // redelivered). Publication happens only at terminal-safe outcomes
        // — see publishSettledToken.

        DefaultChangeStreamContext<Document> ctx = new DefaultChangeStreamContext<>(
                raw, def.streamName(), DefaultChangeStreamContext.NOOP_ACTIONS,
                templateFor(def).getConverter());

        DefaultChangeStreamContext.ContextActions actions = def.checkpointAnnotation() != null
                ? new DefaultChangeStreamContext.ContextActions() {
                    @Override
                    public void sendToDlq(String reason) {
                        DeadLetterQueue dlqAnn = def.deadLetterQueueAnnotation();
                        DlqPolicy policy = dlqAnn != null
                                ? DlqPolicy.fromAnnotation(dlqAnn)
                                : new DlqPolicy(0, true, true);
                        Document fullDocument = policy.includeOriginalDocument()
                                ? raw.getFullDocument() : null;
                        Instant expiresAt = policy.computeExpiresAt(Instant.now());
                        try {
                            dlqWriter.save(new FailedEvent(
                                    ctx.getEventId(), def.streamName(),
                                    ctx.getOperationType() != null ? ctx.getOperationType().name() : null,
                                    raw.getDocumentKey(), fullDocument,
                                    raw.getResumeToken(),
                                    new FailedEvent.ErrorInfo("ManualDlq", reason, null),
                                    ctx.getAttemptNumber(), FailedEvent.STATUS_PENDING,
                                    Instant.now(), Instant.now(), Instant.now(),
                                    expiresAt, ctx.getAllMetadata()), policy);
                            FlowWardenMetrics.get().onEventSentToDlq(def.streamName());
                        } catch (RuntimeException e) {
                            FlowWardenMetrics.get().onEventDlqFailed(def.streamName(), e);
                            log.warn("Failed to send manual DLQ event for stream '{}': {}",
                                    def.streamName(), e.getMessage(), e);
                            throw e;
                        }
                        emitDlqBacklogAsync(def.streamName());
                    }

                    @Override
                    public boolean saveCheckpointNow() {
                        if (isLifecycleEvent(ctx.getOperationType())) {
                            // A lifecycle event's token is never a usable
                            // resume position — see the imperative twin.
                            log.warn("Ignoring manual checkpoint of a {} event for stream '{}': "
                                    + "lifecycle tokens are not resume positions",
                                    ctx.getOperationType(), def.streamName());
                            return false;
                        }
                        BsonDocument token = raw.getResumeToken();
                        if (token == null) {
                            return false;
                        }
                        // A delivered token is a processed anchor — never a
                        // seen position (certified PBRTs only). The policy
                        // serializes this write against the automatic
                        // thresholds and reports whether it was CONFIRMED:
                        // a failed write stays dirty and is retried by the
                        // next settlement or timer tick.
                        ProcessedAnchorPolicy anchorPolicy =
                                processedPolicies.get(def.streamName());
                        return anchorPolicy != null
                                && anchorPolicy.saveNow(token, ctx.getClusterTime());
                    }
                }
                : DefaultChangeStreamContext.NOOP_ACTIONS;

        ctx.setActions(actions);

        ChangeEventMetadata eventMetadata = new ChangeEventMetadata(
                ctx.getEventId(),
                ctx.getOperationType(),
                ctx.getCollectionName(),
                ctx.getDocumentKey() != null ? ctx.getDocumentKey().toString() : null,
                ctx.getClusterTime(),
                ctx.getWallTime());
        FlowWardenMetrics.get().onEventReceived(def.streamName(), eventMetadata);

        OperationType opType = ctx.getOperationType();
        if (opType == OperationType.DROP || opType == OperationType.DROP_DATABASE
                || opType == OperationType.RENAME) {
            // Remember the pre-invalidate cause on THIS generation: the
            // INVALIDATE that follows carries no indication of what killed
            // the collection.
            state.pendingInvalidateCause().set(opType);
        } else if (opType == OperationType.INVALIDATE) {
            // INVALIDATE is a lifecycle-internal event: SPI signal + repair
            // or terminal classification, never dispatched to application
            // handlers. The returned Mono carries the repair off the Reactor
            // thread; concatMap sequencing guarantees the Flux completes
            // (doFinally: eviction, CRASHED, restart) only AFTER the repair
            // committed.
            return handleInvalidate(def, raw, state);
        }

        HandlerMethod handler = def.resolveHandler(opType);
        if (handler == null) {
            log.debug("No handler for {} in stream '{}'", opType, def.streamName());
            // Safe to settle inline: the concatMap dispatch boundary already
            // runs this whole method on the blocking-safe scheduler.
            publishSettledToken(def, raw, opType, ctx);
            return Mono.empty();
        }

        if (def.filterMethod() != null) {
            if (!def.filterMethod().evaluate(def.bean(), ctx)) {
                log.debug("Event filtered by @Filter in stream '{}'", def.streamName());
                publishSettledToken(def, raw, opType, ctx);
                return Mono.empty();
            }
        }

        RetryPolicyConfig retryConfig = def.retryPolicyAnnotation() != null
                ? RetryPolicyConfig.fromAnnotation(def.retryPolicyAnnotation()) : null;

        long startNanos = System.nanoTime();
        AtomicInteger attempt = new AtomicInteger(1);

        Mono<Void> pipeline = Mono.defer(() -> {
            ctx.setAttemptNumber(attempt.get());
            try {
                Document rawDoc = raw.getFullDocument();
                Object result = handler.invoke(def.bean(), ctx, rawDoc,
                        templateFor(def).getConverter(), def.config().documentType());
                if (result instanceof Mono<?> mono) {
                    return mono.then();
                }
                return Mono.empty();
            } catch (InvocationTargetException e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                return Mono.<Void>error(cause);
            } catch (IllegalAccessException e) {
                return Mono.<Void>error(e);
            }
        })
                // This source is ONE handler attempt, and retryWhen
                // re-subscribes it after each backoff from the parallel timer
                // thread — the outer dispatch boundary only covers the first
                // subscription. Carrying the hop on the attempt source itself
                // puts every invocation, initial or retried, on the
                // blocking-safe scheduler: a handler may legitimately call
                // ctx.saveCheckpointNow() (a blocking store write) on any
                // attempt.
                .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());

        // REQ-015: wrap retryWhen to consult @OnError before standard retry
        if (retryConfig != null || !def.errorHandlerResolver().isEmpty()) {
            RetryPolicyConfig rc = retryConfig;
            pipeline = pipeline
                    // Signal boundary: a user Mono may emit its error on any
                    // scheduler; the @OnError resolution below is synchronous
                    // user code and must not run on that emitting thread.
                    .publishOn(reactor.core.scheduler.Schedulers.boundedElastic())
                    .retryWhen(Retry.from(signals -> signals.flatMap(signal -> {
                Throwable ex = signal.failure();

                // Consult @OnError handler
                ErrorAction action = resolveErrorAction(def, ex, ctx);

                switch (action) {
                    case SKIP -> {
                        log.warn("@OnError SKIP for stream '{}': {}", def.streamName(), ex.getMessage());
                        FlowWardenMetrics.get().onEventError(def.streamName(), ex, false, attempt.get(), eventMetadata);
                        return Mono.<Long>error(new SkipEventException(ex));
                    }
                    case DLQ -> {
                        log.warn("@OnError DLQ for stream '{}': {}", def.streamName(), ex.getMessage());
                        FlowWardenMetrics.get().onEventError(def.streamName(), ex, false, attempt.get(), eventMetadata);
                        return Mono.<Long>error(new DlqEventException(ex));
                    }
                    case RETRY -> {
                        int current = attempt.incrementAndGet();
                        if (rc != null && current - 1 < rc.maxAttempts()) {
                            long delayMs = rc.computeDelayMillis(current - 1);
                            FlowWardenMetrics.get().onEventError(def.streamName(), ex, true, current - 1, eventMetadata);
                            return Mono.delay(java.time.Duration.ofMillis(delayMs));
                        }
                        // maxAttempts exhausted or no @RetryPolicy
                        log.warn("@OnError RETRY exhausted for stream '{}': {}", def.streamName(), ex.getMessage());
                        FlowWardenMetrics.get().onEventError(def.streamName(), ex, false, current - 1, eventMetadata);
                        return Mono.<Long>error(new DlqEventException(ex));
                    }
                    default -> {
                        // RETHROW: fall through to standard retry logic
                    }
                }

                // Standard retry logic
                int current = attempt.incrementAndGet();
                if (rc != null && rc.shouldRetry(ex, current - 1)) {
                    long delayMs = rc.computeDelayMillis(current - 1);
                    FlowWardenMetrics.get().onEventError(def.streamName(), ex, true, current - 1, eventMetadata);
                    log.warn("Retry {}/{} for stream '{}' after {}ms: {}",
                            current - 1, rc.maxAttempts(), def.streamName(),
                            delayMs, ex.getMessage());
                    return Mono.delay(java.time.Duration.ofMillis(delayMs));
                }
                return Mono.error(ex);
            })));
        }


        // The terminal settlement side-effects below perform BLOCKING store
        // I/O (the sync CheckpointStore/DlqStore SPIs over the reactive
        // driver): they must never run on a driver event-loop thread — a
        // block() there waits for a Mongo reply that may need that very
        // thread, wedging the stream (and, through the anchor policy's
        // lock, the flush timer with it). publishOn hops the completion and
        // error signals to a blocking-safe scheduler; the outer concatMap
        // still awaits this Mono, so per-stream settlement order is
        // preserved.
        return pipeline.publishOn(reactor.core.scheduler.Schedulers.boundedElastic())
                .doOnSuccess(v -> {
            long durationNanos = System.nanoTime() - startNanos;
            FlowWardenMetrics.get().onEventProcessed(def.streamName(), durationNanos, true);
            lastActivityTimes.put(def.streamName(), Instant.now());
            // Handler success is terminal: the settlement counts toward the
            // processed-anchor policy inside the publication.
            publishSettledToken(def, raw, opType, ctx);
        }).onErrorResume(e -> {
            long durationNanos = System.nanoTime() - startNanos;
            // Every error reaching this operator is terminal (SKIP, DLQ,
            // retries exhausted — retryWhen handles retries upstream; a
            // cancellation never reaches it): the event is settled, its
            // token may serve as a chain source. DLQ reserve: the DECISION
            // settles — the DLQ write below is best-effort and detached,
            // its failure is signaled but does not suspend terminality.
            publishSettledToken(def, raw, opType, ctx);

            // REQ-015: handle sentinel exceptions from @OnError decisions
            if (e instanceof SkipEventException) {
                FlowWardenMetrics.get().onEventProcessed(def.streamName(), durationNanos, false);
                return Mono.empty();
            }
            if (e instanceof DlqEventException) {
                FlowWardenMetrics.get().onEventProcessed(def.streamName(), durationNanos, false);
                int actualAttempts = retryConfig != null ? attempt.get() - 1 : attempt.get();
                sendToDlqAfterExhaustion(def, ctx, raw, e.getCause(), actualAttempts);
                return Mono.empty();
            }

            log.error("Error in handler {} for stream '{}': {}",
                    handler, def.streamName(), e.getMessage(), e);
            int actualAttempts = retryConfig != null ? attempt.get() - 1 : attempt.get();
            FlowWardenMetrics.get().onEventError(def.streamName(), e, false, actualAttempts, eventMetadata);
            FlowWardenMetrics.get().onEventProcessed(def.streamName(), durationNanos, false);
            sendToDlqAfterExhaustion(def, ctx, raw, e, actualAttempts);
            return Mono.empty();
        });
    }

    /**
     * The delivery-path entry of the processed-anchor policy: every
     * terminally settled event (handler success, {@code @Filter} rejection,
     * no matching handler, terminal skip/DLQ decision) publishes its token
     * to the heartbeat's shared snapshot and enters the stream's
     * {@link ProcessedAnchorPolicy} — whose single lock serializes the
     * count threshold with the time threshold and the manual save, and
     * whose counter only resets on a confirmed write (an already-durable
     * token, e.g. a successful manual save, resets it without counting).
     * Only called on terminal-safe outcomes — a token observed at receipt
     * is never anchorable while its handler outcome is undecided. An
     * INVALIDATE token is excluded entirely: it is not a usable resume
     * position ({@code resumeAfter} rejects it) and must never overwrite
     * the fresh position the post-invalidate self-repair just installed.
     * Lifecycle events (DROP/RENAME included) never anchor: a drop/rename
     * token would resume PAST the very event the next boot needs to replay
     * to reclassify the invalidation.
     */
    private void publishSettledToken(ChangeStreamDefinition def,
                                     ChangeStreamDocument<Document> raw,
                                     OperationType opType,
                                     DefaultChangeStreamContext<Document> ctx) {
        if (isLifecycleEvent(opType)) {
            return;
        }
        if (def.checkpointAnnotation() == null || raw.getResumeToken() == null) {
            return;
        }
        String streamName = def.streamName();
        BsonDocument token = raw.getResumeToken();
        Instant clusterTime = ctx.getClusterTime();
        latestTokens.computeIfAbsent(streamName, k -> new AtomicReference<>())
                .set(new TokenSnapshot(token, Instant.now(),
                        TokenSnapshot.Source.EVENT, clusterTime));
        ProcessedAnchorPolicy policy = processedPolicies.get(streamName);
        if (policy != null) {
            policy.onSettled(token, clusterTime);
        }
    }

    /**
     * Collection-lifecycle events (as opposed to data events). Their tokens
     * never become resume positions.
     */
    private static boolean isLifecycleEvent(OperationType opType) {
        return opType == OperationType.INVALIDATE
                || opType == OperationType.DROP
                || opType == OperationType.DROP_DATABASE
                || opType == OperationType.RENAME;
    }

    // --- REQ-015: sentinel exceptions for @OnError decisions in reactive pipeline ---

    private static final class SkipEventException extends RuntimeException {
        SkipEventException(Throwable cause) { super(cause); }
    }

    private static final class DlqEventException extends RuntimeException {
        DlqEventException(Throwable cause) { super(cause); }
    }

    private ErrorAction resolveErrorAction(ChangeStreamDefinition def, Throwable cause,
                                            DefaultChangeStreamContext<?> ctx) {
        if (def.errorHandlerResolver().isEmpty()) {
            return ErrorAction.RETHROW;
        }
        return def.errorHandlerResolver()
                .resolveAndInvoke(def.bean(), cause, ctx)
                .orElse(ErrorAction.RETHROW);
    }

    private void sendToDlqAfterExhaustion(ChangeStreamDefinition def,
                                             DefaultChangeStreamContext<Document> ctx,
                                             ChangeStreamDocument<Document> raw,
                                             Throwable cause,
                                             int attempt) {
        DeadLetterQueue dlqAnn = def.deadLetterQueueAnnotation();
        if (dlqAnn == null || !dlqAnn.enabled()) {
            return;
        }
        try {
            DlqPolicy policy = DlqPolicy.fromAnnotation(dlqAnn);
            Instant now = Instant.now();
            Document fullDocument = policy.includeOriginalDocument() ? raw.getFullDocument() : null;
            String stackTrace = policy.includeStackTrace() ? getStackTrace(cause) : null;

            FailedEvent failedEvent = new FailedEvent(
                    ctx.getEventId(), def.streamName(),
                    ctx.getOperationType() != null ? ctx.getOperationType().name() : null,
                    raw.getDocumentKey(), fullDocument,
                    raw.getResumeToken(),
                    new FailedEvent.ErrorInfo(cause.getClass().getName(), cause.getMessage(), stackTrace),
                    attempt, FailedEvent.STATUS_PENDING,
                    now, now, now,
                    policy.computeExpiresAt(now), ctx.getAllMetadata());

            // DlqStore.save() uses blocking I/O, so schedule it off the reactive thread
            Mono.fromRunnable(() -> dlqWriter.save(failedEvent, policy))
                    .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                    .doOnSuccess(v -> {
                        FlowWardenMetrics.get().onEventSentToDlq(def.streamName());
                        log.info("Event sent to DLQ for stream '{}'", def.streamName());
                        emitDlqBacklogAsync(def.streamName());
                    })
                    .doOnError(e -> {
                        FlowWardenMetrics.get().onEventDlqFailed(def.streamName(), e);
                        log.error("Failed to send event to DLQ for stream '{}': {}",
                                def.streamName(), e.getMessage(), e);
                    })
                    .subscribe();
        } catch (Exception e) {
            log.error("Failed to send event to DLQ for stream '{}': {}", def.streamName(), e.getMessage(), e);
        }
    }

    /**
     * Announces every DLQ-enabled stream to the {@code DlqStore} bean through
     * the SPI startup hook, whatever its concrete type — a composite or a
     * decorator forwards it to the Mongo store it wraps, which binds the
     * stream to its {@code @MongoDlqOptions} collection and creates the TTL
     * index there. A hook that throws is logged and skipped: the stream
     * still starts.
     */
    private void registerDlqCollections() {
        for (ChangeStreamDefinition def : registry.getDefinitions()) {
            DeadLetterQueue dlqAnn = def.deadLetterQueueAnnotation();
            if (dlqAnn == null) {
                continue;
            }
            MongoDlqOptions opts = def.mongoDlqOptionsAnnotation();
            String collection = opts != null ? opts.collection() : "";
            DlqStreamRegistration registration = new DlqStreamRegistration(
                    def.streamName(), DlqPolicy.fromAnnotation(dlqAnn), collection);
            try {
                dlqWriter.onStreamRegistered(registration);
            } catch (Exception e) {
                log.warn("DlqStore {} failed to register stream '{}' (collection hint '{}'): {}",
                        dlqWriter.getClass().getName(), def.streamName(), collection,
                        e.getMessage(), e);
            }
        }
    }

    private static String getStackTrace(Throwable t) {
        StringWriter sw = new StringWriter();
        t.printStackTrace(new PrintWriter(sw));
        return sw.toString();
    }

    private void scheduleIntervalCheckpoint(ChangeStreamDefinition def,
                                            HeartbeatProbe probe,
                                            ResumeContext resumeContext,
                                            ReactiveStreamState state) {
        if (def.checkpointAnnotation() == null) {
            return;
        }
        int flushSeconds = def.checkpointAnnotation().saveIntervalSeconds();
        int idleSeconds = def.checkpointAnnotation().idleHeartbeatIntervalSeconds();
        boolean needsEstablishmentChain = resumeContext.initialOperationTime() != null;
        if (flushSeconds <= 0 && idleSeconds <= 0 && !needsEstablishmentChain) {
            // No periodic policy AND no pending recovery transition: nothing
            // to schedule. The establishment chain, when needed, runs even
            // with both periodic policies opted out.
            return;
        }
        String streamName = def.streamName();
        // Two independent cadences on two separate threads, one per anchor:
        // - flush (saveIntervalSeconds, flush scheduler): the time threshold
        //   of the processed-anchor policy — dirty-only write coalescing, no
        //   cursor, never blocking (the count threshold lives on the
        //   delivery path, see publishSettledToken);
        // - idle heartbeat (idleHeartbeatIntervalSeconds, probe scheduler):
        //   probe-based oplog rollover protection when the main cursor goes
        //   quiet — the sole writer of lastSeenToken, PBRT-only.
        // Everything derives from the cascade's ResumeContext — no store
        // re-read, so scheduling cannot fail after the state is installed.
        CheckpointHeartbeat heartbeat = new CheckpointHeartbeat(
                streamName, checkpointStore, probe,
                () -> latestTokens.computeIfAbsent(streamName, k -> new AtomicReference<>()),
                resumeContext.allowPersistedFallback(),
                Duration.ofSeconds(idleSeconds),
                resumeContext.initialOperationTime(),
                resumeContext.deadProcessedToken(),
                processedPolicies.get(streamName),
                def.checkpointAnnotation().stuckAfterProbes(),
                new StreamLiveness() {
                    @Override
                    public boolean claimStuck() {
                        return state.dispatchGate().claimStuck();
                    }

                    @Override
                    public void onStuck(StreamStuckException cause) {
                        declareStuck(streamName, state, cause);
                    }

                    @Override
                    public boolean beginRepair() {
                        return state.dispatchGate().enterRepair();
                    }

                    @Override
                    public void endRepair() {
                        state.dispatchGate().exitRepair();
                    }
                });
        heartbeats.put(streamName, heartbeat);
        if (flushSeconds > 0) {
            intervalTasks.put(streamName, intervalScheduler.scheduleAtFixedRate(
                    heartbeat::flushTick, flushSeconds, flushSeconds, TimeUnit.SECONDS));
        }
        if (idleSeconds > 0) {
            // Short check cadence keeps the configured threshold an actual
            // bound (the probe fires at most a few seconds after idleness
            // elapses); the heartbeat itself spaces probes a full interval
            // apart. Jittered initial delay (within one check period, never
            // beyond the bound) desynchronizes streams started together.
            long checkSeconds = Math.min(idleSeconds, IDLE_CHECK_PERIOD_SECONDS);
            long initialDelay = 1 + ThreadLocalRandom.current().nextLong(0, checkSeconds);
            idleProbeTasks.put(streamName, probeScheduler.scheduleAtFixedRate(
                    heartbeat::idleTick, initialDelay, checkSeconds, TimeUnit.SECONDS));
        }
        if (needsEstablishmentChain) {
            // Transient establishment chain: immediate certification attempt,
            // then bounded retries until a durable position exists
            // (OPLOG_START recovery). Independent of both periodic policies —
            // opting out of them must never disable a correction the
            // recovery depends on.
            scheduleEstablishmentAttempt(heartbeat, 0);
        } else if (idleSeconds > 0) {
            // Async diagnostic probe: an incompatible probe pipeline surfaces
            // shortly after start (WARN + onHeartbeatProbeFailed) instead of
            // an idle-interval later.
            probeScheduler.execute(heartbeat::probeNow);
        }
    }

    private static final long IDLE_CHECK_PERIOD_SECONDS = 5;
    private static final long ESTABLISHMENT_RETRY_SECONDS = 5;

    private void scheduleEstablishmentAttempt(CheckpointHeartbeat heartbeat, long delaySeconds) {
        try {
            probeScheduler.schedule(() -> {
                heartbeat.probeNow();
                if (heartbeat.isActive() && heartbeat.needsEstablishment()) {
                    scheduleEstablishmentAttempt(heartbeat, ESTABLISHMENT_RETRY_SECONDS);
                }
            }, delaySeconds, TimeUnit.SECONDS);
        } catch (java.util.concurrent.RejectedExecutionException e) {
            // Scheduler shut down — the stream is going away with it.
        }
    }

    /**
     * Test seam + stamping point: the subscription goes through a template
     * whose database factory stamps comment "flowwarden:&lt;stream&gt;" on
     * the change stream cursor for $currentOp attribution — Spring Data
     * exposes no comment option, so the stamp rides the only object the
     * cursor is created from. Same converter, so mapping is untouched.
     */
    ReactiveMongoTemplate stampedForStream(ReactiveMongoTemplate template, String streamName) {
        return new ReactiveMongoTemplate(
                io.flowwarden.stream.internal.CursorCommentStamping.stamp(
                        template.getMongoDatabaseFactory(),
                        io.flowwarden.stream.internal.CursorCommentStamping.commentFor(streamName)),
                template.getConverter());
    }

    boolean isTokenValid(String collection, BsonDocument token, ReactiveMongoTemplate template,
                         String streamName) {
        // The validation cursor goes through Spring Data too — stamp it via
        // a decorated template, same mechanism as the main cursor.
        ReactiveMongoTemplate probeTemplate = new ReactiveMongoTemplate(
                io.flowwarden.stream.internal.CursorCommentStamping.stamp(
                        template.getMongoDatabaseFactory(),
                        io.flowwarden.stream.internal.CursorCommentStamping
                                .validationCommentFor(streamName)),
                template.getConverter());
        try {
            probeTemplate
                    .changeStream(collection,
                            ChangeStreamOptions.builder().resumeAfter(token).build(),
                            Document.class)
                    .next()
                    .timeout(java.time.Duration.ofMillis(500))
                    .onErrorResume(java.util.concurrent.TimeoutException.class, e -> Mono.empty())
                    .block(java.time.Duration.ofSeconds(2));
            return true;
        } catch (Exception e) {
            // Any error from the resume probe means the token is not usable.
            // Common codes: 286 (ChangeStreamHistoryLost), 136 (CappedPositionLost),
            //               280 (ChangeStreamFatalError)
            Throwable cause = e;
            while (cause != null) {
                if (cause instanceof MongoCommandException mce) {
                    log.debug("Resume token validation failed for collection '{}' with error code {}: {}",
                            collection, mce.getErrorCode(), mce.getMessage());
                    return false;
                }
                cause = cause.getCause();
            }
            // Not a MongoCommandException — re-throw (transient network error, timeout, etc.)
            throw e instanceof RuntimeException re ? re : new RuntimeException(e);
        }
    }

    private BsonTimestamp getOldestOplogTimestamp(ReactiveMongoTemplate template) {
        Document oldestEntry = template.getMongoDatabaseFactory()
                .getMongoDatabase("local")
                .flatMapMany(db -> db.getCollection("oplog.rs")
                        .find()
                        .sort(new Document("$natural", 1))
                        .limit(1))
                .next()
                .block(java.time.Duration.ofSeconds(5));
        if (oldestEntry == null) {
            throw new IllegalStateException("oplog.rs is empty or not accessible");
        }
        return oldestEntry.get("ts", BsonTimestamp.class);
    }

    private ChangeStreamDefinition findDefinition(String streamName) {
        return registry.findByName(streamName)
                .orElseThrow(() -> new IllegalArgumentException(
                        "No @ChangeStream definition found for stream: " + streamName));
    }

    private StreamConfiguration buildStreamConfiguration(ChangeStreamDefinition def, String mode) {
        StreamConfiguration.CheckpointConfig cpConfig = null;
        if (def.checkpointAnnotation() != null) {
            var cp = def.checkpointAnnotation();
            cpConfig = new StreamConfiguration.CheckpointConfig(
                    cp.saveEveryN(), cp.saveIntervalSeconds(),
                    cp.idleHeartbeatIntervalSeconds(), cp.stuckAfterProbes(),
                    cp.startPosition().name(), cp.onHistoryLost().name());
        }

        StreamConfiguration.RetryConfig retryConfig = null;
        if (def.retryPolicyAnnotation() != null) {
            var rp = def.retryPolicyAnnotation();
            retryConfig = new StreamConfiguration.RetryConfig(
                    rp.maxAttempts(), rp.initialDelay(), rp.maxDelay(),
                    rp.multiplier(), rp.jitter());
        }

        StreamConfiguration.DlqConfig dlqConfig = null;
        if (def.deadLetterQueueAnnotation() != null) {
            var dlq = def.deadLetterQueueAnnotation();
            dlqConfig = new StreamConfiguration.DlqConfig(
                    dlq.enabled(), dlq.retentionDays(),
                    dlq.includeOriginalDocument(), dlq.includeStackTrace());
        }

        // External modules (e.g., flowwarden-javers) can override handler names via metadata
        Object metadataHandlers = def.metadata() != null ? def.metadata().get("handlers") : null;
        java.util.List<String> handlers;
        if (metadataHandlers instanceof java.util.List<?> mh) {
            handlers = mh.stream().map(Object::toString).toList();
        } else {
            handlers = new java.util.ArrayList<>(def.typedHandlers().keySet().stream()
                    .map(Enum::name).sorted().toList());
            if (def.onChangeHandler() != null) {
                handlers.add("ON_CHANGE");
            }
        }

        // Resolve the actual database name: annotation value takes precedence,
        // otherwise resolve from the ReactiveMongoTemplate bean
        String database = def.database();
        String templateRef = def.config().mongoTemplateRef();
        if ((database == null || database.isEmpty()) && templateRef != null && !templateRef.isEmpty()) {
            database = templateFor(def).getMongoDatabaseFactory()
                    .getMongoDatabase().map(db -> db.getName()).block();
        }

        return new StreamConfiguration(
                def.streamName(), def.collection(), database, mode, def.zone(),
                templateRef,
                cpConfig, retryConfig, dlqConfig, handlers,
                def.config().deploymentMode().name());
    }

    private static final long OPLOG_REFRESH_INTERVAL_SECONDS = 60;

    /**
     * Pushes the standing DLQ backlog gauge for every DLQ-enabled stream —
     * whether or not the stream currently runs, its backlog stays
     * console-relevant. Best-effort per stream; a store that cannot count
     * (negative) emits nothing rather than a lying zero.
     */
    private void collectDlqBacklogs() {
        for (ChangeStreamDefinition def : registry.getDefinitions()) {
            DeadLetterQueue dlqAnn = def.deadLetterQueueAnnotation();
            if (dlqAnn == null || !dlqAnn.enabled()) {
                continue;
            }
            emitDlqBacklog(def.streamName());
        }
    }

    private final Map<String, AtomicBoolean> backlogEmitScheduled = new ConcurrentHashMap<>();
    private final Map<String, AtomicBoolean> backlogEmitDirty = new ConcurrentHashMap<>();

    /**
     * Fresh backlog gauge right after a successful DLQ write, submitted to
     * the stats thread: the count is unbounded backend I/O and must never
     * hold up the event-processing path — the DLQ entry is already durable.
     *
     * <p>Coalesced per stream: at most one count queued or running, plus a
     * dirty bit granting exactly one more pass when a write lands during an
     * active count. A blocked backend therefore costs a bounded queue (one
     * task per stream, not one per write) and its return triggers one
     * catch-up count, not one per missed write — while the LAST state is
     * always eventually published. Each pass runs as its own task so a
     * write flood never monopolizes the stats thread.</p>
     */
    private void emitDlqBacklogAsync(String streamName) {
        AtomicBoolean scheduled =
                backlogEmitScheduled.computeIfAbsent(streamName, k -> new AtomicBoolean());
        AtomicBoolean dirty =
                backlogEmitDirty.computeIfAbsent(streamName, k -> new AtomicBoolean());
        dirty.set(true);
        if (scheduled.compareAndSet(false, true)) {
            submitToStats(() -> runCoalescedBacklogEmit(streamName, scheduled, dirty));
        }
    }

    private void runCoalescedBacklogEmit(String streamName,
                                         AtomicBoolean scheduled,
                                         AtomicBoolean dirty) {
        dirty.set(false);
        try {
            emitDlqBacklog(streamName);
        } finally {
            scheduled.set(false);
            // A write that landed during the count saw scheduled=true and
            // did not submit — pick it up here (exactly one of the two
            // racing sides wins the CAS).
            if (dirty.get() && scheduled.compareAndSet(false, true)) {
                submitToStats(() -> runCoalescedBacklogEmit(streamName, scheduled, dirty));
            }
        }
    }

    private void submitToStats(Runnable task) {
        try {
            statsScheduler.execute(task);
        } catch (java.util.concurrent.RejectedExecutionException e) {
            // Shutting down — the gauge is best-effort.
        }
    }

    private void emitDlqBacklog(String streamName) {
        try {
            long backlog = dlqWriter.count(streamName);
            if (backlog >= 0) {
                FlowWardenMetrics.get().onDlqBacklog(streamName, backlog);
            }
        } catch (Exception e) {
            log.debug("DLQ backlog count failed for stream '{}': {}", streamName, e.getMessage());
        }
    }

    /**
     * Schedules the periodic stats refresh (oplog window + DLQ backlogs)
     * on the dedicated stats thread. Fixed DELAY, not fixed rate: an
     * observability poll doing I/O means "60s after the previous pass
     * finished" — a pass blocked for minutes must not be followed by a
     * catch-up burst of the missed deadlines.
     */
    private void scheduleStatsRefresh() {
        // Initial delay 0: the startup collection IS the first pass of the
        // same fixed-delay chain — a blocked initial pass therefore delays
        // the first tick instead of being overlapped by it.
        statsScheduler.scheduleWithFixedDelay(this::collectStats,
                0, OPLOG_REFRESH_INTERVAL_SECONDS, TimeUnit.SECONDS);
    }

    /** One stats pass — the first one doubles as the startup collection. */
    private void collectStats() {
        try {
            collectOplogStats();
        } catch (Exception e) {
            log.debug("Oplog stats refresh failed: {}", e.getMessage());
        }
        try {
            collectDlqBacklogs();
        } catch (Exception e) {
            log.debug("DLQ backlog refresh failed: {}", e.getMessage());
        }
    }

    /**
     * Reads the first and last timestamps from {@code local.oplog.rs} to compute
     * the oplog window size, then pushes the result to the metrics provider.
     */
    private void collectOplogStats() {
        try {
            // Deliberately BLOCKING: this runs on the dedicated fw-stats
            // thread (never a Reactor thread), and the fixed-delay contract
            // needs the pass's real duration — a fire-and-forget subscribe
            // would let the next tick overlap an oplog read still in flight.
            var tuple = defaultReactiveTemplate.getMongoDatabaseFactory()
                    .getMongoDatabase("local")
                    .flatMap(db -> {
                        var collection = db.getCollection("oplog.rs");
                        var oldestMono = Mono.from(collection.find()
                                .sort(new Document("$natural", 1))
                                .limit(1).first());
                        var newestMono = Mono.from(collection.find()
                                .sort(new Document("$natural", -1))
                                .limit(1).first());
                        return Mono.zip(oldestMono, newestMono);
                    })
                    .block();
            if (tuple != null) {
                BsonTimestamp oldestTs = tuple.getT1().get("ts", BsonTimestamp.class);
                BsonTimestamp newestTs = tuple.getT2().get("ts", BsonTimestamp.class);
                double logLengthHours = (newestTs.getTime() - oldestTs.getTime()) / 3600.0;
                FlowWardenMetrics.get().onOplogStats(Math.max(0, logLengthHours), "OK");
                log.debug("Oplog window: {}h", String.format("%.1f", logLengthHours));
            } else {
                // Empty zip (empty oplog): previously terminated without any
                // callback — now published as UNAVAILABLE.
                FlowWardenMetrics.get().onOplogStats(0.0, "UNAVAILABLE");
            }
        } catch (Exception e) {
            log.debug("Oplog stats unavailable: {}", e.getMessage());
            FlowWardenMetrics.get().onOplogStats(0.0, "UNAVAILABLE");
        }
    }
}
