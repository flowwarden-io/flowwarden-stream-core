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
package io.flowwarden.stream.internal.imperative;

import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoCursor;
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
import io.flowwarden.stream.internal.discovery.StreamRegistry;
import io.flowwarden.stream.internal.discovery.HandlerMethod;
import io.flowwarden.stream.StreamStuckException;
import io.flowwarden.stream.internal.StreamRestarter;
import io.flowwarden.stream.internal.checkpoint.HeartbeatProbe;
import io.flowwarden.stream.internal.checkpoint.HistoryLostErrors;
import io.flowwarden.stream.internal.checkpoint.LivenessGate;
import io.flowwarden.stream.internal.checkpoint.StreamLiveness;
import io.flowwarden.stream.internal.restart.RestartPolicyConfig;
import io.flowwarden.stream.internal.discovery.PipelineMethod;
import io.flowwarden.stream.internal.lock.LeaderElectionCoordinator;
import io.flowwarden.stream.spi.ChangeEventMetadata;
import io.flowwarden.stream.spi.StopReason;
import io.flowwarden.stream.spi.StreamConfiguration;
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
import jakarta.annotation.PreDestroy;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.mongodb.core.ChangeStreamOptions;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.messaging.ChangeStreamRequest;
import org.springframework.data.mongodb.core.messaging.DefaultMessageListenerContainer;
import org.springframework.data.mongodb.core.messaging.Message;
import org.springframework.data.mongodb.core.messaging.MessageListener;
import org.springframework.data.mongodb.core.messaging.MessageListenerContainer;
import org.springframework.data.mongodb.core.messaging.Subscription;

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
 * Manages Change Stream subscriptions in IMPERATIVE mode using
 * Spring Data MongoDB's {@link MessageListenerContainer}.
 *
 * <p>This class is internal and not part of the public API.</p>
 */
public class ImperativeStreamManager implements FlowWardenStreamManager {

    private static final Logger log = LoggerFactory.getLogger(ImperativeStreamManager.class);

    private final MongoTemplateRegistry templateRegistry;
    private final MongoTemplate defaultTemplate;
    private final StreamRegistry registry;
    private final CheckpointStore checkpointStore;
    // save() (the hot path) is invoked from event processing; count() only
    // ever runs on the stats thread (startup, periodic tick, coalesced
    // post-write refresh). The remaining read methods are cold-path API for
    // downstream consumers.
    private final DlqStore dlqWriter;
    private final LeaderElectionCoordinator leaderElection; // nullable
    private final Map<String, StreamState> streams = new ConcurrentHashMap<>();
    private final Map<String, ProcessedAnchorPolicy> processedPolicies = new ConcurrentHashMap<>();
    private final Map<String, AtomicReference<TokenSnapshot>> latestTokens = new ConcurrentHashMap<>();
    private final Map<String, Instant> lastActivityTimes = new ConcurrentHashMap<>();
    private final Map<String, ScheduledFuture<?>> intervalTasks = new ConcurrentHashMap<>();
    private final Map<String, ScheduledFuture<?>> idleProbeTasks = new ConcurrentHashMap<>();
    private final Map<String, CheckpointHeartbeat> heartbeats = new ConcurrentHashMap<>();
    /**
     * Streams whose last generation of the current restart cycle resumed at
     * the oldest oplog entry ({@code RESUME_FROM_OPLOG_START}) and died with
     * a history-lost error before establishing a position: the entry rolled
     * over between the read and the open. The next attempt degrades to a
     * fresh certified position instead of losing the same race — once per
     * cycle, in memory only. Mutated on the death path alone: the death of
     * a {@linkplain StreamState#proven proven} generation closes the cycle
     * and clears the entry first ({@link #handleStreamError}); an operator
     * stop clears it too.
     */
    private final Set<String> degradeOplogStart = ConcurrentHashMap.newKeySet();
    /**
     * Signature (class + server code) of the last runtime death of each
     * stream within the current restart cycle: a repeat of the same cause
     * logs one WARN line instead of an ERROR with the full stack trace, so a
     * death that recurs at every attempt does not flood the log server.
     * Written on the death path alone, and only consulted for the death of
     * a generation that never {@linkplain StreamState#proven proved}
     * itself — the death of a proven generation is a new incident whatever
     * the previous signature ({@link #logRuntimeDeath}). Never touched by
     * the synchronous return of {@code startStream} (which proves nothing
     * about the cursor) nor by any proof-of-life signal (which could land
     * after the very death it would erase).
     */
    private final Map<String, String> lastDeathSignatures = new ConcurrentHashMap<>();
    private final ScheduledExecutorService intervalScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "fw-checkpoint-interval");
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
                Thread t = new Thread(r, "fw-heartbeat-probe");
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
                Thread t = new Thread(r, "fw-stats");
                t.setDaemon(true);
                return t;
            });

    /**
     * Per-stream state, installed BEFORE the container registration so an
     * immediately-dying reading task finds it (handshake): the subscription
     * arrives through the holder once {@code register} returns, and the
     * termination flag tells {@code startStream} that the error handler
     * already tore this generation down — no seed, no schedules, no started
     * signal for a ghost stream.
     */
    /**
     * Per-stream state. The invalidate bookkeeping lives HERE, per
     * generation — a late DROP/INVALIDATE delivery from an old subscription
     * must never repair, terminate or classify the generation that replaced
     * it ({@code pendingInvalidateCause} is the DROP / DROP_DATABASE /
     * RENAME preceding an INVALIDATE; {@code invalidatedTerminal} marks a
     * terminal classification — rename, or any invalidation under
     * {@code OnHistoryLost.FAIL}).
     */
    private record StreamState(
            MessageListenerContainer container,
            AtomicReference<Subscription> subscriptionHolder,
            ChangeStreamDefinition definition,
            AtomicBoolean terminated,
            HeartbeatProbe probe,
            AtomicReference<OperationType> pendingInvalidateCause,
            AtomicBoolean invalidatedTerminal,
            LivenessGate dispatchGate,
            /** This generation resumed at the oldest oplog entry (recovery not yet established). */
            AtomicBoolean oplogStartRecovery,
            /**
             * This generation's OWN cursor opened on the server: the reading task
             * completed its start (its cursor came back valid), or it delivered an
             * event. Read by this generation's death, after its termination claim.
             */
            AtomicBoolean proven) {
    }

    /**
     * Managed resubscription after a runtime cursor death: full startup path
     * (resume cascade included) with capped exponential backoff. Terminal
     * failures stop the loop and, under SINGLE_LEADER, release the lock.
     */
    private final StreamRestarter restarter =
            new StreamRestarter("fw-stream-restart", new StreamRestarter.Callbacks() {
                @Override
                public RestartPolicyConfig policyFor(String streamName) {
                    return registry.findByName(streamName)
                            .map(ChangeStreamDefinition::restartPolicyAnnotation)
                            .map(RestartPolicyConfig::fromAnnotation)
                            .orElse(RestartPolicyConfig.DEFAULTS);
                }

                @Override
                public void startStream(String streamName) {
                    ImperativeStreamManager.this.startStream(streamName);
                }

                @Override
                public boolean isInstalled(String streamName) {
                    return streams.containsKey(streamName);
                }

                @Override
                public Object installedGeneration(String streamName) {
                    return streams.get(streamName); // the StreamState IS the generation's identity
                }

                @Override
                public void onTerminalGiveUp(String streamName) {
                    // The lease must not be renewed for a stream the loop
                    // gave up on — release it so a standby's operator at
                    // least sees the same terminal failure honestly.
                    releaseSingleLeaderLease(streamName);
                }
            });

    public ImperativeStreamManager(MongoTemplateRegistry templateRegistry,
                                   StreamRegistry registry,
                                   CheckpointStore checkpointStore,
                                   DlqStore dlqWriter,
                                   LeaderElectionCoordinator leaderElection) {
        this.templateRegistry = templateRegistry;
        this.defaultTemplate = templateRegistry.getDefaultTemplate();
        this.registry = registry;
        this.checkpointStore = checkpointStore;
        this.dlqWriter = dlqWriter;
        this.leaderElection = leaderElection;
    }

    private MongoTemplate templateFor(ChangeStreamDefinition def) {
        return templateRegistry.resolve(def.config().mongoTemplateRef());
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
     * managed restart attempts are mutually exclusive for a given stream.
     * This is what makes ownership sound end to end — a stop issued while a
     * restart attempt is inside {@code startStream} is guaranteed to run
     * after it and tear down exactly the generation the attempt installed,
     * and a manual start can never race a restart into two concurrent
     * subscriptions ({@code containsKey} and {@code put} are atomic under
     * the lock).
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

        MongoTemplate streamTemplate = templateFor(def);
        MessageListenerContainer container = createContainer(streamTemplate, streamName);

        // Resolve the @Pipeline stages once: the main stream and the heartbeat
        // probe MUST observe the exact same pipeline documents.
        List<Document> resolvedPipeline = def.resolvePipeline();
        HeartbeatProbe probe = createHeartbeatProbe(streamTemplate, def, resolvedPipeline);
        StreamState state = new StreamState(container, new AtomicReference<>(), def,
                new AtomicBoolean(false), probe,
                new AtomicReference<>(), new AtomicBoolean(false), new LivenessGate(),
                new AtomicBoolean(false), new AtomicBoolean(false));

        MessageListener<ChangeStreamDocument<Document>, Document> listener =
                new FlowWardenMessageListenerWrapper(
                        message -> {
                            // Dispatch gate for the stuck-stream verdict:
                            // claimed for the whole dispatch — filter,
                            // handler, retries, @OnError, settlement. A
                            // generation declared stuck drops the event; the
                            // restart applies StartPosition — redelivered
                            // under RESUME, skipped under LATEST.
                            if (!state.dispatchGate().enterHandling()) {
                                return;
                            }
                            try {
                                handleMessage(message, def, state);
                            } finally {
                                state.dispatchGate().exitHandling();
                            }
                        },
                        def.streamName(),
                        // Lock-free termination signal FIRST (a startStream
                        // holding the lifecycle lock must see the death of
                        // its own registration), then the COMPLETE fail-stop
                        // under the lock: the subscription cancel must not
                        // wait for the wrapper's metrics emission — a
                        // blocked provider would otherwise keep the reading
                        // task alive on an already-evicted generation (the
                        // marker path's cancel stays as an idempotent net).
                        () -> {
                            state.terminated().set(true);
                            synchronized (lifecycleLock(def.streamName())) {
                                cancelSubscriptionBestEffort(def.streamName(),
                                        state.subscriptionHolder().get());
                                clearStreamStateIf(def.streamName(), state);
                            }
                        });
        // The options are built directly, not through ChangeStreamRequest's
        // builder: its resumeAt only takes an Instant, which Spring Data
        // turns into BsonTimestamp(seconds, 0) — the increment is lost. An
        // OPLOG_START recovery resumes at the oldest oplog entry (t, i ≥ 1),
        // and (t, 0) is strictly BEFORE it: the server rejects the start as
        // fallen off the oplog (286) on every attempt, whatever the oplog
        // window. Only a fresh replica set, whose first entry is the
        // "initiating set" noop, is exempt from that check.
        ChangeStreamOptions.ChangeStreamOptionsBuilder optionsBuilder = ChangeStreamOptions.builder();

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
                optionsBuilder.resumeAt(resumeContext.initialOperationTime());
                state.oplogStartRecovery().set(true);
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
            optionsBuilder.filter(resolvedPipeline.toArray(new Document[0]));
            log.debug("Applied @Pipeline with {} stages to stream '{}'",
                    resolvedPipeline.size(), streamName);
        }

        ChangeStreamRequest<Document> request = new ChangeStreamRequest<>(listener,
                new ChangeStreamRequest.ChangeStreamRequestOptions(
                        null, def.collection(), optionsBuilder.build()));

        // The processed-anchor policy is installed before any delivery can
        // settle: the delivery path, the flush timer and the manual save
        // all serialize their writes through it.
        if (def.checkpointAnnotation() != null) {
            processedPolicies.put(streamName, new ProcessedAnchorPolicy(
                    streamName, checkpointStore, def.checkpointAnnotation().saveEveryN()));
        }

        // Handshake: the state is installed BEFORE register — the container
        // is already running and submits the reading task immediately, so an
        // error can fire before register() even returns. The handler must
        // find this generation's state, not reconstruct a ghost stream.
        streams.put(streamName, state);

        container.start();
        // The custom ErrorHandler is the only observation point for cursor
        // death: without it, a non-resumable cursor error (the driver
        // auto-resumes transient ones internally) kills the reading task
        // through Spring's default logging handler — no SPI signal, no state
        // eviction, and the heartbeat keeps confirming the checkpoint of a
        // dead stream.
        Subscription subscription = container.register(request, Document.class,
                error -> handleStreamError(streamName, state, error));
        state.subscriptionHolder().set(subscription);

        if (state.terminated().get()) {
            // Died during registration (the death signal is lock-free, so it
            // is visible even while this thread holds the lifecycle lock):
            // do not seed, do not schedule, do not report a ghost stream as
            // started. Cancel the just-received subscription — idempotent on
            // Spring's asynchronous path (the death commit cancels through
            // the holder), required for a custom container invoking the
            // listener synchronously before register() returned the
            // subscription. The eviction is deliberately NOT done here — the
            // ownership stays with the asynchronous death commit (or with an
            // operator stop if it wins the lock first), so exactly one of
            // them evicts and only the death commit may arm the restart.
            cancelSubscriptionBestEffort(streamName, subscription);
            log.warn("Change Stream '{}' terminated during registration", streamName);
            return;
        }

        // Seed the in-memory snapshot with the resume position so the first
        // heartbeat probe chains from it instead of waiting for an event.
        // SEED, not EVENT: a resume position is not a settlement and must
        // never be flushed as a processed anchor.
        if (seedToken != null) {
            latestTokens.computeIfAbsent(streamName, k -> new AtomicReference<>())
                    .set(new TokenSnapshot(seedToken, Instant.now(), TokenSnapshot.Source.SEED));
        }

        // NOT the end of the restart cycle: the cursor opens on the reading
        // thread, after this method returned — a refused open reaches the
        // error handler with the subscription already installed. The cycle
        // closes with the death of a generation that proved itself
        // (noteGenerationProven): its first event, or the reading task
        // reporting its cursor open — watched from here.
        watchCursorOpen(streamName, state, OPEN_WATCH_INITIAL_MILLIS);
        scheduleIntervalCheckpoint(def, probe, resumeContext, state);
        log.info("Started Change Stream '{}' on collection '{}'", streamName, def.collection());

        FlowWardenMetrics.get().onStreamStarted(streamName, buildStreamConfiguration(def, "IMPERATIVE"));
    }

    /**
     * Invoked by the container's reading task through the registered
     * {@code ErrorHandler}. Provenance decides the semantics:
     *
     * <ul>
     *   <li><strong>Listener crashes</strong> — the crash wrapper rethrows a
     *       {@link FlowWardenMessageListenerWrapper.ListenerCrashedException}
     *       after signalling and evicting. Historic fail-stop, restored: the
     *       subscription is cancelled (Spring's default handler used to do
     *       this — an untracked consumer must never keep reading), no
     *       restart.</li>
     *   <li><strong>Cursor death</strong> — any other throwable comes from
     *       the reading task's own loop (which cancelled itself before
     *       invoking the handler; the wrapper lets nothing else escape the
     *       listener): signal, evict, hand to the managed restart loop.</li>
     * </ul>
     *
     * <p>The handler operates on <em>its own generation's</em> state: a
     * graceful {@code stopStream} marks it terminated before closing the
     * cursor (whose death throe would otherwise look like a crash), and the
     * conditional eviction can never touch a newer generation registered
     * under the same name.</p>
     */
    /**
     * Test hook: runs inside the lifecycle-locked death section, between the
     * termination claim and the restarter hand-off.
     */
    volatile Runnable deathHandoffTestHook;

    private void handleStreamError(String streamName, StreamState state, Throwable error) {
        try {
            // Split transition (review rounds 4-5): the local termination
            // SIGNAL is lock-free — a startStream currently holding the
            // lifecycle lock must be able to observe the death of its own
            // registration before publishing schedules and the started
            // signal. The lifecycle COMMIT (identity-conditional eviction +
            // restarter hand-off) runs under the lock: a concurrent stop is
            // either fully before it (this generation loses ownership, no
            // hand-off) or fully after it (its cancel() kills the restart
            // the hand-off just armed).
            if (error instanceof FlowWardenMessageListenerWrapper.ListenerCrashedException) {
                // Fail-stop: onCrash already signalled, cancelled and
                // evicted — this branch is the idempotent safety net (a
                // failed physical close is retried, but the logical cleanup
                // no longer depends on it).
                state.terminated().set(true);
                cancelSubscriptionBestEffort(streamName, state.subscriptionHolder().get());
                synchronized (lifecycleLock(streamName)) {
                    clearStreamStateIf(streamName, state);
                }
                return;
            }
            if (!state.terminated().compareAndSet(false, true)) {
                return; // graceful stop's death throe, or already handled
            }
            // The cycle state is decided HERE, after the termination claim,
            // from this generation's own proof: a proof landing later changes
            // nothing, so a terminated generation can never alter it.
            logRuntimeDeath(streamName, state, error);
            if (state.proven().get()) {
                // A proven generation closes its restart cycle: whatever an
                // earlier attempt of that cycle recorded is over.
                degradeOplogStart.remove(streamName);
            }
            if (state.oplogStartRecovery().get() && HistoryLostErrors.isHistoryLost(error)) {
                // Resumed at the oldest oplog entry and died non-resumable
                // before establishing a position: the entry rolled over
                // between the read and the open. The next attempt of this
                // cycle must not lose the same race.
                degradeOplogStart.add(streamName);
            }
            try {
                FlowWardenMetrics.get().onStreamStopped(streamName, StopReason.CRASHED, error);
            } catch (Exception metricsError) {
                log.warn("Metrics provider failed on crash signal for stream '{}': {}",
                        streamName, metricsError.getMessage());
            }
            synchronized (lifecycleLock(streamName)) {
                boolean owned = clearStreamStateIf(streamName, state);
                if (deathHandoffTestHook != null) {
                    deathHandoffTestHook.run();
                }
                if (owned) {
                    if (state.invalidatedTerminal().get()) {
                        // Rename, or invalidation under FAIL: no restart —
                        // operator action required (the invalidate marker in
                        // the checkpoint keeps later boots honest too).
                        log.error("Stream '{}' stopped terminally after invalidation — "
                                + "no automatic restart", streamName);
                        releaseSingleLeaderLease(streamName);
                    } else {
                        restarter.onRuntimeDeath(streamName, error);
                    }
                }
            }
        } catch (RuntimeException e) {
            // Never propagate: this runs inside the reading task's own error
            // path — a throw here would kill the executor thread silently.
            log.error("Stream error handling failed for stream '{}'", streamName, e);
        }
    }

    /**
     * Proof that this generation's OWN cursor opened on the server: its
     * first delivered event, or the reading task completing its start
     * ({@link #watchCursorOpen}). Only such a generation closes the
     * log-throttling cycle — at its death, which reads the flag after
     * claiming the termination — and only such a generation ends the
     * restart loop's cycle: the proof is handed to the restarter, which
     * resets its attempt counter and emits {@code onStreamRestarted}. The
     * synchronous return of {@code startStream} proves nothing: Spring
     * opens the cursor on the reading thread, and a refused open reaches
     * the error handler after the subscription was installed — resetting
     * there would log every refusal of a loop as a first death and retry
     * it at {@code initialDelay} forever. A heartbeat probe proves nothing
     * either: it opens its own cursor, and its success says nothing about
     * the main one, which the server may keep refusing for a reason
     * specific to the main request.
     *
     * <p>Fenced by generation: a late signal from a terminated generation,
     * or from one a newer registration already replaced, must never end
     * the cycle of the generation that succeeded it. The lock-free check
     * here is a cheap early exit only — it can be overtaken by a stop, a
     * death and a new attempt between the read and the call. The binding
     * guarantee is the state object passed as the generation's identity,
     * which the restarter compares under its monitor with the identity it
     * recorded when the attempt committed.</p>
     */
    private void noteGenerationProven(StreamState state) {
        if (!state.proven().compareAndSet(false, true)) {
            return;
        }
        String streamName = state.definition().streamName();
        if (!state.terminated().get() && streams.get(streamName) == state) {
            restarter.onGenerationProven(streamName, state);
        }
    }

    private static final long OPEN_WATCH_INITIAL_MILLIS = 100;
    private static final long OPEN_WATCH_MAX_MILLIS = 5_000;

    /**
     * An idle generation proves itself through the open response of its own
     * cursor: the reading task completes its start only once the cursor it
     * opened on the server came back valid, and a refused open throws out of
     * that start — a dead generation never completes it. The container
     * exposes no open callback, so the start is polled on the probe scheduler
     * at a geometric cadence (capped at a few seconds) until the generation
     * proves itself or terminates.
     *
     * <p>Polled through {@link Subscription#await(java.time.Duration)} with a
     * zero timeout, NEVER through {@link Subscription#isActive()}. The latter
     * reads the task state under the task's lock, which the reading thread
     * holds across every {@code tryNext()}: a getMore hanging on a half-open
     * connection (unbounded with the driver's default socket timeout) would
     * hold the single probe thread with it, starving every stream's idle
     * probes — including the stuck verdict meant for that very hang. The
     * former reads the task's start latch, released at the end of a
     * completed start and nowhere else; with a zero timeout it never parks.
     * A start the operator cancelled midway releases the latch too: the
     * termination and generation checks precede the read, and a flag set on
     * a stopped generation is never read anyway.</p>
     */
    private void watchCursorOpen(String streamName, StreamState state, long delayMillis) {
        try {
            probeScheduler.schedule(() -> {
                if (state.proven().get() || state.terminated().get()
                        || streams.get(streamName) != state) {
                    return;
                }
                Subscription subscription = state.subscriptionHolder().get();
                if (subscription != null && startCompleted(subscription)) {
                    noteGenerationProven(state);
                    return;
                }
                watchCursorOpen(streamName, state,
                        Math.min(delayMillis * 2, OPEN_WATCH_MAX_MILLIS));
            }, delayMillis, TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.RejectedExecutionException e) {
            // Scheduler shut down — the stream is going away with it.
        }
    }

    /** Lock-free read of the reading task's start latch; see {@link #watchCursorOpen}. */
    private static boolean startCompleted(Subscription subscription) {
        try {
            return subscription.await(java.time.Duration.ZERO);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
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
    private void logRuntimeDeath(String streamName, StreamState state, Throwable error) {
        String signature = HistoryLostErrors.signatureOf(error);
        String previous = state.proven().get() ? null : lastDeathSignatures.get(streamName);
        lastDeathSignatures.put(streamName, signature);
        if (signature.equals(previous)) {
            log.warn("Change stream cursor died again for stream '{}' (same cause as the previous "
                            + "death, stack trace omitted): {}",
                    streamName, error.getMessage());
        } else {
            log.error("Change stream cursor died for stream '{}': {}",
                    streamName, error.getMessage(), error);
        }
    }

    /** Test seam: the reading-task container for one stream. */
    MessageListenerContainer createContainer(MongoTemplate streamTemplate, String streamName) {
        // The container gets a template whose database factory stamps
        // comment "flowwarden:<stream>" on the change stream cursor for
        // $currentOp attribution — Spring Data exposes no comment option, so
        // the stamp rides the only object the cursor is created from. Same
        // converter, so document mapping is untouched.
        MongoTemplate stamped = new MongoTemplate(
                io.flowwarden.stream.internal.CursorCommentStamping.stamp(
                        streamTemplate.getMongoDatabaseFactory(),
                        io.flowwarden.stream.internal.CursorCommentStamping.commentFor(streamName)),
                streamTemplate.getConverter());
        // Named reading threads (Spring's default executor spawns anonymous
        // "SimpleAsyncTaskExecutor-N" threads). Deliberately NON-daemon: in a
        // non-web application whose only permanent work is the change stream,
        // this reading thread may be the last non-daemon thread alive after
        // main() returns — making it daemon would let the JVM exit while the
        // Spring context and the stream are healthy.
        org.springframework.core.task.SimpleAsyncTaskExecutor executor =
                new org.springframework.core.task.SimpleAsyncTaskExecutor("fw-stream-listener-");
        return new DefaultMessageListenerContainer(stamped, executor);
    }

    /**
     * Best-effort physical close: {@link Subscription#cancel()} declares
     * {@code DataAccessResourceFailureException} — the logical cleanup
     * (eviction, restartability) must never depend on the cursor's physical
     * closure succeeding.
     */
    private void cancelSubscriptionBestEffort(String streamName, Subscription subscription) {
        if (subscription == null) {
            return;
        }
        try {
            subscription.cancel();
        } catch (RuntimeException e) {
            log.warn("Failed to cancel subscription for stream '{}': {}",
                    streamName, e.getMessage());
        }
    }

    /** Heartbeat probe factory — package-private seam for harness tests. */
    HeartbeatProbe createHeartbeatProbe(MongoTemplate streamTemplate, ChangeStreamDefinition def,
                                        List<Document> resolvedPipeline) {
        return new ImperativeHeartbeatProbe(streamTemplate, def, resolvedPipeline);
    }

    /**
     * Stuck verdict from the idle heartbeat (probe scheduler thread): the
     * cursor stopped delivering without the driver ever saying so. Same
     * lifecycle path as a cursor error — terminated CAS, {@code CRASHED}
     * with the verdict as cause, generation-safe eviction, restart hand-off
     * — then the hung subscription is cancelled best-effort, AFTER the
     * hand-off so that its death throe (if the container reports one) is
     * absorbed by the terminated flag. The reading thread may stay blocked
     * inside the driver until the client's socket timeout: a leak bounded
     * by the application's own Mongo settings, not by this library.
     */
    private void declareStuck(String streamName, StreamState state, StreamStuckException cause) {
        if (streams.get(streamName) != state) {
            return; // stale generation — a newer stream owns the name
        }
        handleStreamError(streamName, state, cause);
        cancelSubscriptionBestEffort(streamName, state.subscriptionHolder().get());
    }

    @Override
    public void stopStream(String streamName) {
        // The cancel runs INSIDE the lifecycle lock: the death hand-off is
        // itself lifecycle-locked, so either a death published its restart
        // before this section (the cancel finds and kills it) or the death
        // section runs after the stop and is absorbed by the terminated
        // flag. An in-flight restart attempt holding the lock via
        // startStream is waited out, then its installed generation is torn
        // down here — the operator stop is always the last lifecycle owner.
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
        ProcessedAnchorPolicy stoppedPolicy = processedPolicies.remove(streamName);
        if (stoppedPolicy != null) {
            stoppedPolicy.cancel();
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

        StreamState state = streams.remove(streamName);
        if (state == null) {
            log.warn("Stream '{}' is not running", streamName);
            return;
        }

        lastActivityTimes.remove(streamName);

        // Mark THIS generation terminated before closing the cursor: its
        // death throe on the task thread would otherwise reach the error
        // handler and masquerade as a runtime crash.
        state.terminated().set(true);
        try {
            Subscription subscription = state.subscriptionHolder().get();
            if (subscription != null) {
                subscription.cancel();
            }
            state.container().stop();
        } catch (Exception e) {
            log.warn("Error stopping stream '{}'", streamName, e);
        }

        FlowWardenMetrics.get().onStreamStopped(streamName, StopReason.GRACEFUL, null);
        log.info("Stopped Change Stream '{}'", streamName);
    }

    /**
     * Generation-safe eviction, invoked by the crash wrapper and the error
     * handler. The state entry is removed only if it still belongs to the
     * given generation ({@code remove(key, value)}): a late termination of
     * an old subscription can never evict a stream that was restarted under
     * the same name. When the entry was already removed (wrapper eviction
     * followed by the error handler's), the map cleanup already happened —
     * skipping it protects the newer generation's tasks.
     */
    private boolean clearStreamStateIf(String streamName, StreamState expected) {
        if (!streams.remove(streamName, expected)) {
            return false;
        }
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
        return true;
    }

    @Override
    public boolean isRunning(String streamName) {
        StreamState state = streams.get(streamName);
        if (state == null || state.terminated().get()) {
            return false;
        }
        Subscription subscription = state.subscriptionHolder().get();
        return subscription != null && subscription.isActive();
    }

    @Override
    public Set<String> getStreamNames() {
        return registry.getStreamNames();
    }

    @Override
    public java.util.Optional<StreamConfiguration> getStreamConfiguration(String streamName) {
        return registry.findByName(streamName).map(def -> buildStreamConfiguration(def, "IMPERATIVE"));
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
        StreamState state = streams.get(streamName);
        return state != null && state.proven().get();
    }

    /**
     * Reaction to a delivered INVALIDATE event (the underlying cursor is
     * about to die — MongoDB closes it right after). The pre-invalidate
     * cause and the stream's {@code onHistoryLost} strategy decide:
     *
     * <ul>
     *   <li><strong>Terminal</strong> (rename — the declared collection
     *       identity is gone — or any invalidation under {@code FAIL}): mark
     *       the coming cursor death as give-up, and persist the invalidate
     *       token as the seen position. That token is deliberately NOT a
     *       usable resume position ({@code resumeAfter} rejects it), so
     *       every future cascade escalates to level 3 where {@code FAIL}
     *       keeps failing loudly instead of silently replaying.</li>
     *   <li><strong>Self-heal</strong> (drop under a self-repairing
     *       strategy): repair the checkpoint NOW, synchronously — the
     *       restart that follows the death must cascade onto a sane
     *       position; resuming any pre-invalidate token would replay the
     *       invalidate in a loop. {@code RESUME_FROM_OPLOG_START} heals like
     *       {@code RESUME_FROM_NOW} here: a change stream cannot replay
     *       ACROSS an invalidate.</li>
     * </ul>
     */
    /**
     * Test hook: runs after the lock-free part of the invalidate handling
     * (signal, probe, termination claim) and before the lifecycle-locked
     * repair/commit section — the TOCTOU window a stop/start can race into.
     */
    volatile Runnable invalidateRepairTestHook;

    private void handleInvalidate(ChangeStreamDefinition def, ChangeStreamDocument<Document> raw,
                                  StreamState state) {
        String streamName = def.streamName();
        // Generation fencing, cheap early exit — re-checked under the
        // lifecycle lock before any shared mutation (the slow work below can
        // race a stop/start).
        if (streams.get(streamName) != state) {
            log.debug("Ignoring INVALIDATE from a previous generation of stream '{}'", streamName);
            return;
        }
        // The RUNNING exit comes FIRST — before any external callback and any
        // network I/O. An invalidate closes the cursor cleanly (tryNext
        // returns null forever, no throwable ever reaches the ErrorHandler):
        // this generation must be terminated HERE, and the health transition
        // must not wait for a slow metrics provider or the repair probe —
        // that would recreate the very RUNNING-while-dead symptom of the
        // original issue.
        boolean claimed = state.terminated().compareAndSet(false, true);

        OperationType cause = state.pendingInvalidateCause().get() != null
                ? state.pendingInvalidateCause().get() : OperationType.DROP;
        log.error("Watched collection invalidated for stream '{}' (cause: {})", streamName, cause);
        try {
            FlowWardenMetrics.get().onStreamInvalidated(streamName, cause);
        } catch (Exception metricsError) {
            log.warn("Metrics provider failed on invalidate signal for stream '{}': {}",
                    streamName, metricsError.getMessage());
        }
        if (claimed) {
            try {
                FlowWardenMetrics.get().onStreamStopped(streamName, StopReason.CRASHED, null);
            } catch (Exception metricsError) {
                log.warn("Metrics provider failed on crash signal for stream '{}': {}",
                        streamName, metricsError.getMessage());
            }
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

        // Slow I/O OUTSIDE the lock, AFTER the health transition: the
        // fresh-position probe must neither hold the lifecycle lock across a
        // network round-trip nor delay the RUNNING exit above. Its aggregate
        // carries a server-side maxTimeMS, but that does not bound server
        // selection or a client socket read — a wall-clock bound would have
        // to come from the Mongo client's own timeouts, which is exactly why
        // the health transition must not wait for this call.
        BsonDocument fresh = null;
        RuntimeException probeFailure = null;
        if (!terminal && def.checkpointAnnotation() != null) {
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
            // TOCTOU fence: a stop/start may have installed a newer
            // generation while this one was signalling or probing. A stale
            // generation must not touch the checkpoint (it would even read
            // the NEW generation's processed token as the dead-guard and
            // legitimately clear it), the shared snapshot, or the restart
            // lifecycle.
            if (streams.get(streamName) != state) {
                log.debug("Discarding invalidate repair of a previous generation of stream '{}'",
                        streamName);
                return;
            }
            if (def.checkpointAnnotation() != null) {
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
                        log.info("Stream '{}' checkpoint self-repaired after invalidate — the "
                                + "restart will resume from a fresh certified position", streamName);
                    } catch (RuntimeException e) {
                        // Best-effort fallback: the marker forces every
                        // future cascade to level 3, where the self-repairing
                        // strategy heals at restart time instead of replaying
                        // the invalidate.
                        log.warn("Post-invalidate self-repair failed for stream '{}' ({}) — "
                                + "falling back to the level-3 marker", streamName, e.getMessage());
                        persistInvalidateMarker(streamName, def, invalidateToken, now);
                    }
                } else {
                    log.warn("Post-invalidate self-repair probe failed for stream '{}' ({}) — "
                            + "falling back to the level-3 marker", streamName,
                            probeFailure != null ? probeFailure.getMessage() : "no position");
                    persistInvalidateMarker(streamName, def, invalidateToken, now);
                }
            }
            if (claimed) {
                cancelSubscriptionBestEffort(streamName, state.subscriptionHolder().get());
                boolean owned = clearStreamStateIf(streamName, state);
                if (owned) {
                    if (state.invalidatedTerminal().get()) {
                        log.error("Stream '{}' stopped terminally after invalidation — "
                                + "no automatic restart", streamName);
                        releaseSingleLeaderLease(streamName);
                    } else {
                        restarter.onRuntimeDeath(streamName, null);
                    }
                }
            }
        }
    }

    /**
     * Durable invalidate marker: the invalidate token becomes the seen
     * position (deliberately unusable — {@code resumeAfter} rejects it) and
     * the processed pair is cleared atomically under the store's guard.
     * Every future cascade is forced to level 3 — a still-valid
     * pre-invalidate processed token would otherwise win level 1 and replay
     * the invalidation in a loop.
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
        log.info("Shutting down FlowWarden ImperativeStreamManager ({} streams)", streams.size());
        restarter.shutdown();
        if (leaderElection != null) {
            leaderElection.shutdown();
        }
        // Snapshot before iterating: a crash eviction on a listener thread
        // mutates the map concurrently, and the weakly-consistent iterator
        // could then skip a live stream (leaking its container).
        for (String streamName : new java.util.ArrayList<>(streams.keySet())) {
            stopStream(streamName);
        }
        intervalScheduler.shutdownNow();
        probeScheduler.shutdownNow();
        statsScheduler.shutdownNow();
    }

    @SuppressWarnings("unchecked")
    private void handleMessage(Message<ChangeStreamDocument<Document>, Document> message,
                               ChangeStreamDefinition def,
                               StreamState state) {
        ChangeStreamDocument<Document> raw = message.getRaw();
        if (raw == null) {
            return;
        }
        noteGenerationProven(state);

        // The resume token is published to the heartbeat only once the event
        // reaches a terminal-safe outcome (handler success after
        // saveProcessed, filter rejection, no handler, terminal SKIP/DLQ) —
        // see publishSettledToken. Publishing at receipt would let a recovery
        // certify past an event whose handler is still in flight, and the
        // history-lost reset removes the processed anchor that would
        // otherwise guarantee its redelivery.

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
                            // resume position — anchoring it manually would
                            // recreate exactly what the invalidate handling
                            // guards against (a checkpointed RENAME comes
                            // back as an unclassifiable INVALIDATE).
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
                        ProcessedAnchorPolicy policy =
                                processedPolicies.get(def.streamName());
                        return policy != null
                                && policy.saveNow(token, ctx.getClusterTime());
                    }
                }
                : DefaultChangeStreamContext.NOOP_ACTIONS;

        ctx.setActions(actions);

        // Metrics: event received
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
            // or terminal stop, never dispatched to application handlers —
            // a manual ctx.saveCheckpointNow() on its (unusable) token would
            // overwrite the repair.
            handleInvalidate(def, raw, state);
            return;
        }

        HandlerMethod handler = def.resolveHandler(opType);
        if (handler == null) {
            log.debug("No handler for {} in stream '{}'", opType, def.streamName());
            publishSettledToken(def, raw, opType, ctx);
            return;
        }

        if (def.filterMethod() != null) {
            if (!def.filterMethod().evaluate(def.bean(), ctx)) {
                log.debug("Event filtered by @Filter in stream '{}'", def.streamName());
                publishSettledToken(def, raw, opType, ctx);
                return;
            }
        }

        RetryPolicyConfig retryConfig = def.retryPolicyAnnotation() != null
                ? RetryPolicyConfig.fromAnnotation(def.retryPolicyAnnotation()) : null;

        long startNanos = System.nanoTime();
        boolean success = false;
        // Terminal-outcome marker: only handler success, SKIP or a DLQ
        // decision settle the event. An interrupted retry backoff exits the
        // loop with the outcome still undecided — publishing its token would
        // let a probe certify past a delivery that must be replayed.
        boolean settled = false;
        int attempt = 1;

        outerLoop:
        while (true) {
            ctx.setAttemptNumber(attempt);
            try {
                Document rawDoc = raw.getFullDocument();
                handler.invoke(def.bean(), ctx, rawDoc, templateFor(def).getConverter(),
                        def.config().documentType());
                success = true;
                settled = true;
                break;
            } catch (InvocationTargetException e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;

                // REQ-015: consult @OnError handlers before standard retry/DLQ
                ErrorAction action = resolveErrorAction(def, cause, ctx);

                switch (action) {
                    case SKIP -> {
                        log.warn("@OnError SKIP for stream '{}': {}", def.streamName(), cause.getMessage());
                        FlowWardenMetrics.get().onEventError(def.streamName(), cause, false, attempt, eventMetadata);
                        settled = true;
                        break outerLoop;
                    }
                    case DLQ -> {
                        log.warn("@OnError DLQ for stream '{}': {}", def.streamName(), cause.getMessage());
                        FlowWardenMetrics.get().onEventError(def.streamName(), cause, false, attempt, eventMetadata);
                        sendToDlqAfterExhaustion(def, ctx, raw, cause, attempt);
                        settled = true;
                        break outerLoop;
                    }
                    case RETRY -> {
                        if (retryConfig != null && attempt < retryConfig.maxAttempts()) {
                            FlowWardenMetrics.get().onEventError(def.streamName(), cause, true, attempt, eventMetadata);
                            long delayMs = retryConfig.computeDelayMillis(attempt);
                            try {
                                Thread.sleep(delayMs);
                            } catch (InterruptedException ie) {
                                Thread.currentThread().interrupt();
                                log.error("Retry interrupted for stream '{}'", def.streamName());
                                FlowWardenMetrics.get().onEventError(def.streamName(), cause, false, attempt, eventMetadata);
                                break outerLoop;
                            }
                            attempt++;
                            continue outerLoop;
                        }
                        // maxAttempts exhausted or no @RetryPolicy → DLQ
                        log.warn("@OnError RETRY exhausted for stream '{}': {}", def.streamName(), cause.getMessage());
                        FlowWardenMetrics.get().onEventError(def.streamName(), cause, false, attempt, eventMetadata);
                        sendToDlqAfterExhaustion(def, ctx, raw, cause, attempt);
                        settled = true;
                        break outerLoop;
                    }
                    case RETHROW -> {
                        // Fall through to standard retry/DLQ logic
                    }
                }

                // Standard retry/DLQ logic (RETHROW or no @OnError match)
                if (retryConfig != null && retryConfig.shouldRetry(cause, attempt)) {
                    FlowWardenMetrics.get().onEventError(def.streamName(), cause, true, attempt, eventMetadata);
                    long delayMs = retryConfig.computeDelayMillis(attempt);
                    log.warn("Retry {}/{} for stream '{}' after {}ms: {}",
                            attempt, retryConfig.maxAttempts(), def.streamName(),
                            delayMs, cause.getMessage());
                    try {
                        Thread.sleep(delayMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        log.error("Retry interrupted for stream '{}'", def.streamName());
                        FlowWardenMetrics.get().onEventError(def.streamName(), cause, false, attempt, eventMetadata);
                        break;
                    }
                    attempt++;
                } else {
                    log.error("Error in handler {} for stream '{}': {}",
                            handler, def.streamName(), cause.getMessage(), cause);
                    FlowWardenMetrics.get().onEventError(def.streamName(), cause, false, attempt, eventMetadata);
                    sendToDlqAfterExhaustion(def, ctx, raw, cause, attempt);
                    settled = true;
                    break;
                }
            } catch (IllegalAccessException e) {
                log.error("Cannot invoke handler for stream '{}'", def.streamName(), e);
                FlowWardenMetrics.get().onEventError(def.streamName(), e, false, attempt, eventMetadata);
                sendToDlqAfterExhaustion(def, ctx, raw, e, attempt);
                settled = true;
                break;
            }
        }

        long durationNanos = System.nanoTime() - startNanos;
        FlowWardenMetrics.get().onEventProcessed(def.streamName(), durationNanos, success);
        lastActivityTimes.put(def.streamName(), Instant.now());
        // Publish only on terminal outcomes (success, SKIP, DLQ decision,
        // exhaustion). An interrupted retry backoff leaves the outcome
        // undecided — the event must be replayable, its token must never
        // advance the processed anchor nor become a certification chain
        // source.
        if (settled) {
            publishSettledToken(def, raw, opType, ctx);
        }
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
     * never become resume positions — see the saveCheckpointIfNeeded and
     * publishSettledToken call sites.
     */
    private static boolean isLifecycleEvent(OperationType opType) {
        return opType == OperationType.INVALIDATE
                || opType == OperationType.DROP
                || opType == OperationType.DROP_DATABASE
                || opType == OperationType.RENAME;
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

            dlqWriter.save(failedEvent, policy);
            FlowWardenMetrics.get().onEventSentToDlq(def.streamName());
            log.info("Event sent to DLQ for stream '{}'", def.streamName());
            emitDlqBacklogAsync(def.streamName());
        } catch (Exception e) {
            FlowWardenMetrics.get().onEventDlqFailed(def.streamName(), e);
            log.error("Failed to send event to DLQ for stream '{}': {}", def.streamName(), e.getMessage(), e);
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
                                            StreamState state) {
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
        // re-read, so scheduling cannot fail after the cursor is registered.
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

    boolean isTokenValid(String collection, BsonDocument token, MongoTemplate template,
                         String streamName) {
        try (MongoCursor<ChangeStreamDocument<Document>> cursor =
                     template.getCollection(collection).watch()
                             .resumeAfter(token)
                             .comment(io.flowwarden.stream.internal.CursorCommentStamping
                                     .validationCommentFor(streamName))
                             .batchSize(1)
                             .maxAwaitTime(1, TimeUnit.MILLISECONDS)
                             .cursor()) {
            // Must call tryNext() to trigger the actual oplog lookup (getMore);
            // cursor creation alone doesn't validate the resume token.
            cursor.tryNext();
            return true;
        } catch (MongoCommandException e) {
            // Any error from the resume probe means the token is not usable.
            // Common codes: 286 (ChangeStreamHistoryLost), 136 (CappedPositionLost),
            //               280 (ChangeStreamFatalError)
            log.debug("Resume token validation failed for collection '{}' with error code {}: {}",
                    collection, e.getErrorCode(), e.getMessage());
            return false;
        }
    }

    private BsonTimestamp getOldestOplogTimestamp(MongoTemplate template) {
        Document oldestEntry = template.getMongoDatabaseFactory()
                .getMongoDatabase("local")
                .getCollection("oplog.rs")
                .find()
                .sort(new Document("$natural", 1))
                .limit(1)
                .first();
        if (oldestEntry == null) {
            throw new IllegalStateException("oplog.rs is empty or not accessible");
        }
        return oldestEntry.get("ts", org.bson.BsonTimestamp.class);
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
        // otherwise resolve from the MongoTemplate bean
        String database = def.database();
        String templateRef = def.config().mongoTemplateRef();
        if ((database == null || database.isEmpty()) && templateRef != null && !templateRef.isEmpty()) {
            database = templateFor(def).getDb().getName();
        }

        return new StreamConfiguration(
                def.streamName(), def.collection(), database, mode, def.zone(),
                templateRef,
                cpConfig, retryConfig, dlqConfig, handlers,
                def.config().deploymentMode().name());
    }

    private static final long OPLOG_REFRESH_INTERVAL_SECONDS = 60;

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

    /**
     * Reads the first and last timestamps from {@code local.oplog.rs} to compute
     * the oplog window size, then pushes the result to the metrics provider.
     */
    private void collectOplogStats() {
        try {
            var localDb = defaultTemplate.getMongoDatabaseFactory().getMongoDatabase("local");
            var oplogCollection = localDb.getCollection("oplog.rs");

            Document oldest = oplogCollection.find()
                    .sort(new Document("$natural", 1))
                    .limit(1)
                    .first();
            Document newest = oplogCollection.find()
                    .sort(new Document("$natural", -1))
                    .limit(1)
                    .first();

            if (oldest != null && newest != null) {
                BsonTimestamp oldestTs = oldest.get("ts", BsonTimestamp.class);
                BsonTimestamp newestTs = newest.get("ts", BsonTimestamp.class);
                double logLengthHours = (newestTs.getTime() - oldestTs.getTime()) / 3600.0;
                FlowWardenMetrics.get().onOplogStats(Math.max(0, logLengthHours), "OK");
                log.debug("Oplog window: {}h", String.format("%.1f", logLengthHours));
            } else {
                FlowWardenMetrics.get().onOplogStats(0.0, "UNAVAILABLE");
            }
        } catch (Exception e) {
            log.warn("Oplog stats unavailable: {} ({})", e.getMessage(), e.getClass().getSimpleName());
            FlowWardenMetrics.get().onOplogStats(0.0, "UNAVAILABLE");
        }
    }
}
