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
package io.flowwarden.stream.core;

import io.flowwarden.stream.DeploymentMode;
import io.flowwarden.stream.FullDocumentBeforeChangeMode;
import io.flowwarden.stream.FullDocumentMode;
import io.flowwarden.stream.internal.MongoTemplateRegistry;
import io.flowwarden.stream.internal.discovery.ChangeStreamBeanPostProcessor;
import io.flowwarden.stream.internal.discovery.ChangeStreamDefinition;
import io.flowwarden.stream.internal.discovery.ErrorHandlerResolver;
import io.flowwarden.stream.internal.discovery.StreamConfig;
import io.flowwarden.stream.internal.discovery.StreamRegistry;
import io.flowwarden.stream.internal.imperative.ImperativeStreamManager;
import io.flowwarden.stream.internal.reactive.ReactiveStreamManager;
import io.flowwarden.stream.spi.CheckpointStore;
import io.flowwarden.stream.spi.DlqStore;
import io.flowwarden.stream.spi.StreamConfiguration;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * {@link FlowWardenStreamManager#getStreamConfiguration(String)}: the
 * configuration of a registered stream, readable from both managers for a
 * stream that is not auto-started and was never started — nothing here opens a
 * cursor or publishes {@code ApplicationReadyEvent}.
 */
class FlowWardenStreamManagerStreamConfigurationTest {

    @Test
    void defaultImplementation_returnsEmpty() {
        FlowWardenStreamManager custom = new FlowWardenStreamManager() {
            @Override
            public void startStream(String streamName) {
            }

            @Override
            public void stopStream(String streamName) {
            }

            @Override
            public boolean isRunning(String streamName) {
                return false;
            }
        };

        assertThat(custom.getStreamConfiguration("orders")).isEmpty();
    }

    @Test
    void imperativeManager_describesARegisteredStream_withoutStartingIt() {
        ImperativeStreamManager manager = new ImperativeStreamManager(
                mock(MongoTemplateRegistry.class), registryOfNeverStartedStream(),
                CheckpointStore.noOp(), DlqStore.noOp(), null);
        try {
            assertDescribesTheStream(manager, "IMPERATIVE");
        } finally {
            manager.shutdown();
        }
    }

    @Test
    void reactiveManager_describesARegisteredStream_withoutStartingIt() {
        ReactiveStreamManager manager = new ReactiveStreamManager(
                mock(MongoTemplateRegistry.class), registryOfNeverStartedStream(),
                CheckpointStore.noOp(), DlqStore.noOp(), null);
        try {
            assertDescribesTheStream(manager, "REACTIVE");
        } finally {
            manager.shutdown();
        }
    }

    private static void assertDescribesTheStream(FlowWardenStreamManager manager, String mode) {
        assertThat(manager.isRunning("orders")).isFalse();
        assertThat(manager.getStreamConfiguration("orders")).contains(new StreamConfiguration(
                "orders", "orders-collection", "shop", mode, "billing", "",
                null, null, null, List.of(), "SINGLE_LEADER"));

        assertThat(manager.getStreamConfiguration("unknown")).isEmpty();
    }

    /** One stream, {@code autoStart = false}, under a leader election. */
    private static StreamRegistry registryOfNeverStartedStream() {
        StreamRegistry registry = new ChangeStreamBeanPostProcessor();
        registry.register(new ChangeStreamDefinition(
                "orders", "orders-collection", "shop", "billing", new Object(), null, Collections.emptyMap(),
                new StreamConfig(true, false, Document.class, "",
                        FullDocumentMode.DEFAULT, FullDocumentBeforeChangeMode.OFF,
                        DeploymentMode.SINGLE_LEADER),
                null, null, null, null, null, null, null,
                new ErrorHandlerResolver(List.of()), Collections.emptyMap()));
        return registry;
    }
}
