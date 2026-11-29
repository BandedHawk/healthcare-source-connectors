/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.telemetry;

import static org.assertj.core.api.Assertions.assertThat;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import io.opentelemetry.sdk.logs.export.SimpleLogRecordProcessor;
import io.opentelemetry.sdk.testing.exporter.InMemoryLogRecordExporter;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

/**
 * Audit events and the journal (AUDIT-EVENTS.md §1): every event emitted
 * before the journal is installed reaches it, however many come first; and
 * each event's exported copy says where the journal placed it.
 *
 * <p>The journal is installed once in a process, so the test with none
 * installed runs first.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class EarlyAuditEventsTest
{

    /** More events than the old cap of 1,000 kept. */
    private static final int EVENTS = 1_500;

    /** Creates the tests; JUnit runs each test on a new instance. */
    EarlyAuditEventsTest()
    {
    }

    /**
     * Emits events with no journal, installs one, and finds them all in it,
     * in order. Other tests in the same process may have emitted events
     * first, so only this test's are counted.
     */
    @Test
    @Order(1)
    void noEarlyEventIsDropped()
    {
        for (int i = 0; i < EVENTS; i++)
        {
            Telemetry.get().audit("early.test",
                    Fields.of(Attr.STAGE, Integer.toString(i)));
        }
        List<String> received = new ArrayList<>();
        try
        {
            Telemetry.journal(event ->
            {
                if (event.name().equals("sdh.audit.early.test"))
                {
                    received.add(event.attributes()
                            .get(Attr.STAGE.key()));
                }
            });
        }
        finally
        {
            Telemetry.journal(AuditJournal.NONE);
        }

        assertThat(received).hasSize(EVENTS);
        assertThat(received.get(0)).isEqualTo("0");
        assertThat(received.get(EVENTS - 1))
                .isEqualTo(Integer.toString(EVENTS - 1));
    }

    /**
     * The exported copy of an event carries its chain and number, as the
     * journal placed it, and one the journal doesn't number carries
     * neither.
     */
    @Test
    @Order(2)
    void exportedEventsSayWhereTheJournalPlacedThem()
    {
        InMemoryLogRecordExporter exported =
                InMemoryLogRecordExporter.create();
        OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setLoggerProvider(SdkLoggerProvider.builder()
                        .addLogRecordProcessor(
                                SimpleLogRecordProcessor.create(exported))
                        .build())
                .build();
        UUID chain = UUID.randomUUID();
        AtomicLong numbered = new AtomicLong();
        List<LogRecordData> records;
        try
        {
            Telemetry.install(sdk);
            Telemetry.journal(new AuditJournal()
            {
                @Override
                public void append(Event event)
                {
                    place(event);
                }

                @Override
                public Position place(Event event)
                {
                    return new Position(chain, numbered.incrementAndGet());
                }
            });
            Telemetry.get().audit("placed.one", Fields.of());
            Telemetry.get().audit("placed.two", Fields.of());
            Telemetry.journal(AuditJournal.NONE);
            Telemetry.get().audit("placed.none", Fields.of());
            // Read before the SDK is closed, which empties the exporter.
            records = List.copyOf(exported.getFinishedLogRecordItems());
        }
        finally
        {
            Telemetry.journal(AuditJournal.NONE);
            Telemetry.install(OpenTelemetry.noop());
            sdk.close();
        }

        assertThat(records).hasSize(3);
        assertThat(records.get(0).getAttributes().get(AttributeKey
                .stringKey(Attr.CHAIN_ID.key()))).isEqualTo(chain.toString());
        assertThat(records.get(1).getAttributes().get(AttributeKey
                .longKey(Attr.AUDIT_SEQ.key()))).isEqualTo(2L);
        assertThat(records.get(2).getAttributes().get(AttributeKey
                .stringKey(Attr.CHAIN_ID.key()))).isNull();
    }
}
