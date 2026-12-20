/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.contract.table.RecordIssue;
import com.sdh.healthcare.connector.contract.table.RecordsTable;
import java.io.IOException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;

/**
 * The records a stage stored in a span with warnings, for the producer's
 * report ({@code producer-report --warnings}; DESIGN.md (jn)): the rows of
 * its sink stored in the span, by {@code ingested_at}, that kept issues
 * and no error, the first chunk of each, their warnings decoded; the
 * latest row of each document. Only the plain columns are read, not the
 * record, so no PHI.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class WarnedRecords
{

    /** Not made. */
    private WarnedRecords()
    {
    }

    /**
     * Reads them.
     *
     * @param sink  the stage's sink
     * @param from  the span's start, inclusive
     * @param to    its end, exclusive
     * @param limit the most returned
     * @return the records, earliest stored first
     * @throws IOException if the table can't be read
     */
    public static List<FailureAdmin.Warned> read(Table sink, Instant from,
            Instant to, int limit) throws IOException
    {
        sink.refresh();
        if (sink.currentSnapshot() == null)
        {
            return List.of();
        }
        Expression span = Expressions.and(
                Expressions.greaterThanOrEqual(RecordsTable.INGESTED_AT,
                        micros(from)),
                Expressions.lessThan(RecordsTable.INGESTED_AT, micros(to)),
                Expressions.notNull(RecordsTable.ISSUES),
                Expressions.isNull(RecordsTable.ERROR_CODE),
                Expressions.equal(RecordsTable.CHUNK_INDEX, 0));
        Map<String, FailureAdmin.Warned> latest = new LinkedHashMap<>();
        try (CloseableIterable<Record> rows = IcebergGenerics.read(sink)
                .where(span)
                .select(RecordsTable.ITEM_ID, RecordsTable.SEQ,
                        RecordsTable.INGESTED_AT, RecordsTable.ISSUES,
                        RecordsTable.CHUNK_INDEX, RecordsTable.ERROR_CODE)
                .build())
        {
            for (Record row : rows)
            {
                List<RecordIssue> warnings = RecordIssue.decode(
                        (String) row.getField(RecordsTable.ISSUES)).stream()
                        .filter(issue -> issue.severity()
                                == RecordIssue.Severity.WARNING)
                        .toList();
                if (warnings.isEmpty())
                {
                    continue;
                }
                UUID itemId = (UUID) row.getField(RecordsTable.ITEM_ID);
                long seq = ((Number) row.getField(RecordsTable.SEQ))
                        .longValue();
                Instant storedAt = ((OffsetDateTime) row.getField(
                        RecordsTable.INGESTED_AT)).toInstant();
                latest.merge(itemId + ":" + seq, new FailureAdmin.Warned(
                        itemId, seq, storedAt, warnings),
                        (was, now) -> now.storedAt().isAfter(was.storedAt())
                                ? now : was);
            }
        }
        return latest.values().stream()
                .sorted(Comparator.comparing(FailureAdmin.Warned::storedAt)
                        .thenComparing(FailureAdmin.Warned::itemId)
                        .thenComparingLong(FailureAdmin.Warned::seq))
                .limit(limit).toList();
    }

    /**
     * Microseconds since the epoch, as Iceberg compares timestamps.
     *
     * @param at the instant
     * @return its microseconds
     */
    private static long micros(Instant at)
    {
        return ChronoUnit.MICROS.between(Instant.EPOCH, at);
    }
}
