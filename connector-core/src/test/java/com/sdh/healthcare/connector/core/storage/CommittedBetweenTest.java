/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.storage;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.contract.table.RecordsTable;
import com.sdh.healthcare.connector.core.TestCatalogs;
import com.sdh.healthcare.connector.core.checkpoint.FencedCommitter;
import com.sdh.healthcare.connector.core.checkpoint.LeaseToken;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import javax.crypto.KeyGenerator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.junit.jupiter.api.Test;

/**
 * Finding the records committed in a span, as a reconciler does
 * (DESIGN.md (jd)): read a file at a time, several at once, only the small
 * columns' pages, the answer is the one Iceberg's own reader gives.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class CommittedBetweenTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    CommittedBetweenTest()
    {
    }

    /**
     * Forty files, an hour apart, some records in more than one chunk:
     * the records of the files in the span, and only their first chunks,
     * are found, as a scan finds them.
     *
     * @throws Exception if the table can't be written or read
     */
    @Test
    void findsTheRecordsCommittedInTheSpanAsAScanDoes() throws Exception
    {
        Table table = IngestTables.records(TestCatalogs.jdbc().newClient(),
                "ns_" + UUID.randomUUID().toString().replace("-", ""));
        FencedCommitter committer = new FencedCommitter(new LeaseToken()
        {
            @Override
            public long epoch()
            {
                return 1;
            }

            @Override
            public void checkHeld()
            {
            }
        });
        committer.establish(table);
        KeyGenerator generator = KeyGenerator.getInstance("AES");
        generator.init(256);
        AesKeyWrapProvider keys = new AesKeyWrapProvider(
                Map.of("kek-1", generator.generateKey()));
        Random random = new Random(11);
        Instant start = Instant.parse("2026-12-15T00:00:00Z");
        Map<UUID, Set<String>> expected = new HashMap<>();
        Instant from = start.plus(Duration.ofHours(10));
        Instant to = start.plus(Duration.ofHours(30));
        for (int batch = 0; batch < 40; batch++)
        {
            Instant at = start.plus(Duration.ofHours(batch));
            UUID itemId = UUID.randomUUID();
            DataFile file;
            try (RecordBatchWriter writer = new RecordBatchWriter(table, keys,
                    "kek-1", new RecordIds(new byte[32]), at))
            {
                for (long seq = 0; seq < 5; seq++)
                {
                    byte[] plaintext =
                            new byte[seq == 4 ? 9 << 20 : 1_000];
                    random.nextBytes(plaintext);
                    RecordBatchWriter.WrittenRecord written = writer.add(
                            new RecordBatchWriter.RecordInput(itemId, seq,
                                    0, "ccda", plaintext));
                    if (!at.isBefore(from) && at.isBefore(to))
                    {
                        expected.computeIfAbsent(itemId,
                                item -> new HashSet<>())
                                .add(written.recordId());
                    }
                }
                file = writer.finish();
            }
            DataFile appended = file;
            committer.commit(table, transaction -> transaction
                    .newFastAppend().appendFile(appended).commit());
        }

        Map<UUID, Set<String>> found =
                CommittedRecords.committedBetween(table, from, to);

        assertThat(found).isEqualTo(expected).hasSize(20);
        assertThat(found).isEqualTo(scan(table, from, to));
    }

    /**
     * The records committed in a span, by Iceberg's own reader.
     *
     * @param table the table
     * @param from  the span's start
     * @param to    its end
     * @return each item's record IDs
     * @throws Exception if the table can't be read
     */
    private static Map<UUID, Set<String>> scan(Table table, Instant from,
            Instant to) throws Exception
    {
        Map<UUID, Set<String>> found = new HashMap<>();
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                .where(Expressions.and(
                        Expressions.equal(RecordsTable.CHUNK_INDEX, 0),
                        Expressions.greaterThanOrEqual(
                                RecordsTable.INGESTED_AT, from.toString()),
                        Expressions.lessThan(RecordsTable.INGESTED_AT,
                                to.toString())))
                .select(RecordsTable.ITEM_ID, RecordsTable.RECORD_ID)
                .build())
        {
            for (Record row : rows)
            {
                found.computeIfAbsent(
                        (UUID) row.getField(RecordsTable.ITEM_ID),
                        item -> new HashSet<>())
                        .add((String) row.getField(RecordsTable.RECORD_ID));
            }
        }
        return found;
    }
}
