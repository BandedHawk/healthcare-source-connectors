/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.storage;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.contract.table.PatientIndexTable;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link PatientIndex}: its keys say nothing without the ID key,
 * a lookup by system and value or by value alone finds what a record
 * names, and the index holds its rows by day, sorted by key.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class PatientIndexTest
{

    /** A medical record number's system. */
    private static final String MRN = "urn:oid:2.16.840.1.113883.19.5";

    /** A day's records. */
    private static final Instant MONDAY = Instant.parse(
            "2026-11-30T10:00:00Z");

    /** The next day's. */
    private static final Instant TUESDAY = Instant.parse(
            "2026-12-01T10:00:00Z");

    /** Makes the keys. */
    private final RecordIds ids = new RecordIds(key((byte) 1));

    /** The index. */
    private Table index;

    /** Creates the tests; JUnit runs each test on a new instance. */
    PatientIndexTest()
    {
    }

    /** Makes an index in a catalog of its own. */
    @BeforeEach
    void setUp()
    {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("prod", Map.of(CatalogProperties.WAREHOUSE_LOCATION,
                "memory://wh-" + UUID.randomUUID()));
        index = IngestTables.patientIndex(catalog, "sdh_ingest",
                PatientIndex.name("gold"), MONDAY);
    }

    /**
     * Each identifier gives a key of its system and value and one of its
     * value alone; neither holds the identifier, and another ID key gives
     * others.
     */
    @Test
    void keysSayNothingWithoutTheIdKey()
    {
        PatientIdentifiers.Identifier mrn =
                new PatientIdentifiers.Identifier(MRN, "998991");
        Set<String> keys = PatientIndex.keys(ids, List.of(mrn));

        assertThat(keys).hasSize(2).allSatisfy(key -> assertThat(key)
                .doesNotContain("998991").matches("[a-z2-7]{52}"));
        assertThat(keys).contains(PatientIndex.keyOf(ids, mrn),
                PatientIndex.keyOf(ids,
                        PatientIdentifiers.Identifier.parse("998991")));
        assertThat(PatientIndex.keys(new RecordIds(key((byte) 2)),
                List.of(mrn))).doesNotContainAnyElementsOf(keys);
        // A value under another system has the same value key only.
        assertThat(PatientIndex.keys(ids, List.of(
                new PatientIdentifiers.Identifier("other", "998991"))))
                .containsOnlyOnce(PatientIndex.keyOf(ids,
                        PatientIdentifiers.Identifier.parse("998991")))
                .doesNotContain(PatientIndex.keyOf(ids, mrn));
        // A system's and value's join can't be moved: a|bc isn't ab|c.
        assertThat(PatientIndex.keyOf(ids,
                new PatientIdentifiers.Identifier("a", "bc")))
                .isNotEqualTo(PatientIndex.keyOf(ids,
                        new PatientIdentifiers.Identifier("ab", "c")));
    }

    /**
     * A lookup finds the records naming an identifier, each once though
     * its rows were written twice, over the span asked, and nothing for an
     * identifier no record names.
     */
    @Test
    void findsTheRecordsNamingAPatientOverASpan()
    {
        UUID item = UUID.randomUUID();
        PatientIdentifiers.Identifier alice = PatientIdentifiers.Identifier
                .parse(MRN + "|998991");
        PatientIdentifiers.Identifier bob = PatientIdentifiers.Identifier
                .parse(MRN + "|12345");
        append(MONDAY, entry(item, 0, "r0", alice), entry(item, 1, "r1", bob));
        append(TUESDAY, entry(item, 2, "r2", alice));
        // A batch tried again writes its rows again.
        append(TUESDAY, entry(item, 2, "r2", alice));

        List<PatientIndex.Found> all = PatientIndex.find(index,
                List.of(PatientIndex.keyOf(ids, alice)), null, null);
        List<PatientIndex.Found> byValue = PatientIndex.find(index,
                List.of(PatientIndex.keyOf(ids,
                        PatientIdentifiers.Identifier.parse("998991"))),
                null, null);
        List<PatientIndex.Found> tuesday = PatientIndex.find(index,
                List.of(PatientIndex.keyOf(ids, alice)),
                Instant.parse("2026-12-01T00:00:00Z"), null);
        List<PatientIndex.Found> none = PatientIndex.find(index,
                List.of(PatientIndex.keyOf(ids,
                        PatientIdentifiers.Identifier.parse("other|998991"))),
                null, null);

        assertThat(all).extracting(PatientIndex.Found::recordId)
                .containsExactlyInAnyOrder("r0", "r2");
        assertThat(all).filteredOn(found -> found.recordId().equals("r2"))
                .singleElement().satisfies(found ->
                {
                    assertThat(found.itemId()).isEqualTo(item);
                    assertThat(found.seq()).isEqualTo(2);
                    assertThat(found.ingestedAt()).isEqualTo(TUESDAY);
                });
        assertThat(byValue).extracting(PatientIndex.Found::recordId)
                .containsExactlyInAnyOrder("r0", "r2");
        assertThat(tuesday).extracting(PatientIndex.Found::recordId)
                .containsExactly("r2");
        assertThat(none).isEmpty();
    }

    /**
     * A batch's rows go in one file in its day's partition, sorted by key,
     * and the index keeps a bloom filter on the key.
     *
     * @throws IOException if the file can't be read
     */
    @Test
    void aBatchsRowsAreOneFileSortedByKey() throws IOException
    {
        List<PatientIndex.Entry> entries = new ArrayList<>();
        UUID item = UUID.randomUUID();
        for (int seq = 0; seq < 50; seq++)
        {
            entries.add(entry(item, seq, "r" + seq,
                    PatientIdentifiers.Identifier.parse(MRN + "|" + seq)));
        }
        DataFile file = PatientIndex.write(index, entries, MONDAY)
                .orElseThrow();

        List<String> keys = new ArrayList<>();
        try (CloseableIterable<Record> rows = Parquet.read(
                index.io().newInputFile(file.location()))
                .project(index.schema())
                .createReaderFunc(schema -> GenericParquetReaders.buildReader(
                        index.schema(), schema))
                .build())
        {
            rows.forEach(row -> keys.add((String) row.getField(
                    PatientIndexTable.PATIENT_KEY)));
        }
        assertThat(keys).hasSize(100).isSorted();
        assertThat(file.recordCount()).isEqualTo(100);
        assertThat(index.spec().partitionToPath(file.partition()))
                .isEqualTo("ingested_at_day=2026-11-30");
        assertThat(index.properties()).containsEntry(
                TableProperties.PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX
                        + PatientIndexTable.PATIENT_KEY, "true");
        assertThat(PatientIndex.write(index, List.of(), MONDAY)).isEmpty();
    }

    /**
     * A new index holds every record from when it was made; indexing an
     * earlier span moves that back, never forward.
     */
    @Test
    void indexedFromMovesOnlyBack()
    {
        assertThat(PatientIndex.indexedFrom(index)).contains(MONDAY);

        Instant earlier = Instant.parse("2026-11-01T00:00:00Z");
        assertThat(PatientIndex.indexedFrom(index, earlier))
                .isEqualTo(earlier);
        assertThat(PatientIndex.indexedFrom(index, TUESDAY))
                .isEqualTo(earlier);
        assertThat(PatientIndex.indexedFrom(index)).contains(earlier);
    }

    /**
     * An entry for a record naming one patient.
     *
     * @param item     its item
     * @param seq      its number
     * @param recordId its ID
     * @param patient  the patient
     * @return the entry
     */
    private PatientIndex.Entry entry(UUID item, long seq, String recordId,
            PatientIdentifiers.Identifier patient)
    {
        return new PatientIndex.Entry(item, seq, recordId,
                PatientIndex.keys(ids, List.of(patient)));
    }

    /**
     * Writes and commits a batch's rows.
     *
     * @param at      when the batch was written
     * @param entries its records
     */
    private void append(Instant at, PatientIndex.Entry... entries)
    {
        DataFile file = PatientIndex.write(index, Arrays.asList(entries), at)
                .orElseThrow();
        index.newAppend().appendFile(file).commit();
    }

    /**
     * An ID key of one byte repeated.
     *
     * @param fill the byte
     * @return the key
     */
    private static byte[] key(byte fill)
    {
        byte[] key = new byte[32];
        Arrays.fill(key, fill);
        return key;
    }
}
