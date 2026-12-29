/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.storage;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.table.AccessSubjectsTable;
import com.sdh.healthcare.connector.core.convert.SubjectReader;
import com.sdh.healthcare.connector.core.convert.SubjectReader.Person;
import com.sdh.healthcare.connector.core.convert.SubjectReader.Subject;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.split.SplitConfig;
import com.sdh.healthcare.connector.core.storage.PatientIdentifiers.Identifier;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import javax.crypto.KeyGenerator;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.LocalInputFile;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link AccessSubjects} and {@link AccessCategories}: a
 * record's rows are keyed by its identifiers, hold whom it is about only
 * sealed under the register's KEK, and open back to it; a record no one
 * can be read from has one row with no key; a batch is one file, sorted,
 * in its day's partition.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AccessSubjectsTest
{

    /** The register's KEK. */
    private static final String KEK = "access-subjects-kek/1";

    /** When the tests' rows are written. */
    private static final Instant NOW = Instant.parse("2026-12-21T10:00:00Z");

    /** When the tests' items landed. */
    private static final Instant LANDED = Instant.parse(
            "2026-12-21T09:00:00Z");

    /** The pipeline's ID key, for the tests. */
    private final RecordIds ids = new RecordIds(new byte[32]);

    /** Reads FHIR, as the transform stage does. */
    private final SubjectReader reader = new SubjectReader(ids,
            SplitConfig.defaults("fhir"), List.of(), null);

    /** Wraps and unwraps the batches' data keys. */
    private AesKeyWrapProvider keys;

    /** The register. */
    private Table table;

    /** Its writer. */
    private AccessSubjects register;

    /** Creates the tests; JUnit runs each test on a new instance. */
    AccessSubjectsTest()
    {
    }

    /**
     * Makes a register in a catalog of its own, and its KEK.
     *
     * @throws Exception if the KEK can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("prod", Map.of(CatalogProperties.WAREHOUSE_LOCATION,
                "memory://wh-" + UUID.randomUUID()));
        table = IngestTables.accessSubjects(catalog, "sdh_gold",
                AccessSubjects.name(AccessSubjects.TRANSFORM));
        KeyGenerator generator = KeyGenerator.getInstance("AES");
        generator.init(256);
        keys = new AesKeyWrapProvider(Map.of(KEK, generator.generateKey()));
        register = new AccessSubjects(table, keys, () -> KEK, reader,
                AccessCategories.of(List.of()), AccessSubjects.TRANSFORM,
                "sdh_gold");
    }

    /**
     * A record naming a patient has a row for each of the identifier's
     * keys, holding neither the identifier nor the name in plain; each
     * row opens back to whom the record is about, and carries its place,
     * types and categories.
     *
     * @throws IOException if the file can't be read
     */
    @Test
    @SuppressWarnings("unchecked")
    void aRecordsRowsAreKeyedAndOpenToItsSubject() throws IOException
    {
        UUID item = UUID.randomUUID();
        Subject alice = reader.read("fhir", ("{\"resourceType\":\"Bundle\","
                + "\"entry\":[{\"resource\":{\"resourceType\":\"Patient\","
                + "\"identifier\":[{\"system\":\"urn:mrn\",\"value\":"
                + "\"998991\"}],\"name\":[{\"text\":\"Alice Newman\"}],"
                + "\"birthDate\":\"1970-05-01\"}},{\"resource\":"
                + "{\"resourceType\":\"MedicationRequest\"}}]}")
                .getBytes(UTF_8));

        DataFile file = register.write(List.of(new AccessSubjects.Entry(
                item, 3, "r3", 2, "ccda", alice, LANDED)), NOW).orElseThrow();
        List<Record> rows = rows(file);

        assertThat(rows).extracting(row -> row.getField(
                AccessSubjectsTable.SUBJECT_KEY))
                .containsExactlyInAnyOrderElementsOf(reader.keys(alice));
        assertThat(rows).hasSize(2).allSatisfy(row ->
        {
            assertThat(row.getField(AccessSubjectsTable.ITEM_ID))
                    .isEqualTo(item);
            assertThat(row.getField(AccessSubjectsTable.SEQ)).isEqualTo(3L);
            assertThat(row.getField(AccessSubjectsTable.RECORD_ID))
                    .isEqualTo("r3");
            assertThat(row.getField(AccessSubjectsTable.GENERATION))
                    .isEqualTo(2);
            assertThat(row.getField(AccessSubjectsTable.STAGE))
                    .isEqualTo(AccessSubjects.TRANSFORM);
            assertThat(row.getField(AccessSubjectsTable.KEK_REF))
                    .isEqualTo(KEK);
            assertThat(row.getField(AccessSubjectsTable.FORMAT))
                    .isEqualTo("ccda");
            assertThat(row.getField(AccessSubjectsTable.INTAKE))
                    .isEqualTo("sdh_gold");
            assertThat(row.getField(AccessSubjectsTable.LANDED_AT))
                    .isEqualTo(OffsetDateTime.ofInstant(LANDED,
                            ZoneOffset.UTC));
            assertThat((List<Object>) row.getField(AccessSubjectsTable.TYPES))
                    .containsExactlyInAnyOrder("fhir:Patient",
                            "fhir:MedicationRequest");
            assertThat((List<Object>) row.getField(
                    AccessSubjectsTable.CATEGORIES))
                    .containsExactly("e-prescription");
            String sealed = new String(bytes((ByteBuffer) row.getField(
                    AccessSubjectsTable.SUBJECT)), UTF_8);
            assertThat(sealed).doesNotContain("998991")
                    .doesNotContain("Alice");
            assertThat(AccessSubjects.open(keys, row).people())
                    .containsExactly(new Person(List.of(new Identifier(
                            "urn:mrn", "998991")), "Alice Newman",
                            "1970-05-01"));
        });
    }

    /**
     * A record no one can be read from has one row, with no key and no
     * subject, which opens to no one with the record's types.
     *
     * @throws IOException if the file can't be read
     */
    @Test
    @SuppressWarnings("unchecked")
    void anUnresolvedRecordHasOneRowWithNoKey() throws IOException
    {
        UUID item = UUID.randomUUID();
        Subject nobody = reader.read("fhir",
                "{\"resourceType\":\"Observation\"}".getBytes(UTF_8));

        List<Record> rows = rows(register.write(List.of(
                new AccessSubjects.Entry(item, 0, null, 1, "fhir", nobody,
                        null)), NOW).orElseThrow());

        assertThat(rows).singleElement().satisfies(row ->
        {
            assertThat(row.getField(AccessSubjectsTable.SUBJECT_KEY))
                    .isNull();
            assertThat(row.getField(AccessSubjectsTable.SUBJECT)).isNull();
            assertThat(row.getField(AccessSubjectsTable.LANDED_AT))
                    .isNull();
            assertThat((List<Object>) row.getField(
                    AccessSubjectsTable.CATEGORIES))
                    .containsExactly(AccessCategories.OTHER);
            Subject opened = AccessSubjects.open(keys, row);
            assertThat(opened.resolved()).isFalse();
            assertThat(opened.categories())
                    .containsExactly("fhir:Observation");
        });
    }

    /**
     * A batch's rows are one file in the day they were written, the
     * unresolved first and then by key; the register keeps a bloom filter
     * on the key; a batch with no records writes nothing.
     *
     * @throws IOException if the file can't be read
     */
    @Test
    void aBatchsRowsAreOneFileSortedByKey() throws IOException
    {
        UUID item = UUID.randomUUID();
        List<AccessSubjects.Entry> entries = new ArrayList<>();
        for (int seq = 0; seq < 20; seq++)
        {
            Subject subject = seq % 5 == 0 ? Subject.UNRESOLVED
                    : new Subject(List.of(new Person(List.of(new Identifier(
                            "urn:mrn", "M" + seq)), null, null)),
                            List.of("fhir:Patient"));
            entries.add(new AccessSubjects.Entry(item, seq, "r" + seq, 1,
                    "fhir", subject, LANDED));
        }

        DataFile file = register.write(entries, NOW).orElseThrow();
        List<String> keys = new ArrayList<>();
        rows(file).forEach(row -> keys.add((String) row.getField(
                AccessSubjectsTable.SUBJECT_KEY)));

        assertThat(file.recordCount()).isEqualTo(4 + 16 * 2);
        assertThat(keys.subList(0, 4)).containsOnlyNulls();
        assertThat(keys.subList(4, keys.size())).doesNotContainNull()
                .isSorted();
        assertThat(table.spec().partitionToPath(file.partition()))
                .isEqualTo("written_at_day=2026-12-21");
        assertThat(table.properties()).containsEntry(
                TableProperties.PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX
                        + AccessSubjectsTable.SUBJECT_KEY, "true");
        assertThat(register.write(List.of(), NOW)).isEmpty();
    }

    /**
     * A file of few rows has no Bloom filter, which would be a hundred
     * times the size of the rows; one of many rows has.
     *
     * @throws IOException if a file can't be read
     */
    @Test
    void onlyALargeFileHasABloomFilter() throws IOException
    {
        DataFile small = register.write(List.of(entry(0, "M1")), NOW)
                .orElseThrow();
        List<AccessSubjects.Entry> many = new ArrayList<>();
        for (int seq = 0; seq < IngestTables.BLOOM_FILTER_MIN_ROWS / 2;
                seq++)
        {
            many.add(entry(seq, "M" + seq));
        }
        DataFile large = register.write(many, NOW).orElseThrow();

        assertThat(small.recordCount()).isEqualTo(2);
        assertThat(small.fileSizeInBytes()).isLessThan(20_000);
        assertThat(hasFilter(small)).isFalse();
        assertThat(large.recordCount())
                .isEqualTo(IngestTables.BLOOM_FILTER_MIN_ROWS);
        assertThat(hasFilter(large)).isTrue();
    }

    /**
     * A lookup among more files than are read at once finds every record
     * of the patient and no one else's, in the files' order, by key or by
     * item, and opens them all, asking for each file's data key once; a
     * file that can't be read fails it.
     */
    @Test
    void findsAPatientAmongManyFiles()
    {
        int files = 3 * StoreReads.AT_ONCE;
        List<UUID> items = new ArrayList<>();
        AppendFiles append = table.newFastAppend();
        List<DataFile> written = new ArrayList<>();
        for (int index = 0; index < files; index++)
        {
            AccessSubjects.Entry wanted = entry(0,
                    index % 3 == 0 ? "ME" : "M" + index);
            AccessSubjects.Entry second = new AccessSubjects.Entry(
                    wanted.itemId(), 1, "r1", 1, "fhir", wanted.subject(),
                    LANDED);
            if (index % 3 == 0)
            {
                items.add(wanted.itemId());
            }
            written.add(register.write(List.of(wanted, second), NOW)
                    .orElseThrow());
            append.appendFile(written.getLast());
        }
        append.commit();
        String key = reader.key(new Identifier("urn:mrn", "ME"));

        List<Record> found = new ArrayList<>();
        AccessSubjects.find(table, List.of(key), found::add);
        List<Record> named = new ArrayList<>();
        AccessSubjects.named(table, null, null, items, List.of(), named::add);
        AtomicInteger unwrapped = new AtomicInteger();
        List<Subject> opened = AccessSubjects.openAll(counting(unwrapped),
                named);

        assertThat(found).hasSize(2 * items.size()).allSatisfy(row ->
                assertThat(row.getField(AccessSubjectsTable.SUBJECT_KEY))
                        .isEqualTo(key));
        assertThat(found).extracting(row -> row.getField(
                AccessSubjectsTable.ITEM_ID)).containsOnlyElementsOf(items);
        assertThat(named).hasSize(4 * items.size());
        assertThat(unwrapped.get()).isEqualTo(items.size());
        assertThat(opened).hasSameSizeAs(named);
        for (int index = 0; index < named.size(); index++)
        {
            assertThat(opened.get(index)).isEqualTo(
                    AccessSubjects.open(keys, named.get(index)));
        }
        table.io().deleteFile(written.getLast().location());
        assertThatThrownBy(() -> AccessSubjects.named(table, null, null, items,
                List.of(), row ->
                {
                })).isInstanceOf(RuntimeException.class);
    }

    /**
     * A record of someone with one identifier.
     *
     * @param seq   its number, in an item of its own
     * @param value the identifier's value
     * @return the record
     */
    private static AccessSubjects.Entry entry(long seq, String value)
    {
        return new AccessSubjects.Entry(UUID.randomUUID(), seq, "r" + seq, 1,
                "fhir", new Subject(List.of(new Person(List.of(
                        new Identifier("urn:mrn", value)), null, null)),
                        List.of("fhir:Patient")), LANDED);
    }

    /**
     * The tests' keys, counting how often one is unwrapped.
     *
     * @param unwrapped counts them
     * @return the keys
     */
    private KeyProvider counting(AtomicInteger unwrapped)
    {
        return (KeyProvider) Proxy.newProxyInstance(
                KeyProvider.class.getClassLoader(),
                new Class<?>[] {KeyProvider.class}, (proxy, method, given) ->
                {
                    if (method.getName().equals("unwrap"))
                    {
                        unwrapped.incrementAndGet();
                    }
                    return method.invoke(keys, given);
                });
    }

    /**
     * Whether a file has a Bloom filter on the key.
     *
     * @param file the file
     * @return true if it has
     * @throws IOException if it can't be read
     */
    private boolean hasFilter(DataFile file) throws IOException
    {
        Path copy = Files.createTempFile("register", ".parquet");
        try (ParquetFileReader reader = ParquetFileReader.open(
                new LocalInputFile(copy(file, copy))))
        {
            return reader.getFooter().getBlocks().getFirst().getColumns()
                    .stream().anyMatch(column ->
                            column.getBloomFilterOffset() > 0);
        }
        finally
        {
            Files.delete(copy);
        }
    }

    /**
     * Copies a file of the register to a local one.
     *
     * @param file the file
     * @param to   the local file
     * @return the local file
     * @throws IOException if it can't be copied
     */
    private Path copy(DataFile file, Path to) throws IOException
    {
        try (InputStream in = table.io().newInputFile(file.location())
                .newStream())
        {
            Files.write(to, in.readAllBytes());
        }
        return to;
    }

    /**
     * A subject sealed for one record can't be opened as another's: the
     * record's item and number are bound into its key.
     *
     * @throws IOException if the file can't be read
     */
    @Test
    void aSubjectOpensOnlyAsItsOwnRecord() throws IOException
    {
        Subject someone = new Subject(List.of(new Person(List.of(
                new Identifier("urn:mrn", "M1")), null, null)),
                List.of("fhir:Patient"));
        Record row = rows(register.write(List.of(new AccessSubjects.Entry(
                UUID.randomUUID(), 0, "r0", 1, "fhir", someone, null)), NOW)
                .orElseThrow()).getFirst();
        row.setField(AccessSubjectsTable.SEQ, 1L);

        assertThatThrownBy(() -> AccessSubjects.open(keys, row))
                .isInstanceOf(RuntimeException.class);
    }

    /**
     * The categories map the defaults' types, a buyer's entries over
     * them, each category once, and {@value AccessCategories#OTHER} for
     * none; an entry without a type or category is refused.
     */
    @Test
    void categoriesMapTypesWithTheBuyersEntriesOver()
    {
        AccessCategories defaults = AccessCategories.of(null);
        AccessCategories buyer = AccessCategories.of(List.of(
                "http://loinc.org|11502-2=lab", "x12:837 = claims"));

        assertThat(defaults.categories(List.of("http://loinc.org|34133-9",
                "http://loinc.org|60591-5", "fhir:MedicationDispense")))
                .containsExactly("patient-summary", "e-dispensation");
        assertThat(defaults.categories(List.of("x12:837")))
                .containsExactly(AccessCategories.OTHER);
        assertThat(defaults.categories(List.of()))
                .containsExactly(AccessCategories.OTHER);
        assertThat(buyer.categories(List.of("http://loinc.org|11502-2",
                "x12:837"))).containsExactly("lab", "claims");
        assertThatThrownBy(() -> AccessCategories.of(List.of("x12:837")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccessCategories.of(List.of("x12:837=")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Reads a data file's rows back.
     *
     * @param file the file
     * @return its rows, in the order written
     * @throws IOException if it can't be read
     */
    private List<Record> rows(DataFile file) throws IOException
    {
        List<Record> rows = new ArrayList<>();
        try (CloseableIterable<Record> read = Parquet.read(
                table.io().newInputFile(file.location()))
                .project(table.schema())
                .createReaderFunc(schema -> GenericParquetReaders.buildReader(
                        table.schema(), schema))
                .build())
        {
            read.forEach(row -> rows.add(row.copy()));
        }
        return rows;
    }

    /**
     * The bytes of a buffer.
     *
     * @param buffer the buffer
     * @return its remaining bytes
     */
    private static byte[] bytes(ByteBuffer buffer)
    {
        ByteBuffer copy = buffer.duplicate();
        byte[] bytes = new byte[copy.remaining()];
        copy.get(bytes);
        return bytes;
    }
}
