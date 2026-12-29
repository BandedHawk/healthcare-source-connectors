/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordStored;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordTransformed;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.StorageRef;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage;
import com.sdh.healthcare.connector.contract.message.MessageType;
import com.sdh.healthcare.connector.contract.message.StageMessages;
import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.convert.DocumentIdentity;
import com.sdh.healthcare.connector.core.convert.Representation;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.publish.OutboundMessage;
import com.sdh.healthcare.connector.core.restrictions.RecordCoverage;
import com.sdh.healthcare.connector.core.restrictions.Restriction;
import com.sdh.healthcare.connector.core.restrictions.RestrictionBasis;
import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import com.sdh.healthcare.connector.core.split.ResumePoint;
import com.sdh.healthcare.connector.core.split.SplitRecord;
import com.sdh.healthcare.connector.core.storage.IngestTables;
import com.sdh.healthcare.connector.core.storage.PatientIndex;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter.WrittenRecord;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter;
import com.sdh.healthcare.connector.reader.QueueReader;
import com.sdh.healthcare.connector.stage.StageOutput;
import com.sdh.healthcare.connector.stage.StageRegistry;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import javax.crypto.KeyGenerator;
import javax.sql.DataSource;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests the lockbox's matching (LOCKBOX.md §6.3, LB2) as the transform
 * stage runs it, on an in-memory catalog with a patient index and the
 * register on PostgreSQL: a record stored is matched before it is
 * committed; stored records are found by two passes over the patient
 * index, a record found by both written once; the restriction is then
 * tested and made active, or left resolving if its test fails.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class RestrictionPassesTest
{

    /** How many schemas have been handed out. */
    static final AtomicInteger SCHEMAS = new AtomicInteger();

    /** The namespace every table is in. */
    static final String NS = "sdh_ingest";

    /** The KEK the tables' data keys are wrapped with. */
    static final String KEK = "records-kek/1";

    /** The register's KEK. */
    static final String REGISTER_KEK = "restrictions-kek/1";

    /** The gold table's name. */
    static final String GOLD = "bundles";

    /** When the first batch and the first pass run. */
    static final Instant NOW = Instant.parse("2026-12-22T10:00:00Z");

    /** How long after the first pass the second runs. */
    static final Duration GAP = Duration.ofHours(1);

    /** The person restricted. */
    static final String ALICE = "{\"resourceType\":\"Bundle\",\"type\":"
            + "\"collection\",\"entry\":[{\"fullUrl\":\"urn:uuid:p1\","
            + "\"resource\":{\"resourceType\":\"Patient\",\"identifier\":"
            + "[{\"system\":\"urn:mrn\",\"value\":\"998991\"}]}},"
            + "{\"fullUrl\":\"urn:uuid:o%d\",\"resource\":{\"resourceType\":"
            + "\"Observation\"}}]}";

    /** Another person. */
    static final String BOB = "{\"resourceType\":\"Bundle\",\"type\":"
            + "\"collection\",\"entry\":[{\"fullUrl\":\"urn:uuid:p2\","
            + "\"resource\":{\"resourceType\":\"Patient\",\"identifier\":"
            + "[{\"system\":\"urn:mrn\",\"value\":\"112233\"}]}}]}";

    /** The database. */
    final DataSource database = TestPostgres.get().getPostgresDatabase();

    /** This test's schema. */
    final String schema = "matching_" + SCHEMAS.incrementAndGet();

    /** The pipeline's ID key. */
    final RecordIds ids = new RecordIds(new byte[32]);

    /** Holds the KEKs. */
    AesKeyWrapProvider kms;

    /** The catalog, named "prod". */
    InMemoryCatalog catalog;

    /** The convert stage's table. */
    Table records;

    /** Gold. */
    Table gold;

    /** The patient index. */
    Table patients;

    /** Reads every table. */
    QueueReader reader;

    /** The register. */
    RestrictionRegister register;

    /** Resolves scopes against records. */
    RecordCoverage coverage;

    /** Each batch's item. */
    UUID item;

    /** Creates the tests; JUnit runs each test on a new instance. */
    RestrictionPassesTest()
    {
    }

    /**
     * Makes the keys, the catalog and its tables, the reader and the
     * register.
     *
     * @throws Exception if they can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        KeyGenerator aes = KeyGenerator.getInstance("AES");
        aes.init(256);
        kms = new AesKeyWrapProvider(Map.of(KEK, aes.generateKey(),
                REGISTER_KEK, aes.generateKey()));
        catalog = new InMemoryCatalog();
        catalog.initialize("prod", Map.of(CatalogProperties.WAREHOUSE_LOCATION,
                "memory://wh-" + UUID.randomUUID()));
        records = IngestTables.sharedRecords(catalog, NS);
        gold = IngestTables.shared(catalog, NS, GOLD);
        patients = IngestTables.patientIndex(catalog, NS,
                PatientIndex.name(GOLD), NOW);
        reader = QueueReader.builder().unrestricted().catalog(catalog)
                .expectedCatalogName("prod").keyProvider(kms).build();
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute("CREATE SCHEMA " + schema);
        }
        register = new RestrictionRegister(database, schema, kms,
                () -> REGISTER_KEK, ids);
        register.create();
        coverage = new RecordCoverage(new DocumentIdentity(ids, null));
    }

    /** Closes the reader. */
    @AfterEach
    void tearDown()
    {
        reader.close();
    }

    /**
     * The transform stage's processor, matching its batches if given the
     * matching.
     *
     * @param matching the matching; null for none
     * @return it
     */
    RecordStageProcessor transform(RestrictionMatching matching)
    {
        RecordStageProcessor processor = new RecordStageProcessor(
                new UpperTransform(StageMessages.TRANSFORM), reader,
                new RecordStageProcessor.Tables(new RecordTable("prod", NS,
                        "records", records), new RecordStageProcessor.Sink(
                                new RecordTable("prod", NS, GOLD, gold), kms,
                                KEK, ids).withPatients(patients), null),
                64L << 20, null, Clock.fixed(NOW, ZoneOffset.UTC), null);
        processor.setRestrictions(matching);
        return processor;
    }

    /**
     * Stores records through the transform stage, as a batch of one item.
     *
     * @param processor the processor
     * @param texts     the records' JSON
     * @return their gold record IDs
     * @throws Exception if they can't be stored
     */
    List<String> store(RecordStageProcessor processor, String... texts)
            throws Exception
    {
        item = UUID.randomUUID();
        RecordBatchWriter writer = new RecordBatchWriter(records, kms, KEK,
                ids, NOW);
        long offset = 0;
        for (int seq = 0; seq < texts.length; seq++)
        {
            writer.addBytes(item, seq, "ccda", SplitRecord.ofRange(offset,
                    texts[seq].length(), ResumePoint.at(offset
                            + texts[seq].length())),
                    texts[seq].getBytes(UTF_8), Representation.json("ccda/2"),
                    null, -1, null);
            offset += texts[seq].length();
        }
        DataFile file = writer.finish();
        records.newAppend().appendFile(file).commit();
        StorageRef ref = new StorageRef("prod", NS, "records",
                writer.ingestedDate(), records.currentSnapshot().snapshotId(),
                writer.kekRef());
        List<StageOutput<RecordStageProcessor.Prepared>> outputs =
                new ArrayList<>();
        for (WrittenRecord record : writer.written())
        {
            int seq = (int) record.seq();
            outputs.add(processor.process(new RecordStored(record.recordId(),
                    item, seq, record.sourceOffset(), record.sourceLength(),
                    "ccda", Representation.JSON, "ccda/2",
                    record.plaintextLength(), record.chunkCount(), ref, null,
                    "convert-v", null, null, false, null, seq, "m" + seq,
                    null), 1));
        }
        List<String> stored = new ArrayList<>();
        for (ConnectorMessage sent : processor.commit(outputs))
        {
            stored.add(((RecordTransformed) sent).recordId());
        }
        return stored;
    }

    /**
     * A restriction for Alice, by her medical record number.
     *
     * @param id        its name
     * @param purposes  the purposes it names; empty for all
     * @param exception a nested permit for some purposes; empty for none
     * @return it
     */
    static Restriction aliceRestricted(String id, List<String> purposes,
            List<String> exception)
    {
        List<Restriction.Provision> exceptions = exception.isEmpty()
                ? List.of() : List.of(provision(true, exception));
        Restriction.Provision deny = new Restriction.Provision(false, null,
                null, null, null, List.of(), List.of(), purposes, List.of(),
                List.of(), List.of(), List.of(), List.of(), exceptions);
        return new Restriction(id, RestrictionBasis.ONTARIO_PHIPA, false,
                List.of(new Restriction.Identifier("urn:mrn", "998991")),
                deny, "{}".getBytes(UTF_8));
    }

    /**
     * A provision naming only purposes.
     *
     * @param permit   whether it permits
     * @param purposes its purposes
     * @return it
     */
    static Restriction.Provision provision(boolean permit,
            List<String> purposes)
    {
        return new Restriction.Provision(permit, null, null, null, null,
                List.of(), List.of(), purposes, List.of(), List.of(),
                List.of(), List.of(), List.of(), List.of());
    }

    /**
     * The passes, run at a time.
     *
     * @param at the time
     * @return them
     */
    RestrictionPasses passes(Instant at)
    {
        return new RestrictionPasses(register, coverage, patients,
                new RecordTable("prod", NS, GOLD, gold), reader, database,
                schema, GAP, Clock.fixed(at, ZoneOffset.UTC));
    }

    /**
     * The register's rows of covered records: each record's ID, how it
     * was found.
     *
     * @return them, by record ID
     * @throws Exception if they can't be read
     */
    Map<String, String> covered() throws Exception
    {
        Map<String, String> found = new TreeMap<>();
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement();
             ResultSet rows = statement.executeQuery("SELECT record_id,"
                     + " found_by, resources FROM " + schema + "."
                     + RestrictionRegister.RESTRICTED_RECORDS))
        {
            while (rows.next())
            {
                assertThat(rows.getString(3)).isEqualTo(RecordCoverage.ALL);
                assertThat(found.put(rows.getString(1), rows.getString(2)))
                        .isNull();
            }
        }
        return found;
    }

    /**
     * A record stored while a restriction is in force for its patient is
     * matched in its batch, before it is committed; another person's
     * isn't.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void matchesARecordAsItIsStored() throws Exception
    {
        register.receive(aliceRestricted("urn:x|lock-1", List.of(),
                List.of()), "operator", "test");
        RestrictionMatching matching = new RestrictionMatching(register,
                coverage);

        List<String> stored = store(transform(matching),
                ALICE.formatted(1), BOB);

        assertThat(covered()).containsExactly(Map.entry(stored.get(0),
                RestrictionRegister.AT_TRANSFORM));
    }

    /**
     * Records stored before the restriction are found by its first pass;
     * one stored after the first pass by a batch that didn't see it, by
     * the second, one interval later; each written once; then the test
     * passes and it is made active.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void findsStoredRecordsInTwoPassesThenActivates() throws Exception
    {
        String before = store(transform(null), ALICE.formatted(1), BOB)
                .get(0);
        register.receive(aliceRestricted("urn:x|lock-1", List.of(),
                List.of()), "operator", "test");

        passes(NOW).run();
        assertThat(covered()).containsExactly(Map.entry(before,
                RestrictionRegister.BY_INDEX));
        passes(NOW.plus(Duration.ofMinutes(5))).run();
        assertThat(register.resolving(10).getFirst().passes()).isEqualTo(1);

        String during = store(transform(null), ALICE.formatted(2)).get(0);
        passes(NOW.plus(GAP)).run();

        assertThat(covered()).containsOnlyKeys(before, during);
        assertThat(register.resolving(10)).isEmpty();
        assertThat(register.latest("urn:x|lock-1").orElseThrow().status())
                .isEqualTo(RestrictionRegister.ACTIVE);
    }

    /**
     * A restriction its own exception lifts for the reader it would be
     * tested as fails its test, and stays resolving, so its records stay
     * held back from every reader.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void leavesARestrictionThatFailsItsTestResolving() throws Exception
    {
        store(transform(null), ALICE.formatted(1));
        register.receive(aliceRestricted("urn:x|lock-2", List.of(
                "http://terminology.hl7.org/CodeSystem/v3-ActReason|TREAT"),
                List.of("http://terminology.hl7.org/CodeSystem/v3-ActReason"
                        + "|TREAT")), "operator", "test");

        passes(NOW).run();
        passes(NOW.plus(GAP)).run();
        passes(NOW.plus(GAP).plus(Duration.ofMinutes(1))).run();

        assertThat(register.latest("urn:x|lock-2").orElseThrow().status())
                .isEqualTo(RestrictionRegister.RESOLVING);
        assertThat(register.resolving(10).getFirst().passes()).isEqualTo(2);
    }

    /**
     * A restriction's first pass run as it is received holds its stored
     * records back at once; the duty then counts it, waits the gap, and
     * runs only the second; a pass noted twice from one start is counted
     * once (LB6).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void runsTheFirstPassAtReceiptAndCountsItOnce() throws Exception
    {
        String before = store(transform(null), ALICE.formatted(1), BOB)
                .get(0);
        register.receive(aliceRestricted("urn:x|lock-3", List.of(),
                List.of()), "operator", "test");
        RestrictionRegister.Resolving received = register.resolving(
                "urn:x|lock-3").orElseThrow();

        assertThat(passes(NOW).firstPass("urn:x|lock-3")).contains(1);
        assertThat(covered()).containsExactly(Map.entry(before,
                RestrictionRegister.BY_INDEX));
        assertThat(passes(NOW).firstPass("urn:x|lock-3")).isEmpty();
        assertThat(register.passed("urn:x|lock-3", received.version(),
                received.passes(), NOW)).isFalse();

        passes(NOW.plus(Duration.ofMinutes(5))).run();
        assertThat(register.resolving("urn:x|lock-3").orElseThrow()
                .passes()).isEqualTo(1);
        passes(NOW.plus(GAP)).run();
        assertThat(register.latest("urn:x|lock-3").orElseThrow().status())
                .isEqualTo(RestrictionRegister.ACTIVE);
        assertThat(passes(NOW).firstPass("urn:x|unknown")).isEmpty();
    }

    /**
     * The second pass runs as soon as every batch running at the first has
     * ended, by the stage's own claims, and not before: a record such a
     * batch stores is found by it.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void runsTheSecondPassOnceTheBatchesRunningAtTheFirstEnd()
            throws Exception
    {
        StageRegistry claims = new StageRegistry(database, schema,
                "transform", "pod-a", Duration.ofSeconds(10));
        claims.createTablesIfMissing();
        UUID early = UUID.randomUUID();
        claims.claim("early", early, Duration.ofMinutes(5));
        Instant first = Instant.now().plusSeconds(1);
        register.receive(aliceRestricted("urn:x|lock-4", List.of(),
                List.of()), "operator", "test");
        passes(first).run();

        Instant soon = first.plus(Duration.ofMinutes(2));
        passes(soon).settledBy(claims::claimedBy).run();
        assertThat(register.resolving("urn:x|lock-4").orElseThrow()
                .passes()).isEqualTo(1);

        String during = store(transform(null), ALICE.formatted(2)).get(0);
        claims.store(List.of(new StageRegistry.Entry("early", early,
                "d-early", "v1", false, new OutboundMessage("m-early",
                        MessageType.RECORD_TRANSFORMED, early, "early",
                        new byte[] {1}))));
        passes(soon).settledBy(claims::claimedBy).run();

        assertThat(covered()).containsOnlyKeys(during);
        assertThat(register.latest("urn:x|lock-4").orElseThrow().status())
                .isEqualTo(RestrictionRegister.ACTIVE);
    }

    /**
     * The second pass isn't run within a minute of the first, whose clock
     * may differ from the claims', nor put off past the gap by a claim
     * that never ends.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void boundsTheWaitForTheSecondPass() throws Exception
    {
        register.receive(aliceRestricted("urn:x|lock-5", List.of(),
                List.of()), "operator", "test");
        passes(NOW).run();

        passes(NOW.plusSeconds(59)).settledBy(by -> false).run();
        assertThat(register.resolving("urn:x|lock-5").orElseThrow()
                .passes()).isEqualTo(1);
        passes(NOW.plus(GAP)).settledBy(by -> true).run();
        assertThat(register.latest("urn:x|lock-5").orElseThrow().status())
                .isEqualTo(RestrictionRegister.ACTIVE);
    }
}
