/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.reader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.contract.audit.ReadAudit;
import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordLocation;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.StorageRef;
import com.sdh.healthcare.connector.contract.table.RecordsTable;
import com.sdh.healthcare.connector.core.checkpoint.FencedCommitter;
import com.sdh.healthcare.connector.core.checkpoint.LeaseToken;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import com.sdh.healthcare.connector.core.storage.IngestTables;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter.RecordInput;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter.WrittenRecord;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import javax.crypto.KeyGenerator;
import javax.sql.DataSource;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

/**
 * Tests the lockbox through {@link QueueReader}, on gold rows and a
 * register as the stages leave them (LOCKBOX.md §6.4, §6.5): what a reader
 * gets, what it is told, and what is audited.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class QueueReaderLockboxTest
{

    /** The namespace the records table is in. */
    static final String NS = "sdh_gold";

    /** A gold record: a Bundle with a patient and a result. */
    static final byte[] BUNDLE = ("{\"resourceType\":\"Bundle\","
            + "\"type\":\"collection\",\"entry\":["
            + "{\"fullUrl\":\"urn:uuid:p\",\"resource\":{\"resourceType\":"
            + "\"Patient\",\"id\":\"p\"}},"
            + "{\"fullUrl\":\"urn:uuid:o\",\"resource\":{\"resourceType\":"
            + "\"Observation\",\"id\":\"o\",\"subject\":{\"reference\":"
            + "\"urn:uuid:p\"}}}]}").getBytes(StandardCharsets.UTF_8);

    /** The register, its schema and the reader's login. */
    final LockboxTest register = new LockboxTest();

    /** The records KEK. */
    AesKeyWrapProvider kms;

    /** The catalog. */
    InMemoryCatalog catalog;

    /** The records table. */
    Table table;

    /** The reads audited. */
    final List<ReadAudit.RecordRead> reads = new ArrayList<>();

    /** Creates the tests. */
    QueueReaderLockboxTest()
    {
    }

    /**
     * Makes the register and the records table.
     *
     * @throws Exception if they can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        register.register();
        KeyGenerator aes = KeyGenerator.getInstance("AES");
        aes.init(256);
        kms = new AesKeyWrapProvider(Map.of("records-kek/1",
                aes.generateKey()));
        catalog = new InMemoryCatalog();
        catalog.initialize("prod", Map.of(CatalogProperties.WAREHOUSE_LOCATION,
                "memory://wh-" + UUID.randomUUID()));
        table = IngestTables.records(catalog, NS);
    }

    /**
     * Writes records as the transform stage does, each with its row's
     * {@code policy}.
     *
     * @param policies each record's policy column; null for none
     * @return where each is
     */
    List<RecordLocation> gold(String... policies)
    {
        FencedCommitter committer = new FencedCommitter(new LeaseToken()
        {
            public long epoch()
            {
                return 1;
            }

            public void checkHeld()
            {
            }
        });
        committer.establish(table);
        RecordBatchWriter writer = new RecordBatchWriter(table, kms,
                "records-kek/1", new RecordIds(new byte[32]), Instant.now());
        UUID itemId = UUID.randomUUID();
        for (int seq = 0; seq < policies.length; seq++)
        {
            byte[] record = (new String(BUNDLE, StandardCharsets.UTF_8)
                    .replace("\"collection\"", "\"collection\",\"id\":\""
                            + seq + "\"")).getBytes(StandardCharsets.UTF_8);
            // The policy goes on the row as it is added.
            writer.policy(itemId, seq, policies[seq]);
            writer.add(new RecordInput(itemId, seq, seq * 1000L, "ccda",
                    record));
        }
        DataFile file = writer.finish();
        Snapshot snapshot = committer.commit(table, transaction ->
                transaction.newFastAppend().appendFile(file).commit());
        StorageRef ref = new StorageRef("prod", NS, RecordsTable.DEFAULT_NAME,
                writer.ingestedDate(), snapshot.snapshotId(),
                writer.kekRef());
        List<RecordLocation> locations = new ArrayList<>();
        for (WrittenRecord written : writer.written())
        {
            locations.add(new RecordLocation(written.recordId(),
                    written.itemId(), written.seq(),
                    written.plaintextLength(), written.chunkCount(),
                    writer.locate(ref, file, written)));
        }
        return locations;
    }

    /**
     * Starts a reader with the register.
     *
     * @return the builder
     */
    QueueReader.Builder reader()
    {
        return QueueReader.builder().catalog(catalog).keyProvider(kms)
                .auditAs("svc-fhir-load").purpose("TREAT")
                .audit(reads::add)
                .restrictions(register.readerLogin, register.schema)
                .identifier("urn:ietf:rfc:3986", "urn:sdh:reader:fhir-load");
    }

    /**
     * A record a restriction covers in part comes without what it covers,
     * flagged {@code REDACTED}, audited {@code partial} with the
     * restriction; one no one restricted comes as stored, streamed,
     * audited {@code read}.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void leavesOutWhatARestrictionCoversAndAuditsIt() throws Exception
    {
        List<RecordLocation> records = gold(null, null);
        register.keep(records.get(0).recordId(), "r-obs", "active", "deny",
                "ontario-phipa", "{\"type\":\"deny\"}",
                "[\"Observation/o\"]", Instant.now().minusSeconds(60), null);

        try (QueueReader reader = reader().build())
        {
            QueueReader.Opened opened = reader.open(records.get(0),
                    1 << 20);
            assertThat(opened.partial()).isTrue();
            assertThat(opened.part2()).isFalse();
            String text = new String(opened.content(),
                    StandardCharsets.UTF_8);
            assertThat(text).doesNotContain("\"Observation\"")
                    .doesNotContain("urn:uuid:o").contains("Patient")
                    .contains(BundleFilter.REDACTED);

            try (InputStream input = reader.openRecord(records.get(1)))
            {
                assertThat(input).isInstanceOf(RecordInputStream.class);
                assertThat(input.readAllBytes()).contains(
                        (byte) 'O');
            }
        }
        assertThat(reads).extracting(ReadAudit.RecordRead::outcome)
                .containsExactly(ReadAudit.RecordRead.PARTIAL,
                        ReadAudit.RecordRead.READ);
        assertThat(reads.get(0).restrictions()).containsExactly("r-obs/1");
        assertThat(reads.get(1).restrictions()).isEmpty();
    }

    /**
     * A record its source blocked is held back: a {@code PHIPA} reader is
     * told, a {@code NONE} reader finds nothing; both are audited
     * {@code restricted}. A stage reading its own input isn't held to it,
     * nor is an operator tool, which asks before it shows a record.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void holdsBackABlockedRecordWithTheReadersNotice() throws Exception
    {
        RecordLocation blocked = gold("NODSCLCDS").get(0);

        try (QueueReader phipa = reader().build();
             QueueReader none = reader().notice(QueueReader.Notice.NONE)
                     .build();
             QueueReader stage = QueueReader.builder().catalog(catalog)
                     .keyProvider(kms).withinStage().build();
             QueueReader operator = plain().operatorView().build())
        {
            assertThatThrownBy(() -> phipa.openRecord(blocked))
                    .isInstanceOf(RecordRestrictedException.class);
            assertThatThrownBy(() -> none.readRecord(blocked, 1 << 20))
                    .isExactlyInstanceOf(RecordNotFoundException.class);
            assertThat(stage.readRecord(blocked, 1 << 20)).isNotEmpty();
            assertThat(operator.readRecord(blocked, 1 << 20)).isNotEmpty();
        }
        assertThat(reads).extracting(ReadAudit.RecordRead::outcome)
                .containsExactly(ReadAudit.RecordRead.RESTRICTED,
                        ReadAudit.RecordRead.RESTRICTED,
                        ReadAudit.RecordRead.READ);
    }

    /**
     * A record from before its intake was declared Part 2 carries no Part 2
     * policy; the reader's declaration holds it back once Part 2 handling
     * is on, and a Part 2 consent for the reader opens it, marked.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void closesAndOpensAnOlderPart2Record() throws Exception
    {
        RecordLocation older = gold((String) null).get(0);
        register.core.policy(new RestrictionRegister.Policy(Set.of("hipaa"),
                true, Set.of(), "LEGAL-42"));

        try (QueueReader reader = reader().part2(true)
                .part2Sources(true, List.of()).build())
        {
            assertThatThrownBy(() -> reader.openRecord(older))
                    .isInstanceOf(RecordRestrictedException.class);

            register.keep(older.recordId(), "p-1", "active", "permit",
                    "part2-consent", "{\"type\":\"permit\",\"purposes\":"
                            + "[\"TREAT\"]}", Lockbox.ALL,
                    Instant.now().minusSeconds(60), null);
            QueueReader.Opened opened = reader.open(older, 1 << 20);
            assertThat(opened.part2()).isTrue();
            assertThat(opened.partial()).isFalse();
            assertThat(new String(opened.content(), StandardCharsets.UTF_8))
                    .contains(Lockbox.PART2)
                    .contains(BundleFilter.NO_REDISCLOSURE)
                    .contains("Observation");
        }
    }

    /**
     * The register down: no record, and nothing audited as read (fail
     * closed, L8).
     */
    @Test
    void refusesEveryRecordWhileTheRegisterIsDown()
    {
        RecordLocation record = gold((String) null).get(0);
        PGSimpleDataSource down = new PGSimpleDataSource();
        down.setURL("jdbc:postgresql://127.0.0.1:1/none");

        // Not even built: its policy can't be checked (LB7).
        assertThatThrownBy(() -> QueueReader.builder().catalog(catalog)
                .keyProvider(kms).purpose("TREAT").audit(reads::add)
                .restrictions(down, register.schema).build())
                .isInstanceOf(RestrictionsUnavailableException.class);
        assertThat(record).isNotNull();
        assertThat(reads).isEmpty();
    }

    /**
     * A reader is checked against the pipeline's lockbox policy as it is
     * built (LOCKBOX.md §6.8): under both {@code ontario-phipa} and
     * {@code eu-ehds} it must say its notice; it closes Part 2 records
     * only once counsel's answer is recorded, and only telling them as the
     * transform stage's labels do.
     */
    @Test
    void checksTheReaderAgainstThePipelinesPolicy()
    {
        register.core.policy(new RestrictionRegister.Policy(
                Set.of("ontario-phipa", "eu-ehds"), true, Set.of("f1"),
                null));
        assertThatThrownBy(() -> reader().build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("restrictions-notice");
        reader().notice(QueueReader.Notice.NONE).build().close();

        assertThatThrownBy(() -> reader().notice(QueueReader.Notice.PHIPA)
                .part2(true).part2Sources(true, List.of("f1")).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("counsel");

        register.core.policy(new RestrictionRegister.Policy(
                Set.of("ontario-phipa", "eu-ehds"), true, Set.of("f1"),
                "LEGAL-42"));
        assertThatThrownBy(() -> reader().notice(QueueReader.Notice.PHIPA)
                .part2(true).part2Sources(true, List.of()).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("part2Sources");
        reader().notice(QueueReader.Notice.PHIPA).part2(true)
                .part2Sources(true, List.of("f1")).build().close();
    }

    /**
     * A locked person's record read by a reader its restriction doesn't
     * name, for its purpose, is told as accessed before the read, naming
     * the restriction and never the patient.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void tellsOfALockedRecordAReaderIsLetPast() throws Exception
    {
        RecordLocation record = gold((String) null).get(0);
        register.keep(record.recordId(), "r-billing", "active", "deny",
                "ontario-phipa", "{\"type\":\"deny\",\"purposes\":[\""
                        + LockboxTest.AR + "HPAYMT\"]}", Lockbox.ALL,
                Instant.now().minusSeconds(60), null);

        try (QueueReader reader = reader().build())
        {
            assertThat(reader.readRecord(record, 1 << 20)).isNotEmpty();
        }
        assertThat(reads).extracting(ReadAudit.RecordRead::outcome)
                .containsExactly(ReadAudit.RecordRead.ACCESSED,
                        ReadAudit.RecordRead.READ);
        assertThat(reads.get(0).restrictions())
                .containsExactly("r-billing/1");
    }

    /**
     * A table marked as kept under a register refuses a reader that says
     * none applies, one already running included, before it reads or audits
     * anything; a reader with the register, an operator tool and a stage
     * still read it.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void refusesAnUnrestrictedReaderWhereARegisterIsKept() throws Exception
    {
        RecordLocation before = gold((String) null).get(0);
        try (QueueReader running = plain().unrestricted().build())
        {
            assertThat(running.readRecord(before, 1 << 20)).isNotEmpty();
            reads.clear();

            table.updateProperties().set(QueueReader.RESTRICTIONS_REGISTER,
                    "true").commit();
            RecordLocation after = gold((String) null).get(0);
            for (RecordLocation each : List.of(after, before))
            {
                assertThatThrownBy(() -> running.readRecord(each, 1 << 20))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("restrictions-register");
            }
            assertThat(reads).isEmpty();
            try (QueueReader restricted = reader().build();
                 QueueReader operator = plain().operatorView().build();
                 QueueReader stage = plain().withinStage().build())
            {
                for (QueueReader each : List.of(restricted, operator, stage))
                {
                    assertThat(each.readRecord(after, 1 << 20)).isNotEmpty();
                }
            }
        }
        assertThatThrownBy(() -> plain().operatorView().restrictions(
                register.readerLogin, register.schema))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> reader().operatorView())
                .isInstanceOf(IllegalStateException.class);
    }

    /**
     * Starts a reader that hasn't said whether the lockbox applies.
     *
     * @return the builder
     */
    private QueueReader.Builder plain()
    {
        return QueueReader.builder().catalog(catalog).keyProvider(kms)
                .auditAs("svc-plain").purpose("TREAT").audit(reads::add);
    }

    /**
     * A reader outside the stages must say whether the lockbox applies,
     * and give its purpose with the register; it can't say both.
     */
    @Test
    void makesEveryReaderSayWhetherTheLockboxApplies()
    {
        DataSource login = register.readerLogin;

        assertThatThrownBy(() -> QueueReader.builder().catalog(catalog)
                .keyProvider(kms).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("unrestricted()");
        assertThatThrownBy(() -> QueueReader.builder().catalog(catalog)
                .keyProvider(kms).restrictions(login, register.schema)
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("purpose");
        assertThatThrownBy(() -> QueueReader.builder().unrestricted()
                .restrictions(login, register.schema))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> QueueReader.builder()
                .restrictions(login, register.schema).unrestricted())
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> QueueReader.builder()
                .identifier("a|b", "c"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
