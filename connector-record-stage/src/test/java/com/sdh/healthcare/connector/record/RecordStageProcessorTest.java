/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemConverted;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemProgressed;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemSplit;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemTransformed;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.Problem;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordSplit;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordStored;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordTransformed;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.StorageRef;
import com.sdh.healthcare.connector.contract.message.StageMessages;
import com.sdh.healthcare.connector.contract.position.RecordOrigin;
import com.sdh.healthcare.connector.contract.position.SourcePosition;
import com.sdh.healthcare.connector.contract.table.AccessSubjectsTable;
import com.sdh.healthcare.connector.contract.table.RecordIssue;
import com.sdh.healthcare.connector.core.convert.DocumentIdentity;
import com.sdh.healthcare.connector.core.convert.Representation;
import com.sdh.healthcare.connector.core.convert.SubjectReader;
import com.sdh.healthcare.connector.core.convert.SubjectReader.Person;
import com.sdh.healthcare.connector.core.convert.SubjectReader.Subject;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.labels.LabelCodes;
import com.sdh.healthcare.connector.core.labels.LabelSettings;
import com.sdh.healthcare.connector.core.labels.RowLabels;
import com.sdh.healthcare.connector.core.labels.StageLabels;
import com.sdh.healthcare.connector.core.pipeline.GroupAppender;
import com.sdh.healthcare.connector.core.split.ResumePoint;
import com.sdh.healthcare.connector.core.split.SplitConfig;
import com.sdh.healthcare.connector.core.split.SplitRecord;
import com.sdh.healthcare.connector.core.storage.AccessCategories;
import com.sdh.healthcare.connector.core.storage.AccessSubjects;
import com.sdh.healthcare.connector.core.storage.CommittedRecords;
import com.sdh.healthcare.connector.core.storage.CommittedRecords.Failed;
import com.sdh.healthcare.connector.core.storage.IngestTables;
import com.sdh.healthcare.connector.core.storage.PatientIdentifiers;
import com.sdh.healthcare.connector.core.storage.PatientIndex;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter.RecordInput;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter.WrittenRecord;
import com.sdh.healthcare.connector.core.telemetry.ErrorCode;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.reader.QueueReader;
import com.sdh.healthcare.connector.stage.ItemProgress;
import com.sdh.healthcare.connector.stage.StageInput;
import com.sdh.healthcare.connector.stage.StageOutput;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.export.SimpleLogRecordProcessor;
import io.opentelemetry.sdk.testing.exporter.InMemoryLogRecordExporter;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import javax.crypto.KeyGenerator;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link RecordStageProcessor}, on an in-memory catalog, with
 * the {@link UpperTransform}: as the convert stage, from
 * {@code split_records} to {@code records}, and as the transform stage,
 * from {@code records} to a gold table.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class RecordStageProcessorTest
{

    /** The namespace every table is in. */
    static final String NS = "sdh_ingest";

    /** The KEK the tables' data keys are wrapped with. */
    static final String KEK = "records-kek/1";

    /** The time batches are stamped with. */
    static final Instant NOW = Instant.parse("2026-11-10T10:00:00Z");

    /** The gold table's name. */
    static final String GOLD = "bundles";

    /** Holds the KEK. */
    AesKeyWrapProvider kms;

    /** The catalog, named "prod". */
    InMemoryCatalog catalog;

    /** The split stage's table. */
    Table splitRecords;

    /** The convert stage's table. */
    Table records;

    /** The transform stage's table. */
    Table gold;

    /** Reads records from every table. */
    QueueReader reader;

    /** The item the records come from. */
    final UUID item = UUID.randomUUID();

    /** Creates the tests; JUnit runs each test on a new instance. */
    RecordStageProcessorTest()
    {
    }

    /**
     * Creates the keys, catalog, tables and reader.
     *
     * @throws Exception if a key can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        KeyGenerator aes = KeyGenerator.getInstance("AES");
        aes.init(256);
        kms = new AesKeyWrapProvider(Map.of(KEK, aes.generateKey()));
        catalog = new InMemoryCatalog();
        catalog.initialize("prod", Map.of(CatalogProperties.WAREHOUSE_LOCATION,
                "memory://wh-" + UUID.randomUUID()));
        splitRecords = IngestTables.splitRecords(catalog, NS);
        records = IngestTables.sharedRecords(catalog, NS);
        gold = IngestTables.shared(catalog, NS, GOLD);
        reader = QueueReader.builder().unrestricted().catalog(catalog)
                .expectedCatalogName("prod").keyProvider(kms).build();
    }

    /** Closes the reader. */
    @AfterEach
    void tearDown()
    {
        reader.close();
    }

    /**
     * A table as the processor names it.
     *
     * @param name  its name
     * @param table the table
     * @return it
     */
    static RecordTable table(String name, Table table)
    {
        return new RecordTable("prod", NS, name, table);
    }

    /**
     * The processor as the convert stage.
     *
     * @return it
     */
    RecordStageProcessor convert()
    {
        return processor(StageMessages.CONVERT,
                table(IngestTables.SPLIT_RECORDS, splitRecords),
                table("records", records));
    }

    /**
     * The processor as the transform stage.
     *
     * @return it
     */
    RecordStageProcessor transform()
    {
        return processor(StageMessages.TRANSFORM, table("records", records),
                table(GOLD, gold));
    }

    /**
     * A processor with no results and nothing watching for a backlog.
     *
     * @param messages the stage's messages
     * @param source   its source
     * @param sink     its sink
     * @return it
     */
    RecordStageProcessor processor(StageMessages messages, RecordTable source,
            RecordTable sink)
    {
        return new RecordStageProcessor(new UpperTransform(messages), reader,
                new RecordStageProcessor.Tables(source,
                        new RecordStageProcessor.Sink(sink, kms, KEK,
                                new RecordIds(new byte[32])), null),
                64L << 20, null, Clock.fixed(NOW, ZoneOffset.UTC), null);
    }

    /**
     * Writes records to {@code split_records} as the split stage does, and
     * makes their messages, each in a queue message of its own.
     *
     * @param format    each record's format
     * @param errorCode the splitter's error for each record, or null
     * @param texts     the records
     * @return a {@code record.split} for each
     */
    List<RecordSplit> split(List<String> format, List<String> errorCode,
            String... texts)
    {
        RecordBatchWriter writer = new RecordBatchWriter(splitRecords, kms,
                KEK, new RecordIds(new byte[32]), NOW);
        long offset = 0;
        for (int seq = 0; seq < texts.length; seq++)
        {
            writer.add(new RecordInput(item, seq, offset, format.get(seq),
                    texts[seq].getBytes(UTF_8)));
            offset += texts[seq].length();
        }
        DataFile file = writer.finish();
        splitRecords.newAppend().appendFile(file).commit();
        StorageRef ref = new StorageRef("prod", NS, IngestTables.SPLIT_RECORDS,
                writer.ingestedDate(),
                splitRecords.currentSnapshot().snapshotId(), writer.kekRef());
        List<RecordSplit> messages = new ArrayList<>();
        for (WrittenRecord record : writer.written())
        {
            int seq = (int) record.seq();
            messages.add(new RecordSplit(record.recordId(), item, seq,
                    record.sourceOffset(), record.sourceLength(),
                    format.get(seq), "text/plain", record.plaintextLength(),
                    record.chunkCount(), ref, null, errorCode.get(seq), null,
                    seq, "m" + seq, seq == 1 ? "earlier/m0" : null));
        }
        return messages;
    }

    /**
     * Writes records to {@code records} as the convert stage does, and
     * makes their messages, each in a queue message of its own.
     *
     * @param texts the records' JSON
     * @return a {@code record.stored} for each
     * @throws Exception if one can't be written
     */
    List<RecordStored> converted(String... texts) throws Exception
    {
        RecordBatchWriter writer = new RecordBatchWriter(records, kms, KEK,
                new RecordIds(new byte[32]), NOW);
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
        List<RecordStored> messages = new ArrayList<>();
        for (WrittenRecord record : writer.written())
        {
            int seq = (int) record.seq();
            messages.add(new RecordStored(record.recordId(), item, seq,
                    record.sourceOffset(), record.sourceLength(), "ccda",
                    Representation.JSON, "ccda/2", record.plaintextLength(),
                    record.chunkCount(), ref, null, "convert-v", null, null,
                    false, null, seq, "m" + seq, null));
        }
        return messages;
    }

    /**
     * Processes and commits records, as the worker does.
     *
     * @param processor the processor
     * @param messages  the records' messages
     * @return the messages announcing them
     * @throws Exception if one can't be processed or committed
     */
    static List<ConnectorMessage> run(RecordStageProcessor processor,
            List<? extends ConnectorMessage> messages) throws Exception
    {
        List<StageOutput<RecordStageProcessor.Prepared>> outputs =
                new ArrayList<>();
        for (ConnectorMessage message : messages)
        {
            outputs.add(processor.process(message, 1));
        }
        return processor.commit(outputs);
    }

    /**
     * As the convert stage: a record is transformed, stored and announced
     * with its queue message carried on; one the transform fails, and a
     * piece the splitter couldn't parse, are stored as they came, failed,
     * with their queue message kept on their rows, and not sent on; a
     * record with nothing to apply passes as it came.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void transformsStoresAndCarriesTheMessageOn() throws Exception
    {
        List<String> errors = new ArrayList<>();
        errors.add(null);
        errors.add(null);
        errors.add(null);
        errors.add("PARSE_UNTERMINATED_QUOTE");
        List<RecordSplit> messages = split(List.of("csv", "csv", "raw",
                "csv"), errors, "hello", "a bad one", "as it is", "\"x");
        List<ConnectorMessage> sent = run(convert(), messages);

        assertThat(sent.get(0)).isInstanceOfSatisfying(RecordStored.class,
                stored ->
                {
                    assertThat(stored.mapping())
                            .isEqualTo(UpperTransform.MAPPING);
                    assertThat(stored.version())
                            .isEqualTo(UpperTransform.VERSION);
                    assertThat(stored.storage().table()).isEqualTo("records");
                    assertThat(stored.message()).isZero();
                    assertThat(stored.messageRef()).isEqualTo("m0");
                    assertThat(new String(reader.readRecord(stored, 1 << 10),
                            UTF_8)).isEqualTo("HELLO");
                });
        assertThat(sent.get(1)).isNull();
        assertThat(sent.get(2)).isInstanceOfSatisfying(RecordStored.class,
                stored ->
                {
                    assertThat(stored.mapping()).isNull();
                    assertThat(stored.contentType()).isEqualTo("text/plain");
                    assertThat(new String(reader.readRecord(stored, 1 << 10),
                            UTF_8)).isEqualTo("as it is");
                });
        assertThat(sent.get(3)).isNull();

        records.refresh();
        assertThat(CommittedRecords.failed(records, item, kms))
                .containsExactly(
                        new Failed(1, 5, "CONVERT_CSV_MALFORMED", null, 1,
                                "m1", "earlier/m0"),
                        new Failed(3, 22, "PARSE_UNTERMINATED_QUOTE", null, 3,
                                "m3", null));
    }

    /**
     * With a shared committer, a batch's file goes to it with no leases
     * (the registry settles what was stored, STAGES.md §6), and each
     * record's location names the snapshot it returned.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void commitsThroughASharedCommitter() throws Exception
    {
        List<Integer> calls = new ArrayList<>();
        GroupAppender.Committer committer = (table, files, leases) ->
        {
            calls.add(files.size());
            assertThat(leases).isEmpty();
            table.newAppend().appendFile(files.get(0)).commit();
            Snapshot committed = table.currentSnapshot();
            // Another pod's commit after it: the record must still name
            // the snapshot that holds it.
            table.newAppend().appendFile(files.get(0)).commit();
            return committed;
        };
        RecordStageProcessor processor = new RecordStageProcessor(
                new UpperTransform(StageMessages.CONVERT), reader,
                new RecordStageProcessor.Tables(
                        table(IngestTables.SPLIT_RECORDS, splitRecords),
                        new RecordStageProcessor.Sink(
                                table("records", records), kms, KEK,
                                new RecordIds(new byte[32])), null),
                64L << 20, null, Clock.fixed(NOW, ZoneOffset.UTC), null,
                committer);
        List<RecordSplit> messages = split(List.of("csv"),
                Collections.singletonList(null), "hello");

        List<ConnectorMessage> sent = run(processor, messages);

        assertThat(calls).containsExactly(1);
        records.refresh();
        long held = records.currentSnapshot().parentId();
        assertThat(sent.get(0)).isInstanceOfSatisfying(RecordStored.class,
                stored ->
                {
                    assertThat(stored.storage().snapshotId()).isEqualTo(held);
                    assertThat(new String(reader.readRecord(stored, 1 << 10),
                            UTF_8)).isEqualTo("HELLO");
                });
    }

    /**
     * A record the transform throws on fails alone, with the transform's
     * code for a bug, and the rest of the batch is stored.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void failsARecordTheTransformThrowsOn() throws Exception
    {
        List<String> errors = new ArrayList<>();
        errors.add(null);
        errors.add(null);
        List<ConnectorMessage> sent = run(convert(), split(List.of("csv",
                "csv"), errors, "boom", "fine"));

        assertThat(sent.get(0)).isNull();
        assertThat(sent.get(1)).isInstanceOf(RecordStored.class);
        records.refresh();
        assertThat(CommittedRecords.failed(records, item, kms))
                .extracting(Failed::errorCode)
                .containsExactly("CONVERT_FAILED");
    }

    /**
     * A record message naming any table but the source is refused, as is
     * one of another catalog: the stage reads only where it was told to.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void refusesARecordOfAnotherTable() throws Exception
    {
        RecordSplit split = split(List.of("csv"), java.util.Arrays.asList(
                (String) null), "hello").getFirst();
        RecordStageProcessor processor = convert();
        assertThat(processor.classify(split))
                .isInstanceOf(StageInput.RecordInput.class);
        StorageRef ref = split.storage();
        for (StorageRef other : List.of(
                new StorageRef("prod", NS, "records", ref.ingestedDate(),
                        ref.snapshotId(), ref.kekRef()),
                new StorageRef("other", NS, IngestTables.SPLIT_RECORDS,
                        ref.ingestedDate(), ref.snapshotId(), ref.kekRef()),
                new StorageRef("prod", "elsewhere",
                        IngestTables.SPLIT_RECORDS, ref.ingestedDate(),
                        ref.snapshotId(), ref.kekRef())))
        {
            RecordSplit moved = new RecordSplit(split.recordId(), item, 0,
                    0, 5, "csv", "text/plain", 5, 1, other, null, null, null,
                    -1, null, null);
            assertThat(processor.classify(moved))
                    .isEqualTo(new StageInput.Unwanted("wrong_source"));
        }
    }

    /**
     * As the transform stage, a {@code record.stored} is mapped into the
     * gold table and announced as {@code record.transformed}, its queue
     * message carried on; one that fails is stored in gold as the JSON it
     * came as, with its message kept on its row.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void mapsStoredRecordsIntoItsSinkAsTheTransformStage() throws Exception
    {
        List<RecordStored> messages = converted("{\"a\":1}",
                "{\"bad\":2}");
        List<ConnectorMessage> sent = run(transform(), messages);

        assertThat(sent.get(0)).isInstanceOfSatisfying(
                RecordTransformed.class, mapped ->
                {
                    assertThat(mapped.contentType())
                            .isEqualTo("application/fhir+json");
                    assertThat(mapped.mapping())
                            .isEqualTo(UpperTransform.MAPPING);
                    assertThat(mapped.storage().table()).isEqualTo(GOLD);
                    assertThat(mapped.messageRef()).isEqualTo("m0");
                    assertThat(new String(reader.readRecord(mapped, 1 << 10),
                            UTF_8)).isEqualTo("{\"A\":1}");
                });
        assertThat(sent.get(1)).isNull();
        gold.refresh();
        assertThat(CommittedRecords.failed(gold, item, kms))
                .containsExactly(new Failed(1, 7, "CONVERT_CSV_MALFORMED",
                        null, 1, "m1", null));
        assertThat(CommittedRecords.all(gold, item)).filteredOn(
                row -> row.errorCode() != null)
                .singleElement().satisfies(row ->
                {
                    assertThat(row.contentType())
                            .isEqualTo(Representation.JSON);
                    assertThat(row.mapping()).isEqualTo("ccda/2");
                    assertThat(row.stageVersion())
                            .isEqualTo(UpperTransform.VERSION);
                });
    }

    /**
     * A transform that finishes its outputs: what decides whether two are
     * the same is the digest of its own output, before it was finished,
     * while what is stored is the finished output, and what it keeps goes
     * out with the output for the registry (TRANSFORM-PROVENANCE.md §3.6).
     * Its record ID is made from its own output too, so the same output
     * keeps the same ID whatever was added (DESIGN.md §7.3).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void digestsTheOutputBeforeItIsFinished() throws Exception
    {
        RecordStageProcessor processor = new RecordStageProcessor(
                new UpperTransform(StageMessages.TRANSFORM, true), reader,
                new RecordStageProcessor.Tables(table("records", records),
                        new RecordStageProcessor.Sink(table(GOLD, gold), kms,
                                KEK, new RecordIds(new byte[32])), null),
                64L << 20, null, Clock.fixed(NOW, ZoneOffset.UTC), null);
        StageOutput<RecordStageProcessor.Prepared> output =
                processor.process(converted("{\"a\":1}").get(0), 1);

        assertThat(output.digest()).isEqualTo(RecordStageProcessor.digest(
                "{\"A\":1}".getBytes(UTF_8), null, UpperTransform.MAPPING));
        assertThat(output.provenance()).isEqualTo("first");
        List<ConnectorMessage> sent = processor.commit(List.of(output));
        assertThat(sent.get(0)).isInstanceOfSatisfying(
                RecordTransformed.class, mapped ->
                {
                    assertThat(new String(reader.readRecord(mapped, 1 << 10),
                            UTF_8)).isEqualTo("{\"A\":1}"
                                    + UpperTransform.FINISH);
                    assertThat(mapped.recordId()).isEqualTo(
                            new RecordIds(new byte[32]).of(
                                    "{\"A\":1}".getBytes(UTF_8)));
                });
    }

    /**
     * A record the step makes output of keeps its message's link to the
     * document its producer resent it to correct, so its passing can
     * supersede that failure, and the keyed digest of its document's own
     * identity, read from the form the stage has it in (STAGES.md §15.9,
     * 4b, 4d); a record with no identity that can be read has none.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void keepsTheResendsLinkAndTheDocumentsIdentity() throws Exception
    {
        RecordStageProcessor processor = new RecordStageProcessor(
                new UpperTransform(StageMessages.TRANSFORM, true), reader,
                new RecordStageProcessor.Tables(table("records", records),
                        new RecordStageProcessor.Sink(table(GOLD, gold), kms,
                                KEK, new RecordIds(new byte[32])), null),
                64L << 20, null, Clock.fixed(NOW, ZoneOffset.UTC), null);
        String document = "{\"ClinicalDocument\":{\"setId\":{\"root\":"
                + "\"1.2.3\",\"extension\":\"S-1\"}}}";
        List<RecordStored> stored = converted(document, "{\"a\":1}");
        String earlier = UUID.randomUUID() + ":4";
        RecordStored first = stored.get(0);
        RecordStored resend = new RecordStored(first.recordId(),
                first.itemId(), first.seq(), first.sourceOffset(),
                first.sourceLength(), first.format(), first.contentType(),
                first.mapping(), first.plaintextLength(), first.chunkCount(),
                first.storage(), first.origin(), first.version(),
                first.resolves(), first.lineage(), first.superseded(),
                first.cause(), first.message(), first.messageRef(), earlier);

        StageOutput<RecordStageProcessor.Prepared> output =
                processor.process(resend, 1);
        assertThat(output.failed()).isFalse();
        assertThat(output.replaces()).isEqualTo(earlier);
        assertThat(output.identity()).isNotNull()
                .isEqualTo(new DocumentIdentity(new RecordIds(new byte[32]),
                        null).digest("ccda", "ccda/2",
                                document.getBytes(UTF_8)).orElseThrow())
                .doesNotContain("S-1");
        StageOutput<RecordStageProcessor.Prepared> none =
                processor.process(stored.get(1), 1);
        assertThat(none.identity()).isNull();
        assertThat(none.replaces()).isNull();
    }

    /**
     * As the transform stage with a patient index: each stored FHIR record
     * naming a patient gets its keys in the index, committed before the
     * record, and the index finds it, read by its place; a record naming no
     * patient, one not FHIR and one that failed get none. A record the
     * index points to that gold doesn't hold is passed over.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void keepsAPatientIndexOfWhatItStores() throws Exception
    {
        Table patients = IngestTables.patientIndex(catalog, NS,
                PatientIndex.name(GOLD), NOW);
        RecordIds ids = new RecordIds(new byte[32]);
        List<String> committed = new ArrayList<>();
        GroupAppender.Committer committer = (table, files, leases) ->
        {
            committed.add(table.name());
            AppendFiles append = table.newAppend();
            files.forEach(append::appendFile);
            append.commit();
            return table.currentSnapshot();
        };
        RecordStageProcessor processor = new RecordStageProcessor(
                new UpperTransform(StageMessages.TRANSFORM), reader,
                new RecordStageProcessor.Tables(table("records", records),
                        new RecordStageProcessor.Sink(table(GOLD, gold), kms,
                                KEK, ids).withPatients(patients), null),
                64L << 20, null, Clock.fixed(NOW, ZoneOffset.UTC), null,
                committer);
        String alice = "{\"resourceType\":\"Bundle\",\"entry\":[{\"resource\":"
                + "{\"resourceType\":\"Patient\",\"identifier\":[{\"system\":"
                + "\"urn:mrn\",\"value\":\"998991\"}]}}]}";
        String nobody = "{\"resourceType\":\"Observation\"}";

        List<ConnectorMessage> sent = run(processor, converted(alice, nobody,
                "{\"a\":1}", "{\"bad\":2}"));

        assertThat(committed).containsExactly(
                "prod." + NS + "." + PatientIndex.name(GOLD),
                "prod." + NS + "." + GOLD);
        patients.refresh();
        assertThat(patients.currentSnapshot().summary())
                .containsEntry("added-records", "2");
        List<PatientIndex.Found> found = PatientIndex.find(patients,
                List.of(PatientIndex.keyOf(ids, PatientIdentifiers.Identifier
                        .parse("urn:mrn|998991"))), null, null);
        String recordId = ((RecordTransformed) sent.get(0)).recordId();
        assertThat(found).singleElement().isEqualTo(new PatientIndex.Found(
                item, 0, recordId, NOW));

        gold.refresh();
        List<String> read = new ArrayList<>();
        List<PatientIndex.Found> withGone = new ArrayList<>(found);
        withGone.add(new PatientIndex.Found(item, 9, "gone", NOW));
        CommittedRecords.eachFound(gold, withGone, (itemId, row, place) ->
        {
            assertThat(place).isNotNull();
            read.add(new String(reader.readRecord(table(GOLD, gold).location(
                    itemId, row, place, gold.currentSnapshot().snapshotId()),
                    1 << 10), UTF_8));
        });
        assertThat(read).containsExactly(alice);
    }

    /**
     * As the transform stage with the access log on: each FHIR record it
     * stores gets its rows in the subject register, committed before the
     * patient index and the records; one naming a patient is keyed by its
     * identifier, one naming none has a row with no key, and one that
     * failed has none, split's rows already covering it.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void writesWhomEachFhirRecordIsAboutBeforeItsRecords() throws Exception
    {
        Table patients = IngestTables.patientIndex(catalog, NS,
                PatientIndex.name(GOLD), NOW);
        Table subjects = IngestTables.accessSubjects(catalog, NS,
                AccessSubjects.name(AccessSubjects.TRANSFORM));
        RecordIds ids = new RecordIds(new byte[32]);
        List<String> committed = new ArrayList<>();
        GroupAppender.Committer committer = (table, files, leases) ->
        {
            committed.add(table.name());
            AppendFiles append = table.newAppend();
            files.forEach(append::appendFile);
            append.commit();
            return table.currentSnapshot();
        };
        RecordStageProcessor processor = new RecordStageProcessor(
                new UpperTransform(StageMessages.TRANSFORM), reader,
                new RecordStageProcessor.Tables(table("records", records),
                        new RecordStageProcessor.Sink(table(GOLD, gold), kms,
                                KEK, ids).withPatients(patients), null),
                64L << 20, null, Clock.fixed(NOW, ZoneOffset.UTC), null,
                committer);
        SubjectReader subjectReader = new SubjectReader(ids,
                SplitConfig.defaults("fhir"), List.of(), null);
        processor.setAccessSubjects(new AccessSubjects(subjects, kms,
                () -> KEK, subjectReader, AccessCategories.of(List.of()),
                AccessSubjects.TRANSFORM, NS));
        String alice = "{\"resourceType\":\"Bundle\",\"entry\":[{\"resource\":"
                + "{\"resourceType\":\"Patient\",\"identifier\":[{\"system\":"
                + "\"urn:mrn\",\"value\":\"998991\"}]}}]}";

        List<ConnectorMessage> sent = run(processor, converted(alice,
                "{\"resourceType\":\"Observation\"}", "{\"bad\":2}"));

        assertThat(committed).containsExactly(
                "prod." + NS + "." + AccessSubjects.name(
                        AccessSubjects.TRANSFORM),
                "prod." + NS + "." + PatientIndex.name(GOLD),
                "prod." + NS + "." + GOLD);
        subjects.refresh();
        List<Record> rows = new ArrayList<>();
        try (CloseableIterable<Record> read = IcebergGenerics.read(subjects)
                .build())
        {
            read.forEach(row -> rows.add(row.copy()));
        }
        assertThat(rows).extracting(row -> row.getField(
                AccessSubjectsTable.SEQ)).containsExactlyInAnyOrder(0L, 0L,
                        1L);
        String recordId = ((RecordTransformed) sent.get(0)).recordId();
        assertThat(rows).filteredOn(row -> row.getField(
                AccessSubjectsTable.SEQ).equals(0L)).allSatisfy(row ->
                {
                    assertThat(row.getField(AccessSubjectsTable.RECORD_ID))
                            .isEqualTo(recordId);
                    assertThat(row.getField(AccessSubjectsTable.STAGE))
                            .isEqualTo(AccessSubjects.TRANSFORM);
                    assertThat(row.getField(AccessSubjectsTable.FORMAT))
                            .isEqualTo("ccda");
                    assertThat(row.getField(AccessSubjectsTable.GENERATION))
                            .isEqualTo(1);
                    assertThat(AccessSubjects.open(kms, row).people())
                            .singleElement().satisfies(person -> assertThat(
                                    person.identifiers()).containsExactly(
                                            PatientIdentifiers.Identifier
                                                    .parse("urn:mrn|998991")));
                })
                .extracting(row -> row.getField(
                        AccessSubjectsTable.SUBJECT_KEY))
                .containsExactlyInAnyOrderElementsOf(subjectReader.keys(
                        new Subject(List.of(new Person(List.of(
                                PatientIdentifiers.Identifier.parse(
                                        "urn:mrn|998991")), null, null)),
                                List.of())))
                .doesNotContainAnyElementsOf(PatientIndex.keys(ids,
                        List.of(PatientIdentifiers.Identifier.parse(
                                "urn:mrn|998991"))));
        assertThat(rows).filteredOn(row -> row.getField(
                AccessSubjectsTable.SEQ).equals(1L)).singleElement()
                .satisfies(row -> assertThat(row.getField(
                        AccessSubjectsTable.SUBJECT_KEY)).isNull());
    }

    /**
     * The confidentiality code the transform labels its output with is kept
     * in plain on the record's row, for readers to filter by (HIPAA.md
     * §11.1 P9); an output without one, and a record stored as it came,
     * have none.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void keepsTheOutputsConfidentialityOnItsRow() throws Exception
    {
        run(transform(), converted("{\"restricted\":1}", "{\"a\":2}",
                "{\"bad\":3}"));
        gold.refresh();
        assertThat(CommittedRecords.all(gold, item))
                .extracting(CommittedRecords.Row::seq,
                        CommittedRecords.Row::confidentiality)
                .containsExactly(tuple(0L, "R"), tuple(1L, null),
                        tuple(2L, null));
    }

    /**
     * With its intake's labels as the floor (DS4P-TAGGING.md §5.3), every
     * row holds the floor's confidentiality and policy codes at least, in
     * plain: an output labelled lower is raised, one labelled higher keeps
     * its own with both policies, one not labelled takes the floor's, and
     * a failed record, stored as it came, is as restricted as a made one.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void holdsTheIntakesLabelsOnEveryRowMadeOrFailed() throws Exception
    {
        RecordStageProcessor floored = new RecordStageProcessor(
                new UpperTransform(StageMessages.TRANSFORM, false,
                        new RowLabels("R", new TreeSet<>(
                                List.of(LabelCodes.PART2)))),
                reader, new RecordStageProcessor.Tables(
                        table("records", records),
                        new RecordStageProcessor.Sink(table(GOLD, gold),
                                kms, KEK, new RecordIds(new byte[32])),
                        null),
                64L << 20, null, Clock.fixed(NOW, ZoneOffset.UTC), null);
        run(floored, converted("{\"low\":1}", "{\"secret\":2}",
                "{\"bad\":3}"));
        gold.refresh();
        assertThat(CommittedRecords.all(gold, item))
                .extracting(CommittedRecords.Row::seq,
                        CommittedRecords.Row::confidentiality,
                        CommittedRecords.Row::policy)
                .containsExactly(
                        tuple(0L, "R", Set.of(LabelCodes.PART2)),
                        tuple(1L, "V", Set.of(LabelCodes.PART2,
                                "HIPAAPsyNotes")),
                        tuple(2L, "R", Set.of(LabelCodes.PART2)));
    }

    /**
     * Without a floor, a row holds the output's own policy codes only, and
     * a failed record none.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void holdsTheOutputsOwnPolicyCodesWithoutAFloor() throws Exception
    {
        run(transform(), converted("{\"secret\":1}", "{\"bad\":2}"));
        gold.refresh();
        assertThat(CommittedRecords.all(gold, item))
                .extracting(CommittedRecords.Row::seq,
                        CommittedRecords.Row::confidentiality,
                        CommittedRecords.Row::policy)
                .containsExactly(tuple(0L, "V", Set.of("HIPAAPsyNotes")),
                        tuple(1L, null, Set.of()));
    }

    /**
     * The item's landing time and SHA-256, on the input's message, are
     * kept on the output's row and sent on its message (STAGES.md §1: gold
     * isn't in landing order, so readers order by it;
     * TRANSFORM-PROVENANCE.md §2.5: the Provenance names the item by its
     * content); an input from before they were carried gives a row and
     * message without them.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void carriesTheItemsLandingTimeAndDigestToTheRowAndTheMessage()
            throws Exception
    {
        Instant landed = Instant.parse("2026-12-04T09:30:00.123456Z");
        String sha = "0f".repeat(32);
        List<RecordStored> converted = converted("{\"a\":1}", "{\"b\":2}");
        List<ConnectorMessage> sent = run(transform(), List.of(
                converted.get(0).withLandedAt(landed).withItemSha256(sha),
                converted.get(1)));

        assertThat(sent).extracting(
                message -> ((RecordTransformed) message).landedAt(),
                message -> ((RecordTransformed) message).itemSha256())
                .containsExactly(tuple(landed, sha), tuple(null, null));
        gold.refresh();
        assertThat(CommittedRecords.all(gold, item))
                .extracting(CommittedRecords.Row::seq,
                        CommittedRecords.Row::landedAt,
                        CommittedRecords.Row::itemSha256)
                .containsExactly(tuple(0L, landed, sha),
                        tuple(1L, null, null));
    }

    /**
     * Given its intake's labels, a stage labels every row with them, and a
     * record naming a landing-prefix facility with that facility's too,
     * keeping the facility on its row and message; every message it sends
     * carries its own label digest. A record whose stage before had other
     * labels is warned of once, by digests alone, as is a facility digest
     * the stage doesn't have (DS4P-TAGGING.md §5.4).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void labelsRowsByIntakeAndFacilityAndWarnsOfOtherLabels()
            throws Exception
    {
        String at = "sdh.labels.intakes.regional-feed.";
        Map<String, String> settings = new TreeMap<>();
        settings.put(at + "confidentiality", "N");
        settings.put(at + "reason", "a regional feed");
        settings.put(at + "facilities[0].prefix", "inbound/bh/");
        settings.put(at + "facilities[0].declared", "specialty");
        settings.put(at + "facilities[0].confidentiality", "R");
        settings.put(at + "facilities[0].sensitivity[0]", "BH");
        settings.put(at + "facilities[0].reason", "a behavioural clinic");
        LabelSettings read = LabelSettings.parse(settings).settings();
        StageLabels labels = StageLabels.of(read, "regional-feed");
        String bh = labels.facilityOf("inbound/bh/a.xml");
        String other = "ef".repeat(32);
        List<RecordStored> converted = converted("{\"a\":1}", "{\"b\":2}",
                "{\"c\":3}", "{\"d\":4}");
        RecordStageProcessor processor = transform();
        processor.setLabels(labels);

        InMemoryLogRecordExporter events = InMemoryLogRecordExporter.create();
        List<ConnectorMessage> sent;
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setLoggerProvider(SdkLoggerProvider.builder()
                        .addLogRecordProcessor(
                                SimpleLogRecordProcessor.create(events))
                        .build())
                .build())
        {
            Telemetry.install(sdk);
            sent = run(processor, List.of(
                    converted.get(0).withLabelling(bh, other),
                    converted.get(1).withLabelling(null, other),
                    converted.get(2).withLabelling(null, read.digest()),
                    converted.get(3).withLabelling("prefix-0000000000000000",
                            null)));
            // Read before the SDK closes, which empties the exporter.
            assertThat(events.getFinishedLogRecordItems().stream()
                    .map(event -> event.getEventName())
                    .filter(name -> name.startsWith("sdh.audit.labels.")))
                    .containsExactly("sdh.audit.labels.mismatch",
                            "sdh.audit.labels.facility_unknown");
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }

        assertThat(sent).map(RecordTransformed.class::cast)
                .extracting(RecordTransformed::facility,
                        RecordTransformed::labelsDigest)
                .containsExactly(tuple(bh, read.digest()),
                        tuple(null, read.digest()),
                        tuple(null, read.digest()),
                        tuple("prefix-0000000000000000", read.digest()));
        gold.refresh();
        assertThat(CommittedRecords.all(gold, item))
                .extracting(CommittedRecords.Row::seq,
                        CommittedRecords.Row::confidentiality,
                        CommittedRecords.Row::facility)
                .containsExactly(tuple(0L, "R", bh), tuple(1L, "N", null),
                        tuple(2L, "N", null),
                        tuple(3L, "N", "prefix-0000000000000000"));
    }

    /**
     * A failure the transform gives as a line and column of the record, as
     * a mapping's issue does, is stored at that place in the item, moved by
     * the record's origin; one with no place, or a record with no origin,
     * is stored with none.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void storesAFailureGivenAsALineAndColumnAtItsPlaceInTheItem()
            throws Exception
    {
        RecordOrigin origin = new RecordOrigin(SourcePosition.START,
                new SourcePosition(10, 5));
        List<RecordStored> messages = new ArrayList<>();
        List<RecordStored> converted = converted("{\"check\":1}",
                "{\"nowhere\":2}", "{\"check\":3}");
        for (int seq = 0; seq < converted.size(); seq++)
        {
            messages.add(withOrigin(converted.get(seq),
                    seq < 2 ? origin : null));
        }
        List<ConnectorMessage> sent = run(transform(), messages);

        assertThat(sent).containsOnlyNulls();
        gold.refresh();
        assertThat(CommittedRecords.failed(gold, item, kms))
                .extracting(Failed::seq, Failed::errorCode, Failed::errorAt)
                .containsExactly(
                        tuple(0L, "TRANSFORM_CHECK_FAILED",
                                new SourcePosition(11, 3)),
                        tuple(1L, "TRANSFORM_FAILED", null),
                        tuple(2L, "TRANSFORM_CHECK_FAILED", null));
    }

    /**
     * The issues the transform raised on a record are kept on its row,
     * severity, rule ID and place each, moved to the item by the record's
     * origin: a made record's warnings, and a failed one's with the error
     * that failed it. A record with no origin keeps them with no place, and
     * one with none keeps none.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void keepsTheIssuesOnTheRowAtTheirPlacesInTheItem() throws Exception
    {
        RecordOrigin origin = new RecordOrigin(SourcePosition.START,
                new SourcePosition(10, 5));
        List<RecordStored> converted = converted("{\"warn\":1}",
                "{\"check\":2}", "{\"warn\":3}", "{\"a\":4}");
        List<RecordStored> messages = new ArrayList<>();
        for (int seq = 0; seq < converted.size(); seq++)
        {
            messages.add(withOrigin(converted.get(seq),
                    seq == 2 ? null : origin));
        }
        run(transform(), messages);
        gold.refresh();

        RecordIssue.Severity w = RecordIssue.Severity.WARNING;
        assertThat(CommittedRecords.all(gold, item))
                .extracting(CommittedRecords.Row::seq,
                        CommittedRecords.Row::issues,
                        CommittedRecords.Row::issueCount)
                .containsExactly(
                        tuple(0L, List.of(new RecordIssue(w, "DATE-1",
                                new SourcePosition(10, 8)),
                                new RecordIssue(w, null, null)), 2),
                        tuple(1L, List.of(new RecordIssue(w, "DATE-1",
                                new SourcePosition(10, 6)),
                                new RecordIssue(RecordIssue.Severity.ERROR,
                                        "PATIENT-5",
                                        new SourcePosition(11, 3))), 2),
                        tuple(2L, List.of(new RecordIssue(w, "DATE-1", null),
                                new RecordIssue(w, null, null)), 2),
                        tuple(3L, List.of(), 0));
    }

    /**
     * Where a record failed is given in bytes or as a line and column, not
     * both.
     */
    @Test
    void takesWhereARecordFailedOneWayAtMost()
    {
        assertThat(new RecordTransform.Result.Failed(
                ErrorCode.CONVERT_FAILED, 4).at()).isNull();
        assertThat(RecordTransform.Result.Failed.at(
                ErrorCode.TRANSFORM_FAILED, null).position()).isEqualTo(-1);
        assertThatThrownBy(() -> new RecordTransform.Result.Failed(
                ErrorCode.TRANSFORM_FAILED, 0, SourcePosition.START))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RecordTransform.Result.Failed(
                ErrorCode.TRANSFORM_FAILED, -2, null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * A record message with another origin.
     *
     * @param stored the message
     * @param origin its origin; null for none
     * @return the message with it
     */
    private static RecordStored withOrigin(RecordStored stored,
            RecordOrigin origin)
    {
        return new RecordStored(stored.recordId(), stored.itemId(),
                stored.seq(), stored.sourceOffset(), stored.sourceLength(),
                stored.format(), stored.contentType(), stored.mapping(),
                stored.plaintextLength(), stored.chunkCount(),
                stored.storage(), origin, stored.version(), stored.resolves(),
                stored.lineage(), stored.superseded(), stored.cause(),
                stored.message(), stored.messageRef(),
                stored.messageReplaces());
    }

    /**
     * Each stage takes only the stage before's messages: its record
     * messages, its item end, waiting only for the records it sent on, and
     * its {@code item.progress}.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void takesOnlyTheStageBeforesMessages() throws Exception
    {
        RecordStageProcessor processor = transform();
        RecordStored stored = converted("{}").getFirst();
        assertThat(processor.classify(stored))
                .isInstanceOf(StageInput.RecordInput.class);
        // Two of five declined at the convert stage: three come.
        assertThat(processor.classify(new ItemConverted(item, "claims", 5, 2,
                NOW))).isEqualTo(new StageInput.ItemTotal(item, 3, false, 1,
                        1, null));
        assertThat(processor.classify(new ItemProgressed(item, "claims",
                "convert", 5, 3, 2, 0, null, null, null, NOW, null)))
                .isEqualTo(new StageInput.ItemTotal(item, 3, true, 0, 1,
                        null));
        assertThat(processor.classify(new ItemProgressed(item, "claims",
                "split", 5, 3, 2, 0, null, null, null, NOW, null)))
                .isInstanceOf(StageInput.Unwanted.class);
        assertThat(processor.classify(new ItemSplit(item, "claims", 5, 0, 9,
                "d", null, null, null, NOW, NOW)))
                .isInstanceOf(StageInput.Unwanted.class);
        assertThat(convert().classify(new ItemSplit(item, "claims", 5, 0, 9,
                "d", null, null, null, NOW, NOW)))
                .isEqualTo(new StageInput.ItemTotal(item, 5, false, 1, 1,
                        null));
    }

    /**
     * The stage's item end carries on what reached it from the stage
     * before: the producer's reference, the item it replaces, the item's
     * failure and whether a result was sent (STAGES.md §17.4, §17.5).
     */
    @Test
    void endsAnItemCarryingOnWhatReachedIt()
    {
        UUID replaced = UUID.randomUUID();
        Problem cut = new Problem("PARSE_XML_MALFORMED", "split", -1, 300,
                null, -1, null, null);
        ItemConverted total = new ItemConverted(item, "claims", 3, 0, NOW,
                List.of(), 1, 1, null, "a.xml", replaced, cut, true);
        ConnectorMessage end = transform().itemComplete(new ItemProgress(item,
                3, 3, 1, total));

        assertThat(end).isEqualTo(new ItemTransformed(item, "claims", 3, 1,
                NOW, List.of(), 1, 1, null, "a.xml", replaced, cut, true));
        assertThat(convert().itemProgress(new ItemProgress(item, 3, 3, 1,
                null))).isInstanceOfSatisfying(ItemProgressed.class,
                        progressed -> assertThat(progressed.intake())
                                .isEqualTo(RecordStageProcessor
                                        .UNKNOWN_INTAKE));
    }
}
