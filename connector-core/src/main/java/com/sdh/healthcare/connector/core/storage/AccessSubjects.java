/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.storage;

import static com.sdh.healthcare.connector.contract.table.AccessSubjectsTable.*;

import com.nimbusds.jose.util.JSONObjectUtils;
import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.crypto.RecordCrypto;
import com.sdh.healthcare.connector.contract.crypto.WrappedKey;
import com.sdh.healthcare.connector.contract.table.AccessSubjectsTable;
import com.sdh.healthcare.connector.core.convert.SubjectReader;
import com.sdh.healthcare.connector.core.convert.SubjectReader.Person;
import com.sdh.healthcare.connector.core.convert.SubjectReader.Subject;
import com.sdh.healthcare.connector.core.storage.PatientIdentifiers.Identifier;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.text.ParseException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Supplier;
import javax.crypto.SecretKey;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;

/**
 * A stage's access subject register (ACCESS-LOG.md §5,
 * {@link AccessSubjectsTable}): for each record the stage handles, whom it
 * is about, read by {@link SubjectReader}, so the access log names the
 * patient of every event about the record, for as long as the audit
 * journal is kept, after the record itself is gone.
 * <p>
 * Each record gives a row for each key of each identifier it names, or one
 * row with no key if none can be read. The identifiers, name and birth
 * date are kept only in the row's {@code subject}, sealed as a record's
 * chunk is (DESIGN.md §7.2): with a key derived for the record's item and
 * number from a data key made for the batch, wrapped by the register's own
 * KEK ({@code sdh.crypto.keys.access-subjects-kek}). The keys are HMACs
 * with the pipeline's ID key, which say nothing without it.
 * <p>
 * A batch's rows are written before its records are committed, as the
 * patient index's are, so a committed record always has its row; a batch
 * that fails after leaves rows for records that don't exist, which the
 * log keeps, as the record was handled even though it wasn't stored.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccessSubjects
{

    /** The stage name of a register written by the split stage. */
    public static final String SPLIT = "split";

    /** The stage name of a register written by the transform stage. */
    public static final String TRANSFORM = "transform";

    /** The type and format a run of the access log is recorded under. */
    public static final String SHOWN = "access-log";

    /** How many people one file of a run's record holds, at most. */
    private static final int SHOWN_A_FILE = 10_000;

    /** Makes the batches' data keys. */
    private static final SecureRandom RANDOM = new SecureRandom();

    /** The register. */
    private final Table table;

    /** Wraps each batch's data key. */
    private final KeyProvider keys;

    /** The KEK a batch's data key is wrapped with, read as it starts. */
    private final Supplier<String> kek;

    /** Reads whom a record is about, and makes the keys. */
    private final SubjectReader reader;

    /** Maps a record's types to the log's categories. */
    private final AccessCategories categories;

    /** The stage writing it: {@value #SPLIT} or {@value #TRANSFORM}. */
    private final String stage;

    /** The intake its records arrive through; null if not known. */
    private final String intake;

    /**
     * A record handled, and whom it is about.
     *
     * @param itemId     its item
     * @param seq        its number in the item
     * @param recordId   its ID; null if the stage made none
     * @param generation its item's generation, from 1
     * @param format     its format, such as {@code ccda}
     * @param subject    whom it is about
     * @param landedAt   when its item landed; null if not known
     */
    public record Entry(UUID itemId, long seq, String recordId,
            int generation, String format, Subject subject,
            Instant landedAt)
    {
    }

    /**
     * Creates the register's writer for a stage.
     *
     * @param table      the register
     * @param keys       wraps each batch's data key
     * @param kek        the KEK to wrap them with, read as each batch
     *                   starts
     * @param reader     reads whom a record is about
     * @param categories maps types to categories
     * @param stage      {@value #SPLIT} or {@value #TRANSFORM}
     * @param intake     the intake its records arrive through; null if
     *                   not known
     */
    public AccessSubjects(Table table, KeyProvider keys, Supplier<String> kek,
            SubjectReader reader, AccessCategories categories, String stage,
            String intake)
    {
        this.table = table;
        this.keys = keys;
        this.kek = kek;
        this.reader = reader;
        this.categories = categories;
        this.stage = stage;
        this.intake = intake;
    }

    /**
     * The name of a stage's register.
     *
     * @param stage the stage, such as {@value #SPLIT}
     * @return the register's
     */
    public static String name(String stage)
    {
        return stage + AccessSubjectsTable.SUFFIX;
    }

    /**
     * The register.
     *
     * @return the table
     */
    public Table table()
    {
        return table;
    }

    /**
     * Reads whom a record is about.
     *
     * @return the reader
     */
    public SubjectReader reader()
    {
        return reader;
    }

    /**
     * Writes a batch's rows to one data file of the register, sorted by key,
     * in the partition of the time they are written.
     *
     * @param entries   the records handled
     * @param writtenAt when
     * @return the file, to commit before the records; empty if there are
     *         no entries
     * @throws UncheckedIOException if the file can't be written
     */
    public Optional<DataFile> write(List<Entry> entries, Instant writtenAt)
    {
        if (entries.isEmpty())
        {
            return Optional.empty();
        }
        byte[] dataKey = new byte[32];
        RANDOM.nextBytes(dataKey);
        String kekRef = kek.get();
        WrappedKey wrapped = keys.wrap(kekRef, dataKey);
        OffsetDateTime at = OffsetDateTime.ofInstant(writtenAt,
                ZoneOffset.UTC);
        List<GenericRecord> rows = new ArrayList<>();
        try
        {
            for (Entry entry : entries)
            {
                rows.addAll(rows(entry, dataKey, wrapped, at));
            }
        }
        finally
        {
            Arrays.fill(dataKey, (byte) 0);
        }
        rows.sort(Comparator.comparing(
                (GenericRecord row) -> (String) row.getField(SUBJECT_KEY),
                Comparator.nullsFirst(Comparator.naturalOrder()))
                .thenComparing(row -> (UUID) row.getField(ITEM_ID))
                .thenComparing(row -> (Long) row.getField(SEQ)));
        return Optional.of(writeFile(rows));
    }

    /**
     * A record's rows: one for each key, or one with none.
     *
     * @param entry   the record
     * @param dataKey the batch's data key
     * @param wrapped the data key, wrapped
     * @param at      when the rows are written
     * @return the rows
     */
    private List<GenericRecord> rows(Entry entry, byte[] dataKey,
            WrappedKey wrapped, OffsetDateTime at)
    {
        Subject subject = entry.subject();
        byte[] sealed = null;
        Integer length = null;
        if (!subject.people().isEmpty())
        {
            byte[] json = json(subject).getBytes(StandardCharsets.UTF_8);
            length = json.length;
            SecretKey key = RecordCrypto.recordKey(dataKey, entry.itemId(),
                    entry.seq());
            sealed = RecordCrypto.encryptChunk(key, entry.itemId(),
                    entry.seq(), 0, 1, json);
            Arrays.fill(json, (byte) 0);
        }
        List<String> types = subject.categories();
        List<String> mapped = categories.categories(types);
        Set<String> found = reader.keys(subject);
        List<String> rowKeys = found.isEmpty()
                ? Collections.singletonList(null) : List.copyOf(found);
        List<GenericRecord> rows = new ArrayList<>(rowKeys.size());
        for (String key : rowKeys)
        {
            GenericRecord row = GenericRecord.create(table.schema());
            row.setField(SUBJECT_KEY, key);
            row.setField(ITEM_ID, entry.itemId());
            row.setField(SEQ, entry.seq());
            row.setField(RECORD_ID, entry.recordId());
            row.setField(GENERATION, entry.generation());
            row.setField(STAGE, stage);
            row.setField(SUBJECT, sealed == null ? null
                    : ByteBuffer.wrap(sealed));
            row.setField(SUBJECT_LENGTH, length);
            row.setField(BDK_WRAPPED, ByteBuffer.wrap(wrapped.wrapped()));
            row.setField(KEK_REF, wrapped.keyRef());
            row.setField(TYPES, types);
            row.setField(CATEGORIES, mapped);
            row.setField(INTAKE, intake);
            row.setField(FORMAT, entry.format());
            row.setField(LANDED_AT, entry.landedAt() == null ? null
                    : OffsetDateTime.ofInstant(entry.landedAt(),
                            ZoneOffset.UTC));
            row.setField(WRITTEN_AT, at);
            rows.add(row);
        }
        return rows;
    }

    /**
     * Writes rows to a new data file of the register.
     *
     * @param rows the rows, sorted
     * @return the file
     * @throws UncheckedIOException if it can't be written
     */
    private DataFile writeFile(List<GenericRecord> rows)
    {
        PartitionKey partition = new PartitionKey(table.spec(),
                table.schema());
        partition.partition(new InternalRecordWrapper(
                table.schema().asStruct()).wrap(rows.getFirst()));
        String location = table.locationProvider().newDataLocation(
                table.spec(), partition, FileFormat.PARQUET.addExtension(
                        UUID.randomUUID().toString()));
        DataWriter<Record> writer;
        try
        {
            writer = Parquet.writeData(table.io().newOutputFile(location))
                    .schema(table.schema())
                    .withSpec(table.spec())
                    .withPartition(partition)
                    .withSortOrder(table.sortOrder())
                    .setAll(table.properties())
                    .createWriterFunc(GenericParquetWriter::create)
                    .overwrite()
                    .build();
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
        try (writer)
        {
            for (GenericRecord row : rows)
            {
                writer.write(row);
            }
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
        return writer.toDataFile();
    }

    /**
     * Reads the rows of the register with any of some keys: the records
     * naming a patient, by the keys of the identifiers looked for.
     *
     * @param table the register
     * @param keys  the keys
     * @param found takes each row
     * @throws UncheckedIOException if the register can't be read
     */
    public static void find(Table table, Collection<String> keys,
            Consumer<Record> found)
    {
        if (keys.isEmpty())
        {
            return;
        }
        table.refresh();
        if (table.currentSnapshot() == null)
        {
            return;
        }
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                .where(Expressions.in(SUBJECT_KEY, keys.toArray()))
                .build())
        {
            for (Record row : rows)
            {
                found.accept(row.copy());
            }
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Records whom a run of the access log showed (ACCESS-LOG.md §6.3): a
     * row a person, under the run's ID as the item and the person's place
     * as the number, typed and formatted {@value #SHOWN}, so that the run's
     * {@code access_log.produced} event, naming the run as its item, is in
     * each of their logs. Committed at once.
     *
     * @param run   the run's ID
     * @param shown the people it showed
     * @param at    when
     * @return how many were recorded
     * @throws UncheckedIOException if the register can't be written
     */
    public int recordShown(UUID run, List<Person> shown, Instant at)
    {
        if (shown.isEmpty())
        {
            return 0;
        }
        AppendFiles append = table.newAppend();
        List<Entry> batch = new ArrayList<>();
        for (int seq = 0; seq < shown.size(); seq++)
        {
            batch.add(new Entry(run, seq, null, 1, SHOWN, new Subject(
                    List.of(shown.get(seq)), List.of(SHOWN)), null));
            if (batch.size() == SHOWN_A_FILE || seq == shown.size() - 1)
            {
                write(batch, at).ifPresent(append::appendFile);
                batch.clear();
            }
        }
        append.commit();
        return shown.size();
    }

    /**
     * Reads the rows of the register for some items or record IDs: whom
     * the records a span's events name are about. The register is sorted
     * by key, not by item, so no file can be skipped by its item IDs: it
     * is read whole, and the rows matched as they are read (a filter on
     * the {@code uuid} column could also wrongly skip files, as Iceberg
     * compares UUID bounds).
     *
     * @param table   the register
     * @param items   the items
     * @param records the record IDs
     * @param found   takes each row
     * @throws UncheckedIOException if the register can't be read
     */
    public static void named(Table table, Collection<UUID> items,
            Collection<String> records, Consumer<Record> found)
    {
        if (items.isEmpty() && records.isEmpty())
        {
            return;
        }
        table.refresh();
        if (table.currentSnapshot() == null)
        {
            return;
        }
        Set<UUID> itemSet = new HashSet<>(items);
        Set<String> recordSet = new HashSet<>(records);
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                .build())
        {
            for (Record row : rows)
            {
                if (itemSet.contains((UUID) row.getField(ITEM_ID))
                        || recordSet.contains(
                                (String) row.getField(RECORD_ID)))
                {
                    found.accept(row.copy());
                }
            }
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Opens a row's sealed subject.
     *
     * @param keys unwraps the row's data key
     * @param row  the row
     * @return whom the record is about; {@link Subject#UNRESOLVED}, with
     *         the row's types, if no one could be read
     * @throws IllegalStateException if the subject can't be opened or read
     */
    @SuppressWarnings("unchecked")
    public static Subject open(KeyProvider keys, Record row)
    {
        List<String> types = (List<String>) row.getField(TYPES);
        ByteBuffer sealed = (ByteBuffer) row.getField(SUBJECT);
        if (sealed == null)
        {
            return new Subject(List.of(), types);
        }
        UUID itemId = (UUID) row.getField(ITEM_ID);
        long seq = (Long) row.getField(SEQ);
        byte[] dataKey = keys.unwrap(new WrappedKey(
                (String) row.getField(KEK_REF),
                bytes((ByteBuffer) row.getField(BDK_WRAPPED))));
        try
        {
            byte[] json = RecordCrypto.decryptChunk(
                    RecordCrypto.recordKey(dataKey, itemId, seq), itemId,
                    seq, 0, 1, (Integer) row.getField(SUBJECT_LENGTH),
                    bytes(sealed));
            return new Subject(people(new String(json,
                    StandardCharsets.UTF_8)), types);
        }
        catch (ParseException malformed)
        {
            throw new IllegalStateException("A sealed subject isn't JSON");
        }
        finally
        {
            Arrays.fill(dataKey, (byte) 0);
        }
    }

    /**
     * A subject's people as JSON.
     *
     * @param subject the subject
     * @return {@code {"people":[{"identifiers":[{"system","value"}],
     *         "name","birthDate"}]}}
     */
    static String json(Subject subject)
    {
        List<Object> people = new ArrayList<>();
        for (Person person : subject.people())
        {
            List<Object> identifiers = new ArrayList<>();
            for (Identifier identifier : person.identifiers())
            {
                Map<String, Object> one = new LinkedHashMap<>();
                one.put("system", identifier.system());
                one.put("value", identifier.value());
                identifiers.add(one);
            }
            Map<String, Object> one = new LinkedHashMap<>();
            one.put("identifiers", identifiers);
            one.put("name", person.name());
            one.put("birthDate", person.birthDate());
            people.add(one);
        }
        return JSONObjectUtils.toJSONString(Map.of("people", people));
    }

    /**
     * The people of a subject's JSON.
     *
     * @param json the JSON
     * @return its people
     * @throws ParseException if it isn't JSON
     */
    static List<Person> people(String json) throws ParseException
    {
        List<Person> people = new ArrayList<>();
        Object all = JSONObjectUtils.parse(json).get("people");
        if (!(all instanceof List<?> list))
        {
            return people;
        }
        for (Object each : list)
        {
            if (!(each instanceof Map<?, ?> person))
            {
                continue;
            }
            List<Identifier> identifiers = new ArrayList<>();
            if (person.get("identifiers") instanceof List<?> found)
            {
                for (Object one : found)
                {
                    if (one instanceof Map<?, ?> identifier
                            && identifier.get("value") instanceof String value)
                    {
                        identifiers.add(new Identifier(
                                identifier.get("system") instanceof String
                                        system ? system : "", value));
                    }
                }
            }
            people.add(new Person(identifiers,
                    person.get("name") instanceof String name ? name : null,
                    person.get("birthDate") instanceof String date ? date
                            : null));
        }
        return people;
    }

    /**
     * The bytes of a buffer.
     *
     * @param buffer the buffer
     * @return its remaining bytes, in a new array
     */
    private static byte[] bytes(ByteBuffer buffer)
    {
        ByteBuffer copy = buffer.duplicate();
        byte[] bytes = new byte[copy.remaining()];
        copy.get(bytes);
        return bytes;
    }
}
