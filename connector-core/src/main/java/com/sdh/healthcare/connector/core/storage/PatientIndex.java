/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.storage;

import static com.sdh.healthcare.connector.contract.table.PatientIndexTable.*;

import com.sdh.healthcare.connector.contract.table.PatientIndexTable;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.crypto.Mac;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;

/**
 * A record stage's patient index (DESIGN.md §11.4,
 * {@link PatientIndexTable}): for each FHIR record the stage stores, a row
 * for each patient identifier it names, holding a keyed hash of the
 * identifier and where the record is. The patient lookup hashes the
 * identifiers it is given, finds their rows, and reads only those records,
 * so what it costs follows the patient's records, not the span of time
 * looked over.
 * <p>
 * Each identifier gives two keys: one of its system and value, one of its
 * value alone, for a lookup that names no system. Each is an HMAC with the
 * pipeline's ID key under a label of its own (design §7.3), so neither is
 * ever a record ID or another MAC of that key, and without the key neither
 * says what it was made from, though identifiers such as medical record
 * numbers are few enough to try every one.
 * <p>
 * Rows are written before the records they point to are committed, so a
 * committed record is never missing from the index; a batch that fails
 * after its rows are committed leaves rows pointing at nothing, which the
 * lookup passes over, and a batch tried again adds its rows again, which
 * the lookup counts once.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class PatientIndex
{

    /** The label of the key of an identifier's system and value. */
    static final String FULL_LABEL = "patient-identifier";

    /** The label of the key of an identifier's value alone. */
    static final String VALUE_LABEL = "patient-identifier-value";

    /** The most keys one scan looks for. */
    public static final int KEYS_A_SCAN = 500;

    /** Not instantiated. */
    private PatientIndex()
    {
    }

    /**
     * A record to index, and the keys of the identifiers it names.
     *
     * @param itemId   its item
     * @param seq      its number in the item
     * @param recordId its ID
     * @param keys     its identifiers' keys ({@link #keys})
     */
    public record Entry(UUID itemId, long seq, String recordId,
            Set<String> keys)
    {
    }

    /**
     * A record the index points to.
     *
     * @param itemId     its item
     * @param seq        its number in the item
     * @param recordId   its ID
     * @param ingestedAt when its rows were written
     */
    public record Found(UUID itemId, long seq, String recordId,
            Instant ingestedAt)
    {
    }

    /**
     * The name of a sink's index.
     *
     * @param sink the sink's name
     * @return the index's
     */
    public static String name(String sink)
    {
        return sink + PatientIndexTable.SUFFIX;
    }

    /**
     * The keys of the identifiers a record names: two each.
     *
     * @param ids    makes the keyed hashes
     * @param named  the identifiers
     * @return their keys
     */
    public static Set<String> keys(RecordIds ids,
            Collection<PatientIdentifiers.Identifier> named)
    {
        Set<String> keys = new LinkedHashSet<>();
        for (PatientIdentifiers.Identifier identifier : named)
        {
            keys.add(full(ids, identifier.system(), identifier.value()));
            keys.add(valueAlone(ids, identifier.value()));
        }
        return keys;
    }

    /**
     * The key to look for an identifier by: of its system and value, or of
     * its value alone if it names no system, which matches the value under
     * any system.
     *
     * @param ids    makes the keyed hashes
     * @param wanted the identifier looked for
     * @return its key
     */
    public static String keyOf(RecordIds ids,
            PatientIdentifiers.Identifier wanted)
    {
        return wanted.system().isEmpty() ? valueAlone(ids, wanted.value())
                : full(ids, wanted.system(), wanted.value());
    }

    /**
     * The key of a system and value.
     *
     * @param ids    makes the keyed hash
     * @param system the system; empty for none
     * @param value  the value
     * @return the key
     */
    private static String full(RecordIds ids, String system, String value)
    {
        Mac mac = ids.newLabelledMac(FULL_LABEL);
        mac.update(system.getBytes(StandardCharsets.UTF_8));
        mac.update((byte) 0);
        return RecordIds.encode(mac.doFinal(
                value.getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * The key of a value alone.
     *
     * @param ids   makes the keyed hash
     * @param value the value
     * @return the key
     */
    private static String valueAlone(RecordIds ids, String value)
    {
        return RecordIds.encode(ids.newLabelledMac(VALUE_LABEL).doFinal(
                value.getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * Writes a batch's rows to one data file of the index, sorted by key,
     * in the partition of the time its records were written.
     *
     * @param index      the index
     * @param entries    the records, with their keys
     * @param ingestedAt when the records' rows were written
     * @return the file; empty if no record names a patient
     * @throws UncheckedIOException if the file can't be written
     */
    public static Optional<DataFile> write(Table index, List<Entry> entries,
            Instant ingestedAt)
    {
        List<GenericRecord> rows = new ArrayList<>();
        OffsetDateTime at = OffsetDateTime.ofInstant(ingestedAt,
                ZoneOffset.UTC);
        for (Entry entry : entries)
        {
            for (String key : entry.keys())
            {
                GenericRecord row = GenericRecord.create(index.schema());
                row.setField(PATIENT_KEY, key);
                row.setField(ITEM_ID, entry.itemId());
                row.setField(SEQ, entry.seq());
                row.setField(RECORD_ID, entry.recordId());
                row.setField(INGESTED_AT, at);
                rows.add(row);
            }
        }
        if (rows.isEmpty())
        {
            return Optional.empty();
        }
        rows.sort(Comparator.comparing(
                (GenericRecord row) -> (String) row.getField(PATIENT_KEY))
                .thenComparing(row -> (String) row.getField(RECORD_ID)));
        PartitionKey partition = new PartitionKey(index.spec(),
                index.schema());
        partition.partition(new InternalRecordWrapper(
                index.schema().asStruct()).wrap(rows.getFirst()));
        String location = index.locationProvider().newDataLocation(
                index.spec(), partition, FileFormat.PARQUET.addExtension(
                        UUID.randomUUID().toString()));
        DataWriter<Record> writer;
        try
        {
            writer = Parquet.writeData(index.io().newOutputFile(location))
                    .schema(index.schema())
                    .withSpec(index.spec())
                    .withPartition(partition)
                    .withSortOrder(index.sortOrder())
                    .setAll(index.properties())
                    .setAll(IngestTables.filterOverrides(index, rows.size()))
                    .metricsConfig(MetricsConfig.forTable(index))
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
        return Optional.of(writer.toDataFile());
    }

    /**
     * Finds the records the index points to for some keys, each once, in
     * a scan for each {@link #KEYS_A_SCAN} keys, many files at once
     * ({@link IndexScan}).
     *
     * @param index the index
     * @param keys  the keys looked for
     * @param from  the earliest time a record may have been written; null
     *              for any
     * @param to    the time before which it was written; null for any
     * @return the records, in the order found
     * @throws UncheckedIOException if the index can't be read
     */
    public static List<Found> find(Table index, Collection<String> keys,
            Instant from, Instant to)
    {
        index.refresh();
        Map<String, Found> found = new LinkedHashMap<>();
        if (index.currentSnapshot() == null)
        {
            return List.of();
        }
        List<String> all = new ArrayList<>(new LinkedHashSet<>(keys));
        for (int start = 0; start < all.size(); start += KEYS_A_SCAN)
        {
            List<String> some = all.subList(start,
                    Math.min(all.size(), start + KEYS_A_SCAN));
            Expression filter = Expressions.in(PATIENT_KEY, some);
            if (from != null)
            {
                filter = Expressions.and(filter, Expressions
                        .greaterThanOrEqual(INGESTED_AT, micros(from)));
            }
            if (to != null)
            {
                filter = Expressions.and(filter,
                        Expressions.lessThan(INGESTED_AT, micros(to)));
            }
            Set<String> wanted = Set.copyOf(some);
            IndexScan.each(index, filter, row -> wanted.contains(
                    (String) row.getField(PATIENT_KEY))
                    && within(row, from, to), row ->
            {
                UUID itemId = (UUID) row.getField(ITEM_ID);
                long seq = (Long) row.getField(SEQ);
                String recordId = (String) row.getField(RECORD_ID);
                found.putIfAbsent(itemId + "/" + seq + "/" + recordId,
                        new Found(itemId, seq, recordId, writtenAt(row)));
            });
        }
        return List.copyOf(found.values());
    }

    /**
     * Whether a row's record was written in a span, to the microsecond, as
     * the index keeps times.
     *
     * @param row  the row
     * @param from the span's start; null for any
     * @param to   its end, exclusive; null for any
     * @return true if it was
     */
    private static boolean within(Record row, Instant from, Instant to)
    {
        long at = micros(writtenAt(row));
        return (from == null || at >= micros(from))
                && (to == null || at < micros(to));
    }

    /**
     * When a row's record was written.
     *
     * @param row the row
     * @return the time
     */
    private static Instant writtenAt(Record row)
    {
        return ((OffsetDateTime) row.getField(INGESTED_AT)).toInstant();
    }

    /**
     * From when the index holds every record its sink holds.
     *
     * @param index the index
     * @return the time; empty if the index doesn't say
     */
    public static Optional<Instant> indexedFrom(Table index)
    {
        String from = index.properties().get(INDEXED_FROM);
        return from == null ? Optional.empty()
                : Optional.of(Instant.parse(from));
    }

    /**
     * Records that the index holds every record from an earlier time, once
     * the records written since then have been indexed: never moves it
     * later.
     *
     * @param index the index
     * @param from  the time
     * @return the time the index then holds every record from
     */
    public static Instant indexedFrom(Table index, Instant from)
    {
        index.refresh();
        Optional<Instant> now = indexedFrom(index);
        if (now.isPresent() && !from.isBefore(now.get()))
        {
            return now.get();
        }
        index.updateProperties().set(INDEXED_FROM, from.toString()).commit();
        return from;
    }

    /**
     * A time as Iceberg's timestamp literal.
     *
     * @param time the time
     * @return microseconds since the epoch
     */
    private static long micros(Instant time)
    {
        return TimeUnit.SECONDS.toMicros(time.getEpochSecond())
                + TimeUnit.NANOSECONDS.toMicros(time.getNano());
    }
}
