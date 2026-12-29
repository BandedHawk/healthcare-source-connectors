/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.maintenance;

import com.sdh.healthcare.connector.core.checkpoint.TableCommitter;
import com.sdh.healthcare.connector.core.storage.IngestTables;
import com.sdh.healthcare.connector.core.storage.StoreReads;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.ToLongFunction;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ExpireSnapshots;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionStatisticsFile;
import org.apache.iceberg.ReachableFileUtil;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.SortOrderComparators;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PropertyUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Maintenance for one ingest table without Spark (design §8.4): retention,
 * bin-pack compaction, snapshot expiry and orphan-file cleanup. On a table
 * with one writer it runs on that writer, never at the same time as ingest
 * (the caller guarantees that). On a table many stage workers append to
 * (STAGES.md §8) it runs on the pod holding the stage's duties lease while
 * the others append: a compaction that conflicts with an append is tried
 * again, and only files older than {@code orphanMinAge} are taken as
 * orphans, so a data file being written isn't one.
 * <p>
 * Every commit goes through the {@link TableCommitter} except snapshot
 * expiry, which must use Iceberg's own commit path to delete files
 * physically. Iceberg deletes a removed file once the snapshot that removed
 * it expires; retention purges at once (see {@link #run}). Files compaction
 * replaced are the exception (DESIGN.md (hk)): expiry leaves them in
 * storage, held in {@link ReplacedFiles} until the stage after has read
 * every record in them, so snapshots can be kept an hour, not a day, and
 * the metadata file every commit writes stays small. It runs straight after
 * {@link TableCommitter#verifyCurrent}; the worst a stale instance could
 * do with it is expire snapshots that are already past retention.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class TableMaintenance
{

    /**
     * The snapshot summary key on the marker snapshot a purge commits, for
     * audit.
     */
    public static final String PURGE_MARKER = "sdh.purge-marker";

    /**
     * The most memory a file's rows may take ({@link #weight}) for a sorted
     * copy to read it ahead of its turn, with others: 2 MiB, so that a file
     * of a few rows with a 1 MiB Bloom filter, as written before
     * 2026-12-28, is.
     */
    private static final long READ_AHEAD_BYTES = 2L << 20;

    /** The item ID column, where a table has one. */
    static final String ITEM_ID = "item_id";

    /** The record ID column, where a table has one. */
    static final String RECORD_ID = "record_id";

    /** Logs what each run did, without PHI. */
    private static final Logger LOG = LoggerFactory.getLogger(
            TableMaintenance.class);

    /**
     * The fewest small manifests worth rewriting. A rewrite leaves one or a
     * few per partition written to lately, small until it fills: a day's
     * sixteen item buckets, or two days' just after midnight. Fewer than
     * this, and a rewrite would only write them again.
     */
    static final int MIN_SMALL_MANIFESTS = 48;

    /**
     * What one run did, for logs and tests.
     *
     * @param table                 the table's name
     * @param retentionDeletedFiles data files removed by retention
     * @param purgedFiles           data files removed or rewritten by the
     *                              caller's purge, such as of given-up
     *                              items
     * @param compactedFiles        small files compacted
     * @param compactedInto         files they were compacted into
     * @param compactedBytes        bytes rewritten by compaction
     * @param expiredSnapshots      snapshots expired
     * @param orphansDeleted        unreferenced files deleted
     * @param rewrittenManifests    small manifests rewritten, clustered
     *                              by partition
     * @param releasedFiles         replaced files held until now, deleted
     *                              (DESIGN.md (hk)): taken up by the stage
     *                              after, or erased with what replaced them
     */
    public record Report(String table, int retentionDeletedFiles,
            int purgedFiles, int compactedFiles, int compactedInto,
            long compactedBytes, int expiredSnapshots, int orphansDeleted,
            int rewrittenManifests, int releasedFiles)
    {
    }

    /**
     * Rows a caller removes before compaction and expiry, such as the
     * chunks of items given up, so the files it removes are deleted from
     * storage in the same run, as retention's are.
     */
    @FunctionalInterface
    public interface Purge
    {

        /** Purges nothing. */
        Purge NONE = (table, now) -> 0;

        /**
         * Removes the rows, committing through the table's fence.
         *
         * @param table the table
         * @param now   the time of the run
         * @return how many data files were removed or rewritten
         */
        int purge(Table table, Instant now);
    }

    /**
     * What {@link #copyRows} wrote.
     *
     * @param file the new file; null if no row was kept
     * @param read how many rows were read
     * @param kept how many were kept
     */
    public record Copied(DataFile file, long read, long kept)
    {
    }

    /** Allowed for a Parquet file's footer and a row's small columns. */
    private static final long FOOTER_BYTES = 256L << 10;

    /** Commits under the lease. */
    private final TableCommitter committer;

    /** The maintenance settings. */
    private final MaintenanceSettings settings;

    /** Tells the time, for retention and ages. */
    private final Clock clock;

    /** The files compaction replaced, held for the stage after. */
    private final ReplacedFiles replaced;

    /**
     * Files a compaction wrote that another would only write again: left
     * alone while this maintenance runs, so none is rewritten at every run.
     */
    private final Set<String> settled = ConcurrentHashMap.newKeySet();

    /**
     * Creates the maintenance, holding no replaced file: expiry deletes
     * what it frees at once.
     *
     * @param committer commits under the lease
     * @param settings  the maintenance settings
     * @param clock     tells the time
     */
    public TableMaintenance(TableCommitter committer,
            MaintenanceSettings settings, Clock clock)
    {
        this(committer, settings, clock, ReplacedFiles.NONE);
    }

    /**
     * Creates the maintenance.
     *
     * @param committer commits under the lease
     * @param settings  the maintenance settings
     * @param clock     tells the time
     * @param replaced  the files compaction replaced, held for the stage
     *                  after (DESIGN.md (hk))
     */
    public TableMaintenance(TableCommitter committer,
            MaintenanceSettings settings, Clock clock,
            ReplacedFiles replaced)
    {
        this.committer = committer;
        this.settings = settings;
        this.clock = clock;
        this.replaced = Objects.requireNonNull(replaced, "replaced");
    }

    /**
     * Runs maintenance on a table, with the retention cutoff as configured.
     *
     * @param table      the table
     * @param timeColumn the partition source column, used for retention
     *                   ({@code ingested_at} or {@code landed_at})
     * @param retention  delete rows older than this (whole UTC days); empty
     *                   = keep forever
     * @param orphans    also clean up unreferenced files this run
     * @return what it did
     */
    public Report run(Table table, String timeColumn,
            Optional<Duration> retention, boolean orphans)
    {
        return run(table, timeColumn, retention, orphans,
                UnaryOperator.identity());
    }

    /**
     * Runs maintenance on a table, letting the caller keep more than the
     * retention would: for a table whose records span several rows written
     * at different times, such as a landed item's chunks, so none is purged
     * in part.
     *
     * @param table      the table
     * @param timeColumn the partition source column, used for retention
     * @param retention  delete rows older than this (whole UTC days); empty
     *                   = keep forever
     * @param orphans    also clean up unreferenced files this run
     * @param keepFrom   given the start of the first day retention keeps,
     *                   returns the instant from which rows must be kept
     *                   instead; an instant after the one given is ignored,
     *                   and the result is taken back to the start of its
     *                   UTC day
     * @return what it did
     */
    public Report run(Table table, String timeColumn,
            Optional<Duration> retention, boolean orphans,
            UnaryOperator<Instant> keepFrom)
    {
        return run(table, timeColumn, retention, orphans, keepFrom,
                Purge.NONE);
    }

    /**
     * Runs maintenance on a table, with a purge of the caller's after
     * retention.
     *
     * @param table      the table
     * @param timeColumn the partition source column, used for retention
     * @param retention  delete rows older than this (whole UTC days); empty
     *                   = keep forever
     * @param orphans    also clean up unreferenced files this run
     * @param keepFrom   where rows must be kept from instead, as for
     *                   {@link #run(Table, String, Optional, boolean,
     *                   UnaryOperator)}
     * @param purge      removes rows the caller no longer keeps
     * @return what it did
     */
    public Report run(Table table, String timeColumn,
            Optional<Duration> retention, boolean orphans,
            UnaryOperator<Instant> keepFrom, Purge purge)
    {
        Span span = Telemetry.get().span("maintenance",
                Fields.of(Attr.TABLE, table.name()));
        try (Scope ignored = span.makeCurrent())
        {
            return runTraced(table, timeColumn, retention, orphans,
                    keepFrom, purge);
        }
        catch (RuntimeException | Error failure)
        {
            Telemetry.fail(span, failure);
            throw failure;
        }
        finally
        {
            span.end();
        }
    }

    /**
     * Runs maintenance inside the run's span.
     *
     * @param table      the table
     * @param timeColumn the partition source column
     * @param retention  how long rows are kept; empty = forever
     * @param orphans    also clean up unreferenced files
     * @param keepFrom   where rows must be kept from instead
     * @param purge      removes rows the caller no longer keeps
     * @return what it did
     */
    private Report runTraced(Table table, String timeColumn,
            Optional<Duration> retention, boolean orphans,
            UnaryOperator<Instant> keepFrom, Purge purge)
    {
        committer.verifyCurrent(table);
        Instant now = clock.instant();

        int retentionDeleted = 0;
        int released = 0;
        Long purgeBefore = null;
        if (retention.isPresent())
        {
            Instant cutoff = retentionCutoff(retention.get(), now, keepFrom);
            retentionDeleted = applyRetention(table, timeColumn, cutoff);
            // Held copies of the days deleted go with them.
            released += deleteHeld(table, replaced.before(table.name(),
                    cutoff.atOffset(ZoneOffset.UTC).toLocalDate()));
        }
        int purged = purge.purge(table, now);
        if (purged > 0)
        {
            // A purge or a re-key leaves no copy of what it replaced: any
            // held file may hold the item, or a key wrapped by the old KEK.
            released += deleteHeld(table, replaced.all(table.name()));
        }
        if (retentionDeleted + purged > 0)
        {
            // Iceberg's expiry deletes a file only once the snapshot that
            // removed it has expired, and the current snapshot never
            // expires. A marker snapshot makes the delete non-current, so
            // it (and every snapshot before it) can be expired now and the
            // PHI files deleted in this run. The marker is an empty append
            // of its own: a stage's committer adds no snapshot for an empty
            // change, as the fenced one does.
            committer.commit(table, transaction -> transaction
                    .newFastAppend().set(PURGE_MARKER, "retention").commit());
            purgeBefore = table.currentSnapshot().timestampMillis() + 1;
        }

        long[] compaction = settings.compaction()
                ? compact(table) : new long[3];
        int manifests = rewriteSmallManifests(table);
        int expired = expire(table, now, purgeBefore);
        released += releaseHeld(table);
        int orphansDeleted = orphans ? deleteOrphans(table, now) : 0;

        Report report = new Report(table.name(), retentionDeleted, purged,
                (int) compaction[0], (int) compaction[1], compaction[2],
                expired, orphansDeleted, manifests, released);
        LOG.info("maintenance.done table={} retentionDeletedFiles={}"
                + " purgedFiles={} compactedFiles={} into={}"
                + " expiredSnapshots={} orphansDeleted={}"
                + " rewrittenManifests={} releasedFiles={}", table.name(),
                report.retentionDeletedFiles(), report.purgedFiles(),
                report.compactedFiles(),
                report.compactedInto(), report.expiredSnapshots(),
                report.orphansDeleted(), report.rewrittenManifests(),
                report.releasedFiles());
        return report;
    }

    /**
     * Expires snapshots past the retention, between full runs
     * (DESIGN.md (hk)): at a commit every second or so, an hour's
     * retention checked only hourly would let the metadata file grow to
     * two hours of snapshots. Held replaced files stay, and those taken up
     * by the stage after go.
     *
     * @param table the table
     * @return how many snapshots were expired
     */
    public int expireSnapshots(Table table)
    {
        int expired = expire(table, clock.instant(), null);
        releaseHeld(table);
        return expired;
    }

    // ---- replaced files ----

    /**
     * Deletes the held files that can go now (DESIGN.md (hk)), unless the
     * table was restored and its orphans are kept: messages may still name
     * them, as they may the orphans.
     *
     * @param table the table
     * @return how many were deleted
     */
    private int releaseHeld(Table table)
    {
        if (table.properties().containsKey(TableRestore.KEEP_ORPHANS))
        {
            return 0;
        }
        return deleteHeld(table, replaced.releasable(table.name()));
    }

    /**
     * Deletes held files from storage, then forgets them. A file already
     * gone (a restore's store, or a run that stopped between the two) is
     * forgotten too.
     *
     * @param table     the table
     * @param locations the files
     * @return how many were deleted
     */
    private int deleteHeld(Table table, List<String> locations)
    {
        if (locations.isEmpty())
        {
            return 0;
        }
        for (String location : locations)
        {
            try
            {
                table.io().deleteFile(location);
            }
            catch (NotFoundException gone)
            {
                // Forgotten below all the same.
            }
        }
        replaced.released(table.name(), locations);
        return locations.size();
    }

    /**
     * The UTC day of a data file's partition, if its table is partitioned
     * by day.
     *
     * @param table the table
     * @param file  the file
     * @return the day; null if none
     */
    static LocalDate partitionDay(Table table, DataFile file)
    {
        PartitionSpec spec = table.specs().get(file.specId());
        if (spec == null)
        {
            return null;
        }
        for (int index = 0; index < spec.fields().size(); index++)
        {
            if ("day".equals(spec.fields().get(index).transform().toString()))
            {
                Integer days = file.partition().get(index, Integer.class);
                return days == null ? null : LocalDate.ofEpochDay(days);
            }
        }
        return null;
    }

    // ---- manifests ----

    /**
     * Rewrites a table's small data manifests, if there are enough of them,
     * into manifests clustered by partition (docs/PERFORMANCE.md §3.3). A
     * stage's every commit adds a small manifest, and a scan plans every
     * manifest its filter can't rule out: clustered, a lookup by day (and,
     * on a table partitioned by an item bucket too, by item) opens about one
     * manifest per partition, not one per commit. Cheap: it reads and writes
     * only manifests, never data, so it runs every few minutes, apart from
     * the full run. A manifest of at least half the target size
     * ({@code commit.manifest.target-size-bytes}) is left as it is, so the
     * same manifests aren't rewritten again and again.
     *
     * @param table the table
     * @return how many manifests were rewritten; 0 if too few were small
     * @throws com.sdh.healthcare.connector.core.checkpoint.LeaseLostException
     *         if the lease was lost
     */
    public int rewriteManifests(Table table)
    {
        Span span = Telemetry.get().span("maintenance.manifests",
                Fields.of(Attr.TABLE, table.name()));
        try (Scope ignored = span.makeCurrent())
        {
            int rewritten = rewriteSmallManifests(table);
            if (rewritten > 0)
            {
                LOG.info("maintenance.manifests_rewritten table={}"
                        + " manifests={}", table.name(), rewritten);
            }
            return rewritten;
        }
        catch (RuntimeException | Error failure)
        {
            Telemetry.fail(span, failure);
            throw failure;
        }
        finally
        {
            span.end();
        }
    }

    /**
     * Rewrites the small data manifests of the table's current snapshot,
     * clustered by partition, if there are at least
     * {@value #MIN_SMALL_MANIFESTS}.
     *
     * @param table the table
     * @return how many were rewritten
     */
    private int rewriteSmallManifests(Table table)
    {
        committer.verifyCurrent(table);
        table.refresh();
        Snapshot current = table.currentSnapshot();
        if (current == null)
        {
            return 0;
        }
        long small = PropertyUtil.propertyAsLong(table.properties(),
                TableProperties.MANIFEST_TARGET_SIZE_BYTES,
                TableProperties.MANIFEST_TARGET_SIZE_BYTES_DEFAULT) / 2;
        int count = (int) current.dataManifests(table.io()).stream()
                .filter(manifest -> manifest.length() < small).count();
        if (count < MIN_SMALL_MANIFESTS)
        {
            return 0;
        }
        Map<Integer, PartitionSpec> specs = table.specs();
        committer.commit(table, transaction -> transaction.rewriteManifests()
                .rewriteIf(manifest -> manifest.length() < small)
                .clusterBy(file -> file.specId() + "/"
                        + specs.get(file.specId())
                                .partitionToPath(file.partition()))
                .commit());
        return count;
    }

    // ---- retention ----

    /**
     * The start of the first UTC day retention keeps: {@code now -
     * retention}, or where {@code keepFrom} says rows must be kept from, if
     * that is earlier.
     *
     * @param retention how long rows are kept
     * @param now       the time now
     * @param keepFrom  where rows must be kept from instead
     * @return the cutoff
     */
    private static Instant retentionCutoff(Duration retention, Instant now,
            UnaryOperator<Instant> keepFrom)
    {
        Instant byAge = now.minus(retention).truncatedTo(ChronoUnit.DAYS);
        Instant held = keepFrom.apply(byAge);
        return held.isBefore(byAge)
                ? held.truncatedTo(ChronoUnit.DAYS) : byAge;
    }

    /**
     * Deletes the whole UTC days before a cutoff.
     *
     * @param table      the table
     * @param timeColumn the partition source column
     * @param cutoff     the start of the first day kept
     * @return the number of data files removed
     */
    private int applyRetention(Table table, String timeColumn,
            Instant cutoff)
    {
        Expression older = Expressions.lessThan(timeColumn,
                TimeUnit.MILLISECONDS.toMicros(cutoff.toEpochMilli()));
        int matching = 0;
        try (CloseableIterable<FileScanTask> tasks =
                table.newScan().filter(older).planFiles())
        {
            for (FileScanTask ignored : tasks)
            {
                matching++;
            }
        }
        catch (IOException failure)
        {
            throw new UncheckedIOException(failure);
        }
        if (matching == 0)
        {
            return 0; // no empty snapshot
        }
        committer.commit(table, transaction -> transaction.newDelete()
                .deleteFromRowFilter(older).commit());
        // PHI deletion is audited: which table, how many files, and the
        // first day kept.
        Telemetry.get().audit("maintenance.retention",
                Fields.of(Attr.TABLE, table.name())
                        .with(Attr.COUNT, matching)
                        .with(Attr.REASON, "before "
                                + cutoff.atOffset(ZoneOffset.UTC)
                                        .toLocalDate()));
        return matching;
    }

    // ---- compaction ----

    /**
     * Bin-packs small files per partition, by the memory their rows may
     * take ({@link #weight}): a bin is sorted in memory, so files packed by
     * their size on disk could be written as many again at every run.
     *
     * @param table the table
     * @return {inputFiles, outputFiles, inputBytes}
     */
    private long[] compact(Table table)
    {
        long target = compactionTarget(table);
        long small = (long) (target * settings.smallFileFraction());
        Snapshot start = table.currentSnapshot();
        if (start == null)
        {
            return new long[3];
        }
        Map<String, List<DataFile>> byPartition = new LinkedHashMap<>();
        List<List<DataFile>> oversized = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks =
                table.newScan().planFiles())
        {
            for (FileScanTask task : tasks)
            {
                DataFile file = task.file();
                if (!task.deletes().isEmpty()
                        || settled.contains(file.location()))
                {
                    continue;
                }
                if (hasOversizedRowGroup(file, bloomFilterBytes(table)))
                {
                    // Written before row groups were small (design §8.4):
                    // rewritten on its own, however few there are.
                    oversized.add(List.of(file));
                }
                else if (weight(table.schema(), file) < small)
                {
                    byPartition.computeIfAbsent(
                            table.spec().partitionToPath(file.partition()),
                            partition -> new ArrayList<>())
                            .add(file);
                }
            }
        }
        catch (IOException failure)
        {
            throw new UncheckedIOException(failure);
        }

        List<List<DataFile>> bins = new ArrayList<>(oversized);
        for (List<DataFile> files : byPartition.values())
        {
            if (files.size() < settings.minInputFiles())
            {
                continue;
            }
            for (List<DataFile> bin : binPack(files, target,
                    file -> weight(table.schema(), file)))
            {
                if (bin.size() >= 2)
                {
                    bins.add(bin);
                }
            }
        }
        long inputFiles = 0;
        long outputFiles = 0;
        long bytes = 0;
        for (List<DataFile> bin : bins)
        {
            long binBytes = bin.stream()
                    .mapToLong(DataFile::fileSizeInBytes).sum();
            if (bytes > 0 && bytes + binBytes
                    > settings.maxRewriteBytesPerRun())
            {
                LOG.info("maintenance.compaction_budget_reached"
                        + " table={} bytes={}", table.name(), bytes);
                return new long[]
                {
                    inputFiles, outputFiles, bytes
                };
            }
            outputFiles += rewrite(table, start.snapshotId(), bin, target);
            inputFiles += bin.size();
            bytes += binBytes;
        }
        return new long[]
        {
            inputFiles, outputFiles, bytes
        };
    }

    /**
     * Packs files into bins of at most the target size, largest first, each
     * into the first bin it fits.
     *
     * @param files  the files
     * @param target the target size of a bin, in bytes
     * @param weight a file's size, in bytes
     * @return the bins
     */
    static List<List<DataFile>> binPack(List<DataFile> files, long target,
            ToLongFunction<DataFile> weight)
    {
        List<DataFile> sorted = new ArrayList<>(files);
        sorted.sort((left, right) -> Long.compare(weight.applyAsLong(right),
                weight.applyAsLong(left)));
        List<List<DataFile>> bins = new ArrayList<>();
        List<Long> sizes = new ArrayList<>();
        for (DataFile file : sorted)
        {
            long size = weight.applyAsLong(file);
            int fit = -1;
            for (int index = 0; index < bins.size(); index++)
            {
                if (sizes.get(index) + size <= target)
                {
                    fit = index;
                    break;
                }
            }
            if (fit < 0)
            {
                bins.add(new ArrayList<>());
                sizes.add(0L);
                fit = bins.size() - 1;
            }
            bins.get(fit).add(file);
            sizes.set(fit, sizes.get(fit) + size);
        }
        return bins;
    }

    /**
     * The most memory a file's rows are taken to need when sorted, as {@link
     * #rowBytes} counts them: the file's own size, for its binary values,
     * and for each row 64 bytes a text column (an ID or a digest) and 16
     * bytes any other. A file of small rows compresses to far less.
     *
     * @param schema the table's schema
     * @param file   the file
     * @return the bytes
     */
    static long weight(Schema schema, DataFile file)
    {
        long row = 0;
        for (Types.NestedField column : schema.columns())
        {
            row += column.type().typeId() == Type.TypeID.STRING ? 64 : 16;
        }
        return file.fileSizeInBytes() + file.recordCount() * row;
    }

    /**
     * The size compaction aims for: the table's target file size, but at
     * most {@link IngestTables#TARGET_FILE_BYTES} (64 MiB), since a bin is
     * sorted in memory (design §8.4).
     *
     * @param table the table
     * @return the bytes
     */
    static long compactionTarget(Table table)
    {
        long property = Long.parseLong(table.properties().getOrDefault(
                TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
                Long.toString(
                        TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT)));
        return Math.min(property, IngestTables.TARGET_FILE_BYTES);
    }

    /**
     * Whether a file has a row group over twice
     * {@link IngestTables#ROW_GROUP_BYTES}, from its split offsets: written
     * before row groups were small, so a read of one record from it holds
     * the whole group (STAGES.md §17.10.9, 4e). The last group is measured
     * to the end of the file, so what follows it is allowed for: the footer
     * and each group's Bloom filters. A file without split offsets is taken
     * as it is.
     *
     * @param file  the data file
     * @param bloom the most bytes of Bloom filters a row group has
     * @return true if it should be rewritten
     */
    static boolean hasOversizedRowGroup(DataFile file, long bloom)
    {
        List<Long> offsets = file.splitOffsets();
        if (offsets == null || offsets.isEmpty())
        {
            return false;
        }
        // A group just under its size takes one more row, at most a chunk
        // of that size and its other columns.
        long limit = 2 * IngestTables.ROW_GROUP_BYTES + FOOTER_BYTES;
        for (int index = 0; index < offsets.size(); index++)
        {
            long end = index + 1 < offsets.size() ? offsets.get(index + 1)
                    : file.fileSizeInBytes() - bloom * offsets.size();
            if (end - offsets.get(index) > limit)
            {
                return true;
            }
        }
        return false;
    }

    /**
     * The most bytes of Bloom filters a row group of a table's files has.
     *
     * @param table the table
     * @return the bytes; none if no column has one
     */
    static long bloomFilterBytes(Table table)
    {
        Map<String, String> properties = table.properties();
        long columns = properties.entrySet().stream()
                .filter(property -> property.getKey().startsWith(
                        TableProperties
                                .PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX)
                        && Boolean.parseBoolean(property.getValue()))
                .count();
        return columns * Long.parseLong(properties.getOrDefault(
                TableProperties.PARQUET_BLOOM_FILTER_MAX_BYTES,
                Integer.toString(TableProperties
                        .PARQUET_BLOOM_FILTER_MAX_BYTES_DEFAULT)));
    }

    /**
     * Copies the rows of {@code bin} unchanged (ciphertext included) into
     * new files sorted by the table's sort order (design §8.4), each at most
     * {@code target} bytes of rows, and swaps them in with
     * {@code RewriteFiles}, validated from {@code startSnapshot}.
     *
     * @param table         the table
     * @param startSnapshot the snapshot the files were chosen from
     * @param bin           the files to merge, all in one partition
     * @param target        the most rows' bytes a new file holds
     * @return how many files were written
     * @throws IllegalStateException if the new files' row count is wrong
     */
    private int rewrite(Table table, long startSnapshot, List<DataFile> bin,
            long target)
    {
        long expectedRows = 0;
        for (DataFile file : bin)
        {
            expectedRows += file.recordCount();
        }
        Map<String, Set<ReplacedFiles.RecordKey>> records =
                replaced.wantsRecords() ? new LinkedHashMap<>() : null;
        Sorted sorted = copySorted(table, bin, target, "compact", records);
        long written = sorted.files().stream()
                .mapToLong(DataFile::recordCount).sum();
        if (sorted.files().isEmpty() || written != expectedRows
                || sorted.read() != expectedRows)
        {
            sorted.files().forEach(
                    file -> deleteQuietly(table, file.location()));
            throw new IllegalStateException(
                    "Compaction row count mismatch in " + table.name());
        }
        committer.commit(table, transaction ->
        {
            RewriteFiles rewriteFiles = transaction.newRewrite()
                    .validateFromSnapshot(startSnapshot);
            bin.forEach(rewriteFiles::deleteFile);
            sorted.files().forEach(rewriteFiles::addFile);
            rewriteFiles.commit();
        });
        hold(table, bin, records);
        settle(table, bin, sorted.files());
        return sorted.files().size();
    }

    /**
     * Notes the files a compaction wrote that the next would only write
     * again: as many as it merged, or one still with a row group too large.
     * Neither is expected, so it is logged.
     *
     * @param table the table
     * @param bin   the files replaced
     * @param files the files written
     */
    private void settle(Table table, List<DataFile> bin,
            List<DataFile> files)
    {
        long bloom = bloomFilterBytes(table);
        boolean merged = bin.size() < 2 || files.size() < bin.size();
        List<String> again = files.stream()
                .filter(file -> !merged || hasOversizedRowGroup(file, bloom))
                .map(DataFile::location).toList();
        if (!again.isEmpty())
        {
            settled.addAll(again);
            LOG.warn("maintenance.compaction_no_gain table={} files={}"
                    + " into={}", table.name(), bin.size(), files.size());
        }
    }

    /**
     * Holds the files a compaction replaced (DESIGN.md (hk)). Its commit
     * has succeeded, so a failure here isn't one of the compaction's: the
     * files are then deleted when their snapshots expire, as before, and a
     * message naming one is read by a scan of its day.
     *
     * @param table   the table
     * @param bin     the files replaced
     * @param records the records in each, by location; null if not wanted
     */
    private void hold(Table table, List<DataFile> bin,
            Map<String, Set<ReplacedFiles.RecordKey>> records)
    {
        if (replaced == ReplacedFiles.NONE)
        {
            return;
        }
        List<ReplacedFiles.Replaced> files = new ArrayList<>();
        for (DataFile file : bin)
        {
            files.add(new ReplacedFiles.Replaced(file.location(),
                    partitionDay(table, file), records == null ? Set.of()
                            : records.getOrDefault(file.location(),
                                    Set.of())));
        }
        try
        {
            replaced.hold(table.name(), files);
        }
        catch (RuntimeException failure)
        {
            LOG.warn("maintenance.replaced_not_held table={} files={}"
                    + " error={}", table.name(), files.size(),
                    failure.getClass().getSimpleName());
        }
    }

    /**
     * What {@link #copySorted} wrote.
     *
     * @param files the new files, in the order written
     * @param read  how many rows were read
     */
    record Sorted(List<DataFile> files, long read)
    {
    }

    /**
     * Copies the rows of data files, unchanged (ciphertext included), into
     * new files in the first one's partition, each sorted by the table's
     * sort order and holding at most {@code runBytes} of rows (as
     * {@link #rowBytes} counts them), with the writers' overrides
     * ({@link IngestTables#WRITE_OVERRIDES}). The rows of a file are held in
     * memory to sort them. A table without a sort order keeps the rows in
     * the order read. Small files are read first, many at once
     * ({@link StoreReads}). Nothing is committed: the caller swaps the
     * files in, or deletes them.
     *
     * @param table    the table
     * @param files    the files, all in one partition
     * @param runBytes the most rows' bytes one new file holds
     * @param prefix   the start of the new files' names
     * @return the new files and how many rows were read
     * @throws UncheckedIOException if a file can't be read or written
     */
    static Sorted copySorted(Table table, List<DataFile> files, long runBytes,
            String prefix)
    {
        return copySorted(table, files, runBytes, prefix, null);
    }

    /**
     * Copies the rows of data files as {@link #copySorted(Table, List, long,
     * String)} does, noting the records in each file as it reads them.
     *
     * @param table    the table
     * @param files    the files, all in one partition
     * @param runBytes the most rows' bytes one new file holds
     * @param prefix   the start of the new files' names
     * @param records  filled with the records in each file, by location,
     *                 if the table has item IDs; null to note none
     * @return the new files and how many rows were read
     * @throws UncheckedIOException if a file can't be read or written
     */
    static Sorted copySorted(Table table, List<DataFile> files, long runBytes,
            String prefix, Map<String, Set<ReplacedFiles.RecordKey>> records)
    {
        boolean items = records != null
                && table.schema().findField(ITEM_ID) != null;
        boolean recordIds = items
                && table.schema().findField(RECORD_ID) != null;
        SortOrder order = table.sortOrder();
        Comparator<StructLike> comparator = order.isUnsorted() ? null
                : SortOrderComparators.forSchema(table.schema(), order);
        Runs runs = new Runs(table, files.getFirst(), runBytes, comparator,
                order, prefix);
        long[] read = new long[1];
        List<DataFile> small = new ArrayList<>();
        List<DataFile> large = new ArrayList<>();
        for (DataFile file : files)
        {
            (weight(table.schema(), file) <= READ_AHEAD_BYTES ? small : large)
                    .add(file);
        }
        try
        {
            // Small files wait on the store, not on the copying, so many
            // are read at once, each held whole until its turn.
            StoreReads.inOrder(small, file ->
            {
                List<Record> rows = new ArrayList<>();
                readRows(table, file, rows::add);
                return rows;
            }, (file, rows) ->
            {
                note(file, rows, items, recordIds, records);
                rows.forEach(runs::add);
                read[0] += rows.size();
            });
            for (DataFile file : large)
            {
                note(file, List.of(), items, recordIds, records);
                readRows(table, file, row ->
                {
                    note(file, List.of(row), items, recordIds, records);
                    runs.add(row);
                    read[0]++;
                });
            }
            runs.finish();
        }
        catch (RuntimeException failure)
        {
            runs.written.forEach(
                    file -> deleteQuietly(table, file.location()));
            throw failure;
        }
        return new Sorted(List.copyOf(runs.written), read[0]);
    }

    /**
     * Reads a data file's rows, in order.
     *
     * @param table the table
     * @param file  the file
     * @param take  takes each row
     * @throws UncheckedIOException if it can't be read
     */
    private static void readRows(Table table, DataFile file,
            Consumer<Record> take)
    {
        try (CloseableIterable<Record> rows = Parquet.read(
                table.io().newInputFile(file.location(),
                        file.fileSizeInBytes()))
                .project(table.schema())
                .createReaderFunc(fileSchema -> GenericParquetReaders
                        .buildReader(table.schema(), fileSchema))
                .build())
        {
            for (Record row : rows)
            {
                take.accept(row);
            }
        }
        catch (IOException failure)
        {
            throw new UncheckedIOException(failure);
        }
    }

    /**
     * Notes which records a file held, for readers still pointed to it.
     *
     * @param file      the file
     * @param rows      rows of it
     * @param items     whether to note them
     * @param recordIds whether the table has record IDs
     * @param records   takes the records in each file; null for none
     */
    private static void note(DataFile file, List<Record> rows, boolean items,
            boolean recordIds,
            Map<String, Set<ReplacedFiles.RecordKey>> records)
    {
        if (!items)
        {
            return;
        }
        Set<ReplacedFiles.RecordKey> inFile = records.computeIfAbsent(
                file.location(), location -> new HashSet<>());
        for (Record row : rows)
        {
            inFile.add(new ReplacedFiles.RecordKey(
                    (UUID) row.getField(ITEM_ID), recordIds
                            ? (String) row.getField(RECORD_ID) : null));
        }
    }

    /** The files a sorted copy writes, a run of rows each. */
    private static final class Runs
    {

        /** The table. */
        private final Table table;

        /** A file of the partition the rows are in. */
        private final DataFile first;

        /** The most rows' bytes a file holds. */
        private final long most;

        /** The table's sort order; null to keep the rows' order. */
        private final Comparator<StructLike> comparator;

        /** The table's sort order, recorded in the files. */
        private final SortOrder order;

        /** The start of the files' names. */
        private final String prefix;

        /** The files written so far. */
        private final List<DataFile> written = new ArrayList<>();

        /** The rows for the next file. */
        private final List<Record> run = new ArrayList<>();

        /** Their bytes. */
        private long bytes;

        /**
         * Starts a copy.
         *
         * @param table      the table
         * @param first      a file of the partition the rows are in
         * @param most       the most rows' bytes a file holds
         * @param comparator the table's sort order; null to keep the rows'
         * @param order      the table's sort order, recorded in the files
         * @param prefix     the start of the files' names
         */
        Runs(Table table, DataFile first, long most,
                Comparator<StructLike> comparator, SortOrder order,
                String prefix)
        {
            this.table = table;
            this.first = first;
            this.most = most;
            this.comparator = comparator;
            this.order = order;
            this.prefix = prefix;
        }

        /**
         * Adds a row, writing those before it if it would be too many.
         *
         * @param row the row
         */
        void add(Record row)
        {
            long size = rowBytes(row);
            if (!run.isEmpty() && bytes + size > most)
            {
                finish();
            }
            run.add(row);
            bytes += size;
        }

        /** Writes the rows held, if any. */
        void finish()
        {
            if (run.isEmpty())
            {
                return;
            }
            try
            {
                written.add(writeRun(table, first, run, comparator, order,
                        prefix));
            }
            catch (IOException failure)
            {
                throw new UncheckedIOException(failure);
            }
            run.clear();
            bytes = 0;
        }
    }

    /**
     * Where a rewritten file goes: its partition's path, as Iceberg's own
     * writers do, and none for an unpartitioned table, whose empty path
     * would put a double slash in the key. A store that collapses it, as
     * SeaweedFS does, keeps the object under another key than the table
     * names, so its versions can't be found by that name.
     *
     * @param table     the table
     * @param partition the file's partition
     * @param prefix    its name's prefix
     * @return its location
     */
    static String newLocation(Table table, StructLike partition,
            String prefix)
    {
        String name = FileFormat.PARQUET.addExtension(prefix + "-"
                + UUID.randomUUID());
        return table.spec().isUnpartitioned()
                ? table.locationProvider().newDataLocation(name)
                : table.locationProvider().newDataLocation(table.spec(),
                        partition, name);
    }

    /**
     * Sorts rows and writes them to one new file.
     *
     * @param table      the table
     * @param first      a file of the partition the rows are in
     * @param run        the rows; sorted in place
     * @param comparator the table's sort order; null to keep their order
     * @param order      the table's sort order, recorded in the file
     * @param prefix     the start of the new file's name
     * @return the new file
     * @throws IOException if it can't be written
     */
    private static DataFile writeRun(Table table, DataFile first,
            List<Record> run, Comparator<StructLike> comparator,
            SortOrder order, String prefix) throws IOException
    {
        if (comparator != null)
        {
            run.sort(comparator);
        }
        String location = newLocation(table, first.partition(), prefix);
        DataWriter<Record> writer = Parquet.writeData(
                table.io().newOutputFile(location))
                .schema(table.schema())
                .withSpec(table.spec())
                .withPartition(first.partition())
                .withSortOrder(order)
                .setAll(table.properties())
                .setAll(IngestTables.WRITE_OVERRIDES)
                .setAll(IngestTables.filterOverrides(table, run.size()))
                .metricsConfig(MetricsConfig.forTable(table))
                .createWriterFunc(GenericParquetWriter::create)
                .overwrite()
                .build();
        try (writer)
        {
            for (Record row : run)
            {
                writer.write(row);
            }
        }
        catch (IOException | RuntimeException failure)
        {
            deleteQuietly(table, location);
            throw failure;
        }
        return writer.toDataFile();
    }

    /**
     * About how much memory a row's values take: the bytes of its binary
     * and text values, and 16 for each other value. Ciphertext dominates.
     *
     * @param row the row
     * @return the estimate, in bytes
     */
    static long rowBytes(Record row)
    {
        long bytes = 0;
        for (int index = 0; index < row.size(); index++)
        {
            Object value = row.get(index, Object.class);
            if (value instanceof ByteBuffer buffer)
            {
                bytes += buffer.remaining();
            }
            else if (value instanceof byte[] array)
            {
                bytes += array.length;
            }
            else if (value instanceof CharSequence text)
            {
                bytes += text.length();
            }
            else
            {
                bytes += 16;
            }
        }
        return bytes;
    }

    /**
     * Copies the rows of data files that a filter keeps, unchanged
     * (ciphertext included), into one new file in the first one's
     * partition, written unsorted. Nothing is committed: the caller swaps
     * the file in, or deletes it.
     *
     * @param table  the table
     * @param files  the files, all in one partition
     * @param keep   which rows to keep
     * @param prefix the start of the new file's name
     * @return the new file, null if no row was kept, and the counts
     * @throws UncheckedIOException if a file can't be read or written
     */
    public static Copied copyRows(Table table, List<DataFile> files,
            Predicate<Record> keep, String prefix)
    {
        return copyRows(table, files, prefix,
                row -> keep.test(row) ? row : null);
    }

    /**
     * Copies the rows of data files into one new file in the first one's
     * partition, written unsorted, each as a function makes it: unchanged,
     * changed, or left out. Nothing is committed: the caller swaps the file
     * in, or deletes it.
     *
     * @param table  the table
     * @param files  the files, all in one partition
     * @param prefix the start of the new file's name
     * @param change the row to write for each row read; null to leave it
     *               out
     * @return the new file, null if no row was kept, and the counts
     * @throws UncheckedIOException if a file can't be read or written
     */
    public static Copied copyRows(Table table, List<DataFile> files,
            String prefix, UnaryOperator<Record> change)
    {
        DataFile first = files.getFirst();
        String location = newLocation(table, first.partition(), prefix);
        DataWriter<Record> writer;
        try
        {
            writer = Parquet.writeData(table.io().newOutputFile(location))
                    .schema(table.schema())
                    .withSpec(table.spec())
                    .withPartition(first.partition())
                    .withSortOrder(SortOrder.unsorted())
                    .setAll(table.properties())
                    .setAll(IngestTables.WRITE_OVERRIDES)
                    .setAll(IngestTables.filterOverrides(table, files.stream()
                            .mapToLong(DataFile::recordCount).sum()))
                    .metricsConfig(MetricsConfig.forTable(table))
                    .createWriterFunc(GenericParquetWriter::create)
                    .overwrite()
                    .build();
        }
        catch (IOException failure)
        {
            throw new UncheckedIOException(failure);
        }
        long read = 0;
        long kept = 0;
        try (writer)
        {
            for (DataFile file : files)
            {
                try (CloseableIterable<Record> rows = Parquet.read(
                        table.io().newInputFile(file.location()))
                        .project(table.schema())
                        .createReaderFunc(fileSchema -> GenericParquetReaders
                                .buildReader(table.schema(), fileSchema))
                        .build())
                {
                    for (Record row : rows)
                    {
                        read++;
                        Record written = change.apply(row);
                        if (written != null)
                        {
                            writer.write(written);
                            kept++;
                        }
                    }
                }
            }
        }
        catch (IOException failure)
        {
            deleteQuietly(table, location);
            throw new UncheckedIOException(failure);
        }
        if (kept == 0)
        {
            deleteQuietly(table, location);
            return new Copied(null, read, 0);
        }
        return new Copied(writer.toDataFile(), read, kept);
    }

    /**
     * Deletes a file that was never committed, if it was written at all.
     * An unreferenced file left behind is removed by orphan cleanup.
     *
     * @param table    the table
     * @param location the file
     */
    private static void deleteQuietly(Table table, String location)
    {
        try
        {
            table.io().deleteFile(location);
        }
        catch (RuntimeException ignored)
        {
            // Not written, or not deletable now; orphan cleanup removes it.
        }
    }

    // ---- expiry ----

    /**
     * Expires snapshots older than the retention window, keeping at least
     * {@code minSnapshots}. After a retention delete, every snapshot before
     * that delete is expired too, so the deleted PHI files are removed now.
     * A file it frees that compaction replaced and {@link ReplacedFiles}
     * holds stays in storage (DESIGN.md (hk)).
     *
     * @param table       the table
     * @param now         the time now
     * @param purgeBefore expire every snapshot before this, in Unix
     *                    milliseconds, keeping only the current one; null
     *                    if retention deleted nothing
     * @return how many snapshots were expired
     */
    private int expire(Table table, Instant now, Long purgeBefore)
    {
        committer.verifyCurrent(table);
        int before = size(table.snapshots());
        long olderThan = now.minus(settings.snapshotRetention())
                .toEpochMilli();
        ExpireSnapshots expire = table.expireSnapshots();
        if (purgeBefore != null)
        {
            expire.expireOlderThan(Math.max(olderThan, purgeBefore))
                    .retainLast(1);
        }
        else
        {
            expire.expireOlderThan(olderThan)
                    .retainLast(settings.minSnapshots());
        }
        List<String> freed = new ArrayList<>();
        if (replaced != ReplacedFiles.NONE)
        {
            // Iceberg calls this for each file it frees, after its commit.
            expire.deleteWith(freed::add);
        }
        expire.commit();
        if (!freed.isEmpty())
        {
            Set<String> held = replaced.held(table.name(), freed);
            for (String location : freed)
            {
                if (!held.contains(location))
                {
                    deleteQuietly(table, location);
                }
            }
        }
        table.refresh();
        return before - size(table.snapshots());
    }

    /**
     * Counts what an iterable holds.
     *
     * @param items the iterable
     * @return how many items it holds
     */
    private static int size(Iterable<?> items)
    {
        int count = 0;
        for (Object ignored : items)
        {
            count++;
        }
        return count;
    }

    // ---- orphans ----

    /**
     * Deletes files under the table location that no snapshot or metadata
     * file references and that are older than {@code orphanMinAge}:
     * leftovers of crashed batches and abandoned compactions. Skipped if the
     * FileIO can't list.
     *
     * @param table the table
     * @param now   the time now
     * @return how many files were deleted
     */
    private int deleteOrphans(Table table, Instant now)
    {
        if (!(table.io() instanceof SupportsPrefixOperations io))
        {
            LOG.info("maintenance.orphans_skipped table={}"
                    + " reason=io_cannot_list", table.name());
            return 0;
        }
        table.refresh();
        Set<String> reachable = reachable(table);
        if (reachable.isEmpty())
        {
            return 0;
        }
        long cutoff = now.minus(settings.orphanMinAge()).toEpochMilli();
        // After a restore, no orphan is removed until an operator releases
        // them (DESIGN.md §18.7): messages may still name them, and they
        // are the work done after the restore's point.
        if (table.properties().containsKey(TableRestore.KEEP_ORPHANS))
        {
            LOG.info("maintenance.orphans_kept table={} reason=restore",
                    table.name());
            return 0;
        }
        String prefix = table.location().endsWith("/")
                ? table.location() : table.location() + "/";
        List<String> orphans = new ArrayList<>();
        int listed = 0;
        for (FileInfo file : io.listPrefix(prefix))
        {
            listed++;
            String location = qualify(prefix, file.location());
            // A path form the table doesn't use (another scheme, a bucket
            // alias) would make every file look orphaned, however small the
            // table. Refuse the whole run rather than delete anything.
            if (!location.startsWith(prefix))
            {
                LOG.error("maintenance.orphans_refused table={}"
                        + " reason=listed_path_outside_table (do listed"
                        + " paths match table paths?)", table.name());
                return 0;
            }
            if (!reachable.contains(location)
                    && file.createdAtMillis() < cutoff)
            {
                orphans.add(location);
            }
        }
        // A held replaced file is unreferenced but not an orphan: the
        // stage after may still read it (DESIGN.md (hk)).
        orphans.removeAll(replaced.held(table.name(), orphans));
        // A second line of defence: most of a table looking orphaned means
        // something is wrong, not a crash leftover.
        if (orphans.size() > 20 && orphans.size() * 2 > listed)
        {
            LOG.error("maintenance.orphans_refused table={} orphans={}"
                    + " listed={} (do listed paths match table paths?)",
                    table.name(), orphans.size(), listed);
            return 0;
        }
        for (String orphan : orphans)
        {
            io.deleteFile(orphan);
        }
        if (!orphans.isEmpty())
        {
            Telemetry.get().audit("maintenance.orphans_deleted",
                    Fields.of(Attr.TABLE, table.name())
                            .with(Attr.COUNT, orphans.size()));
        }
        return orphans.size();
    }

    /**
     * The full location of a listed file. {@code ADLSFileIO.listPrefix}
     * (Iceberg 1.12) returns paths relative to the container
     * ({@code wh/t/data/x.parquet}), unlike the S3 and GCS FileIOs and
     * unlike the table's own paths
     * ({@code abfss://fs@account.dfs.core.windows.net/wh/t/data/x.parquet}).
     * A relative path is resolved against the scheme and authority of the
     * prefix it was listed under; anything else is returned unchanged.
     *
     * @param prefix the prefix it was listed under
     * @param listed the path as listed
     * @return the full location
     */
    static String qualify(String prefix, String listed)
    {
        int scheme = prefix.indexOf("://");
        if (scheme < 0 || listed.contains("://"))
        {
            return listed;
        }
        int pathStart = prefix.indexOf('/', scheme + 3);
        String root = pathStart < 0
                ? prefix + "/" : prefix.substring(0, pathStart + 1);
        return root + (listed.startsWith("/") ? listed.substring(1) : listed);
    }

    /**
     * Every file the table's metadata references: metadata files, manifest
     * lists, statistics, manifests, and the data and delete files of every
     * snapshot.
     * <p>
     * Each snapshot's manifests are read through a copy of it
     * ({@link #detached}): Iceberg keeps a manifest list on the snapshot it
     * was read from, and the table's snapshots last as long as the table, so
     * reading them there would hold every snapshot's list at once. With a
     * week of commits that ran the landing node out of heap (docs/SANDBOX.md
     * "Checked", 2026-11-11). Only one list is held at a time, besides the
     * paths found.
     *
     * @param table the table
     * @return their locations
     * @throws UncheckedIOException if a manifest can't be read
     */
    static Set<String> reachable(Table table)
    {
        Set<String> paths = new HashSet<>(
                ReachableFileUtil.metadataFileLocations(table, true));
        paths.addAll(ReachableFileUtil.manifestListLocations(table));
        paths.addAll(ReachableFileUtil.statisticsFilesLocations(table));
        for (PartitionStatisticsFile statistics
                : table.partitionStatisticsFiles())
        {
            paths.add(statistics.path());
        }
        Set<String> manifests = new HashSet<>();
        for (Snapshot snapshot : table.snapshots())
        {
            for (ManifestFile manifest
                    : detached(snapshot).allManifests(table.io()))
            {
                if (manifests.add(manifest.path()))
                {
                    paths.add(manifest.path());
                    try
                    {
                        if (manifest.content() == ManifestContent.DATA)
                        {
                            try (CloseableIterable<String> files =
                                    ManifestFiles.readPaths(manifest,
                                            table.io(), table.specs()))
                            {
                                files.forEach(paths::add);
                            }
                        }
                        else
                        {
                            try (ManifestReader<DeleteFile> deletes =
                                    ManifestFiles.readDeleteManifest(manifest,
                                            table.io(), table.specs()))
                            {
                                deletes.forEach(delete ->
                                        paths.add(delete.location()));
                            }
                        }
                    }
                    catch (IOException failure)
                    {
                        throw new UncheckedIOException(failure);
                    }
                }
            }
        }
        return paths;
    }

    /**
     * A copy of a snapshot that shares nothing with the table's own, so the
     * manifest list it reads, and keeps, is dropped with it.
     *
     * @param snapshot the table's snapshot
     * @return the copy
     */
    static Snapshot detached(Snapshot snapshot)
    {
        return SnapshotParser.fromJson(SnapshotParser.toJson(snapshot));
    }
}
