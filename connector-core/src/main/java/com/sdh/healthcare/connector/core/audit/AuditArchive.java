/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.audit;

import com.nimbusds.jose.util.JSONObjectUtils;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.text.ParseException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SupportsPrefixOperations;

/**
 * The audit journal's copy outside the database (DESIGN.md §12.3, revision
 * (jc)): each chain's entries and seals, as they are written, in an object
 * store the buyer chooses from those the stages support (S3 and
 * S3-compatible stores such as SeaweedFS, Google Cloud Storage, Azure
 * Data Lake Storage), through the same Iceberg file IO as the stages'
 * tables. The store keeps them unchangeable: S3 Object Lock, a locked GCS
 * retention policy, an Azure immutability policy. The archive only ever
 * writes new objects; it never overwrites or deletes one.
 * <p>
 * Laid out under {@code <location>/<scope>/}, the scope being the
 * journal's schema:
 * <ul>
 * <li>{@code <day>/<chain>/<from>-<to>.jsonl.gz}: a segment, entries
 * {@code from} to {@code to} of one chain, the day being that of its
 * first entry (UTC). A header line names the chain, then one line an
 * entry, with its seal if it has one;</li>
 * <li>{@code prunes/<before>.json}: a prune of the journal, so a chain
 * pruned is told apart from one deleted.</li>
 * </ul>
 * Nothing in it is PHI: the journal holds none.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AuditArchive implements AutoCloseable
{

    /** The file IO a location's scheme chooses, if none is set. */
    private static final String RESOLVING_FILE_IO =
            "org.apache.iceberg.io.ResolvingFileIO";

    /** A segment's name. */
    private static final Pattern SEGMENT = Pattern.compile(
            ".*/(\\d{4}-\\d{2}-\\d{2})/([0-9a-f-]{36})/(\\d{20})-(\\d{20})"
            + "\\.jsonl\\.gz");

    /** A prune's name. */
    private static final Pattern PRUNE = Pattern.compile(
            ".*/prunes/(\\d{20})\\.json");

    /** The directory of prunes. */
    private static final String PRUNES = "prunes";

    /** The store. */
    private final FileIO io;

    /** Whether the archive opened the store, and so closes it. */
    private final boolean owned;

    /** The scope's directory, without a trailing slash. */
    private final String root;

    /**
     * An archive in a store already open.
     *
     * @param io       the store
     * @param location the archive's location, such as
     *                 {@code s3://audit-bucket/pipeline-a}
     * @param scope    whose journal: its schema
     */
    public AuditArchive(FileIO io, String location, String scope)
    {
        this(io, false, location, scope);
    }

    /**
     * An archive.
     *
     * @param io       the store
     * @param owned    whether closing the archive closes the store
     * @param location the archive's location
     * @param scope    whose journal
     */
    private AuditArchive(FileIO io, boolean owned, String location,
            String scope)
    {
        this.io = Objects.requireNonNull(io, "io");
        this.owned = owned;
        if (location == null || location.isBlank())
        {
            throw new IllegalArgumentException("The audit archive needs a"
                    + " location");
        }
        if (scope == null || !scope.matches("[a-z_][a-z0-9_]*"))
        {
            throw new IllegalArgumentException("Invalid audit archive scope");
        }
        this.root = strip(location) + "/" + scope;
    }

    /**
     * Opens an archive with a file IO of its own.
     *
     * @param location   the archive's location
     * @param properties the file IO's settings, as a catalog's
     *                   ({@code io-impl}, {@code client.region}, ...); the
     *                   location's scheme chooses the IO if
     *                   {@code io-impl} isn't set
     * @param scope      whose journal: its schema
     * @return the archive, to close
     */
    public static AuditArchive open(String location,
            Map<String, String> properties, String scope)
    {
        Map<String, String> settings = properties == null ? Map.of()
                : Map.copyOf(properties);
        FileIO io = CatalogUtil.loadFileIO(settings.getOrDefault(
                CatalogProperties.FILE_IO_IMPL, RESOLVING_FILE_IO), settings,
                null);
        try
        {
            return new AuditArchive(io, true, location, scope);
        }
        catch (RuntimeException failure)
        {
            io.close();
            throw failure;
        }
    }

    /**
     * The store, as for checking that it keeps what is written.
     *
     * @return it
     */
    public FileIO io()
    {
        return io;
    }

    /**
     * Where the scope's objects are.
     *
     * @return its directory
     */
    public String root()
    {
        return root;
    }

    /**
     * A chain, as its segments' header names it.
     *
     * @param chainId   the chain
     * @param source    what it is of
     * @param pod       the pod that wrote it
     * @param startedAt when it started
     * @param closedAt  when it closed, if it had when written; null if not
     */
    public record Chain(UUID chainId, String source, String pod,
            Instant startedAt, Instant closedAt)
    {

        /**
         * Checks the parts.
         */
        public Chain
        {
            Objects.requireNonNull(chainId, "chainId");
            Objects.requireNonNull(source, "source");
            Objects.requireNonNull(pod, "pod");
            Objects.requireNonNull(startedAt, "startedAt");
        }
    }

    /**
     * An entry as archived.
     *
     * @param entry the entry, with its hash
     * @param seal  its seal; null if it had none
     */
    public record Archived(AuditEntry entry, String seal)
    {
    }

    /**
     * A segment written.
     *
     * @param location where
     * @param from     its first entry's number
     * @param to       its last
     */
    public record Written(String location, long from, long to)
    {
    }

    /**
     * Writes a run of a chain's entries, as a new object.
     *
     * @param chain   the chain
     * @param entries its entries, in order, with no gap
     * @param seals   their seals, by entry number
     * @return what was written
     * @throws IllegalArgumentException if there are no entries, or they
     *                                  aren't one run of the chain
     * @throws UncheckedIOException     if the store can't be written
     */
    public Written write(Chain chain, List<AuditEntry> entries,
            Map<Long, String> seals)
    {
        if (entries.isEmpty())
        {
            throw new IllegalArgumentException("A segment needs entries");
        }
        long from = entries.getFirst().seq();
        long to = entries.getLast().seq();
        if (to - from + 1 != entries.size())
        {
            throw new IllegalArgumentException("A segment's entries must be"
                    + " one run");
        }
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (OutputStream gzip = new GZIPOutputStream(bytes))
        {
            line(gzip, header(chain, from, to));
            for (AuditEntry entry : entries)
            {
                if (!entry.chainId().equals(chain.chainId()))
                {
                    throw new IllegalArgumentException("A segment's entries"
                            + " must be of its chain");
                }
                line(gzip, entry(entry, seals.get(entry.seq())));
            }
        }
        catch (IOException failed)
        {
            throw new UncheckedIOException(failed);
        }
        String location = root + "/" + day(entries.getFirst().at()) + "/"
                + chain.chainId() + "/" + number(from) + "-" + number(to)
                + ".jsonl.gz";
        put(location, bytes.toByteArray());
        return new Written(location, from, to);
    }

    /**
     * Notes a prune of the journal, before it is made.
     *
     * @param before the time the chains pruned were last written before
     * @param at     when it is made
     * @return where it was noted
     */
    public String writePrune(Instant before, Instant at)
    {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("before", before.toString());
        body.put("at", at.toString());
        String location = root + "/" + PRUNES + "/"
                + number(before.toEpochMilli()) + ".json";
        put(location, JSONObjectUtils.toJSONString(body)
                .getBytes(StandardCharsets.UTF_8));
        return location;
    }

    /**
     * The latest time the journal was pruned before.
     *
     * @return it; empty if it never was
     */
    public Optional<Instant> prunedBefore()
    {
        Instant latest = null;
        for (FileInfo file : list(root + "/" + PRUNES + "/"))
        {
            Matcher name = PRUNE.matcher(file.location());
            if (name.matches())
            {
                Instant before = Instant.ofEpochMilli(
                        Long.parseLong(name.group(1)));
                if (latest == null || before.isAfter(latest))
                {
                    latest = before;
                }
            }
        }
        return Optional.ofNullable(latest);
    }

    /**
     * The chains with a segment starting on any day of a span.
     *
     * @param from the first day
     * @param to   the last day, inclusive
     * @return their IDs
     */
    public Set<UUID> chains(LocalDate from, LocalDate to)
    {
        Set<UUID> found = new HashSet<>();
        for (LocalDate day = from; !day.isAfter(to); day = day.plusDays(1))
        {
            for (FileInfo file : list(root + "/" + day + "/"))
            {
                Matcher name = SEGMENT.matcher(file.location());
                if (name.matches())
                {
                    found.add(UUID.fromString(name.group(2)));
                }
            }
        }
        return found;
    }

    /**
     * Opens a chain's archived entries, to read in order, from the
     * segments starting on the days of a span: the days it wrote. Where
     * segments overlap (one written again, longer, after a failure to note
     * it), each entry is read once. Streamed: a chain may hold millions.
     *
     * @param chainId the chain
     * @param from    the first day
     * @param to      the last day, inclusive
     * @return its reader; empty if it has no segment in the span
     */
    public Optional<Reader> read(UUID chainId, LocalDate from, LocalDate to)
    {
        List<Segment> segments = new ArrayList<>();
        for (LocalDate day = from; !day.isAfter(to); day = day.plusDays(1))
        {
            for (FileInfo file : list(root + "/" + day + "/" + chainId + "/"))
            {
                Matcher name = SEGMENT.matcher(file.location());
                if (name.matches())
                {
                    segments.add(new Segment(file.location(),
                            Long.parseLong(name.group(3)),
                            Long.parseLong(name.group(4))));
                }
            }
        }
        if (segments.isEmpty())
        {
            return Optional.empty();
        }
        segments.sort(Comparator.comparingLong(Segment::from)
                .thenComparing(Comparator.comparingLong(Segment::to)
                        .reversed()));
        return Optional.of(new Reader(chainId, segments));
    }

    /**
     * A chain's archived entries, read in order, each once.
     */
    public final class Reader implements Iterator<Archived>, AutoCloseable
    {

        /** The chain. */
        private final UUID chainId;

        /** Its segments, by first entry, the longest first. */
        private final List<Segment> segments;

        /** The next segment to open. */
        private int next;

        /** The segment open; null if none. */
        private BufferedReader lines;

        /** The header of the segment read last; null before the first. */
        private Chain chain;

        /** The entry read ahead; null if none. */
        private Archived ahead;

        /** The last entry's number given. */
        private long last;

        /**
         * Reads segments.
         *
         * @param chainId the chain
         * @param segments its segments, in order
         */
        private Reader(UUID chainId, List<Segment> segments)
        {
            this.chainId = chainId;
            this.segments = segments;
        }

        /**
         * The chain, as the first segment's header names it.
         *
         * @return it
         * @throws IllegalStateException if no segment can be read
         */
        public Chain chain()
        {
            if (chain == null)
            {
                hasNext();
            }
            if (chain == null)
            {
                throw new IllegalStateException("No audit segment of chain "
                        + chainId + " can be read");
            }
            return chain;
        }

        /**
         * The last entry's number given.
         *
         * @return it; 0 before the first
         */
        public long lastSeq()
        {
            return last;
        }

        @Override
        public boolean hasNext()
        {
            while (ahead == null)
            {
                Archived read = readLine();
                if (read == null)
                {
                    if (!openNext())
                    {
                        return false;
                    }
                }
                else if (read.entry().seq() > last)
                {
                    ahead = read;
                }
            }
            return true;
        }

        @Override
        public Archived next()
        {
            if (!hasNext())
            {
                throw new NoSuchElementException();
            }
            Archived given = ahead;
            ahead = null;
            last = given.entry().seq();
            return given;
        }

        @Override
        public void close()
        {
            closeLines();
        }

        /**
         * Opens the next segment that holds entries past the last given.
         *
         * @return whether one was opened
         */
        private boolean openNext()
        {
            closeLines();
            while (next < segments.size())
            {
                Segment segment = segments.get(next++);
                if (segment.to() <= last)
                {
                    continue;
                }
                try
                {
                    lines = new BufferedReader(new InputStreamReader(
                            new GZIPInputStream(io.newInputFile(
                                    segment.location()).newStream()),
                            StandardCharsets.UTF_8));
                    String first = lines.readLine();
                    if (first == null)
                    {
                        throw new IllegalStateException("An empty audit"
                                + " segment: " + segment.location());
                    }
                    Chain read = header(JSONObjectUtils.parse(first));
                    if (!read.chainId().equals(chainId))
                    {
                        throw new IllegalStateException("An audit segment"
                                + " of another chain: " + segment.location());
                    }
                    chain = read;
                    return true;
                }
                catch (IOException | ParseException unreadable)
                {
                    closeLines();
                    throw new IllegalStateException("An audit segment can't"
                            + " be read: " + segment.location(), unreadable);
                }
            }
            return false;
        }

        /**
         * Reads the open segment's next entry.
         *
         * @return it; null at its end, or with none open
         */
        private Archived readLine()
        {
            if (lines == null)
            {
                return null;
            }
            try
            {
                String line = lines.readLine();
                return line == null ? null
                        : archived(chainId, JSONObjectUtils.parse(line));
            }
            catch (IOException | ParseException unreadable)
            {
                throw new IllegalStateException("An audit segment of chain "
                        + chainId + " can't be read", unreadable);
            }
        }

        /** Closes the open segment, if any. */
        private void closeLines()
        {
            if (lines != null)
            {
                try
                {
                    lines.close();
                }
                catch (IOException ignored)
                {
                    // read only: nothing is lost
                }
                lines = null;
            }
        }
    }

    /**
     * Streams the archived entries of a span whose attributes match, chain
     * by chain: what the archive holds about some items or records once
     * the journal has been pruned of them. Reads every segment starting on
     * the span's days, so a span is kept short.
     *
     * @param from    the span's start
     * @param to      its end, exclusive
     * @param matches which entries to give
     * @param action  given each chain's header and each entry that matches
     * @return how many were given
     */
    public long scan(Instant from, Instant to,
            Predicate<AuditEntry> matches,
            BiConsumer<Chain, AuditEntry> action)
    {
        LocalDate first = dayOf(from);
        LocalDate last = dayOf(to);
        long count = 0;
        for (UUID chainId : chains(first, last))
        {
            try (Reader reader = read(chainId, first, last).orElse(null))
            {
                if (reader == null)
                {
                    continue;
                }
                while (reader.hasNext())
                {
                    AuditEntry entry = reader.next().entry();
                    if (!entry.at().isBefore(from) && entry.at().isBefore(to)
                            && matches.test(entry))
                    {
                        action.accept(reader.chain(), entry);
                        count++;
                    }
                }
            }
        }
        return count;
    }

    /**
     * The day an entry's segment is filed under.
     *
     * @param at the entry's time
     * @return its UTC day
     */
    public static LocalDate dayOf(Instant at)
    {
        return LocalDate.ofInstant(at, ZoneOffset.UTC);
    }

    @Override
    public void close()
    {
        if (owned)
        {
            io.close();
        }
    }

    /**
     * A segment found.
     *
     * @param location where
     * @param from     its first entry
     * @param to       its last
     */
    private record Segment(String location, long from, long to)
    {
    }

    /**
     * Reads a segment's header line.
     *
     * @param header its fields
     * @return the chain it names
     */
    private static Chain header(Map<String, Object> header)
    {
        return new Chain(UUID.fromString(text(header, "chain")),
                text(header, "source"), text(header, "pod"),
                Instant.parse(text(header, "startedAt")),
                header.get("closedAt") == null ? null
                        : Instant.parse(text(header, "closedAt")));
    }

    /**
     * Reads an entry's line.
     *
     * @param chainId its chain
     * @param row     its fields
     * @return the entry
     * @throws ParseException if its attributes aren't an object
     */
    private static Archived archived(UUID chainId, Map<String, Object> row)
            throws ParseException
    {
        SortedMap<String, String> attributes = new TreeMap<>();
        Map<String, Object> raw = JSONObjectUtils.getJSONObject(row,
                "attributes");
        if (raw != null)
        {
            raw.forEach((key, value) -> attributes.put(key,
                    String.valueOf(value)));
        }
        return new Archived(new AuditEntry(chainId,
                ((Number) row.get("seq")).longValue(),
                Instant.parse(text(row, "at")), text(row, "name"),
                text(row, "severity"), attributes,
                HexFormat.of().parseHex(text(row, "hash"))),
                row.get("seal") == null ? null : text(row, "seal"));
    }

    /**
     * A segment's header line.
     *
     * @param chain the chain
     * @param from  its first entry
     * @param to    its last
     * @return the line's fields
     */
    private static Map<String, Object> header(Chain chain, long from, long to)
    {
        Map<String, Object> header = new LinkedHashMap<>();
        header.put("chain", chain.chainId().toString());
        header.put("source", chain.source());
        header.put("pod", chain.pod());
        header.put("startedAt", chain.startedAt().toString());
        if (chain.closedAt() != null)
        {
            header.put("closedAt", chain.closedAt().toString());
        }
        header.put("from", from);
        header.put("to", to);
        return header;
    }

    /**
     * An entry's line.
     *
     * @param entry the entry
     * @param seal  its seal; null if none
     * @return the line's fields
     */
    private static Map<String, Object> entry(AuditEntry entry, String seal)
    {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("seq", entry.seq());
        row.put("at", entry.at().toString());
        row.put("name", entry.name());
        row.put("severity", entry.severity());
        row.put("attributes", new LinkedHashMap<>(entry.attributes()));
        row.put("hash", HexFormat.of().formatHex(entry.hash()));
        if (seal != null)
        {
            row.put("seal", seal);
        }
        return row;
    }

    /**
     * Writes a line of JSON.
     *
     * @param out    where to
     * @param fields the line's fields
     * @throws IOException if it can't be written
     */
    private static void line(OutputStream out, Map<String, Object> fields)
            throws IOException
    {
        out.write(JSONObjectUtils.toJSONString(fields)
                .getBytes(StandardCharsets.UTF_8));
        out.write('\n');
    }

    /**
     * Writes an object of the scope's own under its directory, such as a
     * closed accounting period's signed report, and reads nothing back.
     *
     * @param name  its name under the scope's directory: letters, digits,
     *              {@code -_.:} and {@code /} between parts
     * @param bytes what it holds
     * @return where it was written
     * @throws IllegalArgumentException if the name isn't one
     * @throws UncheckedIOException     if it can't be written
     */
    public String writeObject(String name, byte[] bytes)
    {
        if (name == null || name.contains("..")
                || !name.matches("[A-Za-z0-9_.:-]+(/[A-Za-z0-9_.:-]+)*"))
        {
            throw new IllegalArgumentException("Invalid object name");
        }
        String location = root + "/" + name;
        put(location, bytes);
        return location;
    }

    /**
     * Reads an object of the scope's own.
     *
     * @param name its name under the scope's directory
     * @return what it holds; empty if there is none
     * @throws UncheckedIOException if it can't be read
     */
    public Optional<byte[]> readObject(String name)
    {
        InputFile file = io.newInputFile(root + "/" + name);
        if (!file.exists())
        {
            return Optional.empty();
        }
        try (InputStream in = file.newStream())
        {
            return Optional.of(in.readAllBytes());
        }
        catch (IOException failed)
        {
            throw new UncheckedIOException(failed);
        }
    }

    /**
     * Writes a new object. One already there is never overwritten: the
     * store's lock would keep the first anyway, and a second copy of the
     * same name holds the same run, or a longer one, which reading prefers.
     *
     * @param location where
     * @param bytes    what
     * @throws UncheckedIOException if it can't be written
     */
    private void put(String location, byte[] bytes)
    {
        OutputFile file = io.newOutputFile(location);
        try (PositionOutputStream out = file.createOrOverwrite())
        {
            out.write(bytes);
        }
        catch (IOException failed)
        {
            throw new UncheckedIOException(failed);
        }
    }

    /**
     * Lists a directory.
     *
     * @param prefix the directory, with its trailing slash
     * @return what is in it, at any depth
     * @throws UnsupportedOperationException if the store can't list
     */
    private Iterable<FileInfo> list(String prefix)
    {
        if (!(io instanceof SupportsPrefixOperations listing))
        {
            throw new UnsupportedOperationException("The audit archive's"
                    + " store can't list objects");
        }
        return listing.listPrefix(prefix);
    }

    /**
     * A string field.
     *
     * @param fields the object
     * @param name   the field
     * @return its value
     * @throws IllegalStateException if it is missing
     */
    private static String text(Map<String, Object> fields, String name)
    {
        Object value = fields.get(name);
        if (value == null)
        {
            throw new IllegalStateException("Missing " + name);
        }
        return value.toString();
    }

    /**
     * A day's name.
     *
     * @param at a time
     * @return its UTC day, as {@code yyyy-mm-dd}
     */
    private static String day(Instant at)
    {
        return dayOf(at).toString();
    }

    /**
     * A number, zero-padded so names sort in order.
     *
     * @param value the number
     * @return 20 digits
     */
    private static String number(long value)
    {
        return String.format("%020d", value);
    }

    /**
     * A location without a trailing slash.
     *
     * @param location the location
     * @return it
     */
    private static String strip(String location)
    {
        String stripped = location.strip();
        while (stripped.endsWith("/"))
        {
            stripped = stripped.substring(0, stripped.length() - 1);
        }
        return stripped;
    }
}
