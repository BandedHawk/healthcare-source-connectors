/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.split.builtin;

import com.sdh.healthcare.connector.core.split.ByteScanner;
import com.sdh.healthcare.connector.core.split.RecordSplitter;
import com.sdh.healthcare.connector.core.split.ResumePoint;
import com.sdh.healthcare.connector.core.split.SeekableByteSource;
import com.sdh.healthcare.connector.core.split.SplitConfig;
import com.sdh.healthcare.connector.core.split.SplitException;
import com.sdh.healthcare.connector.core.split.SplitRecord;
import com.sdh.healthcare.connector.core.split.SplitSession;
import com.sdh.healthcare.connector.core.telemetry.ErrorCode;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * One record per CSV row (RFC 4180; design §6.2). Newlines inside
 * quoted fields are respected, and content is otherwise not interpreted.
 * <p>
 * Options: {@code csv.header} (default false) prepends the first row to
 * every record; {@code csv.delimiter} (default {@code ,}) is needed to
 * know where a quoted field may start. Blank lines (only spaces, tabs and
 * CR) are skipped, unless they hold the delimiter. A quote
 * that doesn't open a field is kept as an ordinary character.
 * <p>
 * {@code csv.columns}, with {@code csv.header}, gives the column names the
 * file must have, in order, always separated by commas (a name holding a
 * comma or a quote is quoted, as in a CSV file). A file with any other
 * header is refused whole, before a row is read
 * ({@code PARSE_CSV_COLUMNS}): a mapping reads columns by place, so it would
 * read the wrong ones and say nothing (CSV-PRIVACY.md P1). The WSTL set
 * kit's report gives the value for a set.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class CsvSplitter implements RecordSplitter
{

    /** The format's name. */
    public static final String FORMAT = "csv";

    /** The option giving the column names a file must have. */
    public static final String COLUMNS = "csv.columns";

    /**
     * Creates the splitter; the service loader calls this.
     */
    public CsvSplitter()
    {
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public String format()
    {
        return FORMAT;
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalArgumentException if the delimiter is invalid, or
     *                                  {@code csv.columns} is, or is set
     *                                  with no {@code csv.header}
     */
    @Override
    public void validate(SplitConfig config)
    {
        delimiter(config);
        columns(config);
    }

    /**
     * The columns a file must have.
     *
     * @param config the split settings
     * @return the names, in order; null if any header is taken
     * @throws IllegalArgumentException if they aren't one CSV row, or files
     *                                  are said to have no header
     */
    private static List<String> columns(SplitConfig config)
    {
        String columns = config.option(COLUMNS, null);
        if (columns == null)
        {
            return null;
        }
        if (!config.booleanOption("csv.header", false))
        {
            throw new IllegalArgumentException(COLUMNS + " needs"
                    + " csv.header=true: without a header there is nothing"
                    + " to check");
        }
        List<String> names = fields(columns, ',');
        if (names == null)
        {
            throw new IllegalArgumentException(COLUMNS + " must be the"
                    + " column names as one CSV row, separated by commas");
        }
        return names;
    }

    /**
     * Column names as {@code csv.columns} takes them.
     *
     * @param names the names, in order
     * @return them as one row, separated by commas, quoted where needed
     * @throws IllegalArgumentException if a name holds a line break, which
     *                                  the setting can't
     */
    public static String columns(List<String> names)
    {
        return names.stream().map(name ->
        {
            if (name.indexOf('\n') >= 0 || name.indexOf('\r') >= 0)
            {
                throw new IllegalArgumentException("A column's name holds a"
                        + " line break");
            }
            return name.indexOf(',') >= 0 || name.indexOf('"') >= 0
                    ? '"' + name.replace("\"", "\"\"") + '"' : name;
        }).collect(Collectors.joining(","));
    }

    /**
     * Whether a header row is the one expected: the same names, exactly, in
     * the same order.
     *
     * @param header    the row, with its line terminator
     * @param delimiter the file's delimiter
     * @param expected  the names it must have
     * @return true if it is
     */
    private static boolean matches(byte[] header, char delimiter,
            List<String> expected)
    {
        try
        {
            String row = StandardCharsets.UTF_8.newDecoder()
                    .decode(ByteBuffer.wrap(header)).toString();
            return expected.equals(fields(row.startsWith("\uFEFF")
                    ? row.substring(1) : row, delimiter));
        }
        catch (CharacterCodingException notText)
        {
            return false;
        }
    }

    /**
     * The fields of one row, by the rules the converter reads rows by.
     *
     * @param row       the row; its line terminator may be there
     * @param delimiter the field delimiter
     * @return the fields; null if it isn't one well-formed row
     */
    private static List<String> fields(String row, char delimiter)
    {
        String text = row.endsWith("\n")
                ? row.substring(0, row.length() - 1) : row;
        text = text.endsWith("\r")
                ? text.substring(0, text.length() - 1) : text;
        List<String> fields = new ArrayList<>();
        int at = 0;
        while (true)
        {
            StringBuilder field = new StringBuilder();
            if (at < text.length() && text.charAt(at) == '"')
            {
                at++;
                while (true)
                {
                    int quote = text.indexOf('"', at);
                    if (quote < 0)
                    {
                        return null;
                    }
                    field.append(text, at, quote);
                    at = quote + 1;
                    if (at >= text.length() || text.charAt(at) != '"')
                    {
                        break;
                    }
                    field.append('"');
                    at++;
                }
                if (at < text.length() && text.charAt(at) != delimiter)
                {
                    return null;
                }
            }
            else
            {
                int end = text.indexOf(delimiter, at);
                end = end < 0 ? text.length() : end;
                field.append(text, at, end);
                at = end;
                if (field.indexOf("\n") >= 0)
                {
                    return null;
                }
            }
            fields.add(field.toString());
            if (at >= text.length())
            {
                return fields;
            }
            at++;
        }
    }

    /**
     * The configured delimiter; also used by the CSV converter.
     *
     * @param config the split settings
     * @return the delimiter; {@code \t} is read as a tab
     * @throws IllegalArgumentException unless it is one ASCII character
     *                                  other than a quote or newline
     */
    public static char delimiter(SplitConfig config)
    {
        String delimiter = config.option("csv.delimiter", ",");
        if (delimiter.equals("\\t"))
        {
            delimiter = "\t";
        }
        if (delimiter.length() != 1 || delimiter.charAt(0) > 0x7f
                || delimiter.charAt(0) == '"' || delimiter.charAt(0) == '\n')
        {
            throw new IllegalArgumentException("csv.delimiter must be one"
                    + " ASCII character other than quote or newline");
        }
        return delimiter.charAt(0);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public SplitSession open(SeekableByteSource source, ResumePoint from,
            SplitConfig config)
            throws IOException, SplitException
    {
        byte delimiter = (byte) delimiter(config);
        long max = config.limits().maxRecordBytes();
        byte[] header = null;
        long start = from.offset();
        if (config.booleanOption("csv.header", false))
        {
            long[] headerRow = nextRow(new ByteScanner(source, 0,
                    Math.min(config.readBufferBytes(), 64 << 10)),
                    delimiter, max);
            if (headerRow == null)
            {
                return Optional::empty;
            }
            header = source.readFully(headerRow[0],
                    (int) (headerRow[1] - headerRow[0]));
            List<String> expected = columns(config);
            if (expected != null
                    && !matches(header, (char) delimiter, expected))
            {
                throw new SplitException(ErrorCode.PARSE_CSV_COLUMNS,
                        headerRow[0]);
            }
            start = Math.max(start, headerRow[1]);
        }
        ByteScanner scanner = new ByteScanner(source, start,
                config.readBufferBytes());
        byte[] headerBytes = header;
        return new SplitSession()
        {
            /**
             * {@inheritDoc}
             */
            @Override
            public Optional<SplitRecord> next()
                    throws IOException, SplitException
            {
                long[] row = nextRow(scanner, delimiter, max);
                if (row == null)
                {
                    return Optional.empty();
                }
                SplitRecord.SourceRange range = new SplitRecord.SourceRange(
                        row[0], row[1] - row[0]);
                List<SplitRecord.Part> parts = headerBytes == null
                        ? List.of(range)
                        : List.of(new SplitRecord.Literal(headerBytes),
                                range);
                return Optional.of(new SplitRecord(row[0], row[1] - row[0],
                        parts, ResumePoint.at(row[1])));
            }

            /**
             * {@inheritDoc}
             *
             * @return true for a header without rows
             */
            @Override
            public boolean emptyContainer()
            {
                return headerBytes != null;
            }
        };
    }

    /**
     * {@inheritDoc}
     *
     * @return 2: blank lines are skipped, and a header without rows is an
     *         empty container (STAGES.md §16)
     */
    @Override
    public int version()
    {
        return 2;
    }

    /**
     * The next row that isn't blank: a line of only spaces, tabs and CR is
     * skipped, unless it holds the delimiter (a tab, say), which makes it a
     * row of empty fields.
     *
     * @param scanner   reads the file
     * @param delimiter the field delimiter
     * @param max       the largest row allowed, in bytes
     * @return {start, end}, end being after its line terminator; null at
     *         the end
     * @throws IOException    if the file can't be read
     * @throws SplitException if a row is too large, or a quote is never
     *                        closed
     */
    static long[] nextRow(ByteScanner scanner, byte delimiter, long max)
            throws IOException, SplitException
    {
        while (true)
        {
            long start = scanner.position();
            int next = scanner.read();
            if (next < 0)
            {
                return null;
            }
            boolean inQuotes = false;
            boolean fieldStart = true;
            boolean empty = true;
            while (true)
            {
                if (inQuotes)
                {
                    if (next == '"')
                    {
                        if (scanner.peek() == '"')
                        {
                            scanner.read();
                        }
                        else
                        {
                            inQuotes = false;
                        }
                    }
                    empty = false;
                }
                else if (next == '\n')
                {
                    break;
                }
                else if (next == delimiter)
                {
                    fieldStart = true;
                    empty = false;
                }
                else
                {
                    if (next == '"' && fieldStart)
                    {
                        inQuotes = true;
                    }
                    if (next != '\r' && next != ' ' && next != '\t')
                    {
                        empty = false;
                    }
                    fieldStart = false;
                }
                if (scanner.position() - start > max)
                {
                    throw new SplitException(ErrorCode.LIMIT_RECORD_SIZE,
                            start);
                }
                next = scanner.read();
                if (next < 0)
                {
                    if (inQuotes)
                    {
                        throw new SplitException(
                                ErrorCode.PARSE_UNTERMINATED_QUOTE, start);
                    }
                    break;
                }
            }
            if (!empty)
            {
                return new long[]
                {
                    start, scanner.position()
                };
            }
        }
    }
}
