/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.shape;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Set;

/**
 * A record's tier 0 view (DEBUG-ACCESS.md §5.1): its structure and the
 * forms and text features of its values, with no value shown but those
 * {@link Vocabulary} names.
 * <p>
 * The format is told from the record's first character, after a byte order
 * mark and white space: {@code <} is XML ({@link XmlShape}), an opening
 * brace or bracket JSON ({@link JsonShape}), and anything else text, read a
 * line at a time (path {@code /line}), which is how delimited, X12, EDIFACT and
 * HL7 v2 records are shown until each has a rule of its own.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RecordShape
{

    /** Not instantiated. */
    private RecordShape()
    {
    }

    /**
     * A record's view.
     *
     * @param content the record, which is neither kept nor changed
     * @return its view
     */
    public static ShapeReport of(byte[] content)
    {
        int start = 0;
        boolean bom = content.length >= 3 && (content[0] & 0xFF) == 0xEF
                && (content[1] & 0xFF) == 0xBB && (content[2] & 0xFF) == 0xBF;
        if (bom)
        {
            start = 3;
        }
        int first = start;
        while (first < content.length && (content[first] == ' '
                || content[first] == '\t' || content[first] == '\r'
                || content[first] == '\n'))
        {
            first++;
        }
        char lead = first < content.length ? (char) content[first] : ' ';
        ShapeReport report;
        if (lead == '<')
        {
            report = new ShapeReport("xml", content.length);
            XmlShape.read(content, report);
        }
        else if (lead == '{' || lead == '[')
        {
            report = new ShapeReport("json", content.length);
            JsonShape.read(decode(content, start, report), report);
        }
        else
        {
            report = new ShapeReport("text", content.length);
            lines(decode(content, start, report), report);
        }
        if (bom)
        {
            report.documentFeature("BOM");
        }
        return report;
    }

    /**
     * Counts a text record's lines and their forms.
     *
     * @param text   the record, decoded
     * @param report where its view is built
     */
    private static void lines(String text, ShapeReport report)
    {
        report.element("/");
        int start = 0;
        while (start < text.length())
        {
            int end = text.indexOf('\n', start);
            int next = end < 0 ? text.length() : end + 1;
            if (end < 0)
            {
                end = text.length();
            }
            String line = text.substring(start, end);
            Set<String> features = Set.of();
            if (line.endsWith("\r"))
            {
                line = line.substring(0, line.length() - 1);
                features = Set.of("crlf");
            }
            report.value("/line", null, null, line, features);
            start = next;
        }
    }

    /**
     * Decodes a record as UTF-8, noting whether it is valid: where it isn't,
     * each bad sequence becomes U+FFFD, which its value's features show.
     *
     * @param content the record
     * @param start   where its text starts, after a byte order mark
     * @param report  where a document feature is noted
     * @return the text
     */
    private static String decode(byte[] content, int start,
            ShapeReport report)
    {
        CharsetDecoder strict = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
        ByteBuffer bytes = ByteBuffer.wrap(content, start,
                content.length - start);
        try
        {
            CharBuffer text = strict.decode(bytes);
            return text.toString();
        }
        catch (CharacterCodingException invalid)
        {
            report.documentFeature("invalid-utf-8");
            return new String(content, start, content.length - start,
                    StandardCharsets.UTF_8);
        }
    }
}
