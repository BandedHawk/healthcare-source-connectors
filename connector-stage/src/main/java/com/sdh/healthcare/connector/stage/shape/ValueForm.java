/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.shape;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;

/**
 * What tier 0 shows of one value (DEBUG-ACCESS.md §5.1): its form, its
 * length's bucket and its text features, never the value itself.
 * <p>
 * The form keeps what a stage's code reacts to and drops the content:
 * <ul>
 * <li>each digit is written {@code 9}, so a date keeps its precision
 * ({@code 99999999} against {@code 999999999999}); a run of more than
 * {@value #DIGITS_SHOWN} is written {@code 9{n}};</li>
 * <li>a run of letters, of any script and case, is written {@code A}, so a
 * word's length isn't shown;</li>
 * <li>a run of spaces is written as one space;</li>
 * <li>other printable characters (punctuation, symbols) are kept as
 * written, since they are where separators, comparators and units
 * show;</li>
 * <li>control and invisible characters are written by name, such as
 * {@code ⟨NBSP⟩};</li>
 * <li>an OID is written {@code oid} and a UUID {@code uuid}, as their digits
 * would say which organization issued them.</li>
 * </ul>
 * A value longer than {@value #FORM_LIMIT} characters, which is free text, has
 * no form: its features and length bucket say what matters.
 *
 * @param form     the form; null for a long value
 * @param length   the length's bucket, such as {@code 11-50}
 * @param features the text features, sorted, such as {@code markup}
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record ValueForm(String form, String length, Set<String> features)
{

    /** The longest value given a form: longer ones are free text. */
    static final int FORM_LIMIT = 64;

    /** The longest run of digits written out digit by digit. */
    static final int DIGITS_SHOWN = 12;

    /** The shortest run taken as an embedded base64 payload. */
    static final int BASE64_RUN = 64;

    /** The upper bounds of the length buckets, in characters. */
    private static final int[] BUCKETS = {0, 10, 50, 200, 1000, 10_000};

    /** An OID: digits separated by dots, as ISO/IEC 8824 writes them. */
    private static final Pattern OID = Pattern.compile(
            "[0-2](\\.(0|[1-9][0-9]*))+");

    /** A UUID, in its usual hexadecimal form. */
    private static final Pattern UUID = Pattern.compile(
            "[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}"
                    + "-[0-9A-Fa-f]{12}");

    /** Text decoded with the wrong codec: UTF-8 read as Latin-1. */
    private static final Pattern MOJIBAKE = Pattern.compile(
            "[ÂÃ][\u0080-¿]");

    /** Characters that separate fields in delimited formats. */
    private static final String DELIMITERS = ",;|~*^:\t";

    /** Characters a base64 payload is written with, apart from padding. */
    private static final String BASE64 =
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

    /** The names of control and invisible characters, by code point. */
    private static final Map<Integer, String> NAMED = Map.ofEntries(
            Map.entry(0x00, "NUL"), Map.entry(0x09, "TAB"),
            Map.entry(0x0A, "LF"), Map.entry(0x0D, "CR"),
            Map.entry(0x0B, "VT"), Map.entry(0x0C, "FF"),
            Map.entry(0x1B, "ESC"), Map.entry(0x1C, "FS"),
            Map.entry(0x1D, "GS"), Map.entry(0x1E, "RS"),
            Map.entry(0x1F, "US"), Map.entry(0x7F, "DEL"),
            Map.entry(0x85, "NEL"), Map.entry(0xA0, "NBSP"),
            Map.entry(0xAD, "SHY"), Map.entry(0x200B, "ZWSP"),
            Map.entry(0x200C, "ZWNJ"), Map.entry(0x200D, "ZWJ"),
            Map.entry(0x200E, "LRM"), Map.entry(0x200F, "RLM"),
            Map.entry(0x2028, "LSEP"), Map.entry(0x2029, "PSEP"),
            Map.entry(0x2060, "WJ"), Map.entry(0xFEFF, "BOM"),
            Map.entry(0xFFFD, "REPLACEMENT"));

    /**
     * Keeps the features unchangeable.
     *
     * @param form     the form; null for a long value
     * @param length   the length's bucket
     * @param features the text features
     */
    public ValueForm
    {
        features = Collections.unmodifiableSet(new TreeSet<>(features));
    }

    /**
     * The form of a value.
     *
     * @param value the value, as the record holds it
     * @return what tier 0 shows of it
     */
    public static ValueForm of(String value)
    {
        Set<String> features = new TreeSet<>();
        features(value, features);
        String form = value.length() > FORM_LIMIT ? null : mask(value);
        if (form == null)
        {
            // Without a form, the separators it would show are features.
            for (int position = 0; position < DELIMITERS.length();
                    position++)
            {
                char delimiter = DELIMITERS.charAt(position);
                if (delimiter != '\t' && value.indexOf(delimiter) >= 0)
                {
                    features.add("delimiter:" + delimiter);
                }
            }
        }
        return new ValueForm(form, bucket(value.length()), features);
    }

    /**
     * The bucket a length falls in.
     *
     * @param length the length, in characters or bytes
     * @return the bucket, such as {@code 0}, {@code 1-10} or
     *         {@code 10001+}
     */
    public static String bucket(long length)
    {
        long lower = 0;
        for (int bound : BUCKETS)
        {
            if (length <= bound)
            {
                return lower == bound ? String.valueOf(bound)
                        : lower + "-" + bound;
            }
            lower = bound + 1L;
        }
        return lower + "+";
    }

    /**
     * Whether a value is an OID.
     *
     * @param value the value
     * @return true if it is written as one
     */
    static boolean isOid(String value)
    {
        return OID.matcher(value).matches();
    }

    /**
     * The value's form.
     *
     * @param value a value of at most {@value #FORM_LIMIT} characters
     * @return its form
     */
    private static String mask(String value)
    {
        if (value.isEmpty())
        {
            return "";
        }
        if (isOid(value))
        {
            return "oid";
        }
        if (UUID.matcher(value).matches())
        {
            return "uuid";
        }
        StringBuilder form = new StringBuilder();
        // The length of the run of digits being read, and of letters.
        int digits = 0;
        boolean inLetters = false;
        boolean inSpaces = false;
        int position = 0;
        while (position < value.length())
        {
            int codePoint = value.codePointAt(position);
            position += Character.charCount(codePoint);
            if (Character.isDigit(codePoint))
            {
                digits++;
                inLetters = false;
                inSpaces = false;
                continue;
            }
            digits = flushDigits(form, digits);
            if (Character.isLetter(codePoint))
            {
                if (!inLetters)
                {
                    form.append('A');
                }
                inLetters = true;
                inSpaces = false;
                continue;
            }
            inLetters = false;
            String name = NAMED.get(codePoint);
            if (name != null)
            {
                form.append('⟨').append(name).append('⟩');
                inSpaces = false;
            }
            else if (codePoint == ' ')
            {
                if (!inSpaces)
                {
                    form.append(' ');
                }
                inSpaces = true;
            }
            else if (Character.isISOControl(codePoint)
                    || Character.getType(codePoint) == Character.FORMAT)
            {
                form.append(String.format("⟨U+%04X⟩", codePoint));
                inSpaces = false;
            }
            else
            {
                form.appendCodePoint(codePoint);
                inSpaces = false;
            }
        }
        flushDigits(form, digits);
        return form.toString();
    }

    /**
     * Writes a run of digits to a form.
     *
     * @param form   the form so far
     * @param digits how many digits the run has; none writes nothing
     * @return zero, the length of the next run so far
     */
    private static int flushDigits(StringBuilder form, int digits)
    {
        if (digits > DIGITS_SHOWN)
        {
            form.append("9{").append(digits).append('}');
        }
        else
        {
            form.append("9".repeat(digits));
        }
        return 0;
    }

    /**
     * Notes a value's text features.
     *
     * @param value    the value
     * @param features where they are noted
     */
    private static void features(String value, Set<String> features)
    {
        if (!value.isEmpty() && value.isBlank())
        {
            features.add("blank");
        }
        else if (!value.isEmpty())
        {
            if (Character.isWhitespace(value.codePointAt(0)))
            {
                features.add("leading-space");
            }
            if (Character.isWhitespace(
                    value.codePointBefore(value.length())))
            {
                features.add("trailing-space");
            }
        }
        Character.UnicodeScript firstScript = null;
        boolean openTag = false;
        int position = 0;
        while (position < value.length())
        {
            int codePoint = value.codePointAt(position);
            position += Character.charCount(codePoint);
            String name = NAMED.get(codePoint);
            if (name != null)
            {
                features.add(name);
            }
            else if (Character.isISOControl(codePoint)
                    || Character.getType(codePoint) == Character.FORMAT)
            {
                features.add("control");
            }
            if (codePoint > 0x7F)
            {
                features.add("non-ascii");
            }
            if (Character.isLetter(codePoint))
            {
                Character.UnicodeScript script =
                        Character.UnicodeScript.of(codePoint);
                if (firstScript == null)
                {
                    firstScript = script;
                }
                else if (script != firstScript)
                {
                    features.add("mixed-scripts");
                }
            }
            if (codePoint == '<' && position < value.length())
            {
                int next = value.charAt(position);
                openTag |= Character.isLetter(next) || next == '/'
                        || next == '!' || next == '?';
            }
            else if (codePoint == '>' && openTag)
            {
                features.add("markup");
            }
        }
        if (MOJIBAKE.matcher(value).find())
        {
            features.add("mojibake");
        }
        String trimmed = value.strip();
        if (trimmed.length() >= 2
                && (trimmed.startsWith("{") && trimmed.endsWith("}")
                        || trimmed.startsWith("[") && trimmed.endsWith("]")))
        {
            features.add("json-like");
        }
        if (base64Run(value))
        {
            features.add("base64");
        }
    }

    /**
     * Whether a value holds a long run of base64, line breaks allowed: an
     * embedded payload, such as an attachment.
     *
     * @param value the value
     * @return true if it holds a run of at least {@value #BASE64_RUN}
     */
    private static boolean base64Run(String value)
    {
        int run = 0;
        for (int position = 0; position < value.length(); position++)
        {
            char current = value.charAt(position);
            if (BASE64.indexOf(current) >= 0 || current == '=')
            {
                if (++run >= BASE64_RUN)
                {
                    return true;
                }
            }
            else if (current != '\n' && current != '\r')
            {
                run = 0;
            }
        }
        return false;
    }
}
