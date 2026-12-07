/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.shape;

import java.util.Set;
import java.util.regex.Pattern;

/**
 * Reads a JSON record (RFC 8259) into its tier 0 view: each member's path
 * ({@code /key}), each array item's ({@code []} after its array's), and the
 * forms of the values. Numbers are read as written, so {@code 5.10} keeps
 * its form; {@code true}, {@code false} and {@code null} are shown.
 * <p>
 * A key is shown as written when it looks like a name; one that doesn't
 * (a CSV header holding data, say) is shown by its form. A record that isn't
 * well formed gives the paths read up to where it stopped, and that place.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class JsonShape
{

    /** The deepest nesting read, as parsers limit it. */
    static final int MAX_DEPTH = 1_000;

    /** A key that looks like a name, and is shown. */
    private static final Pattern NAME = Pattern.compile(
            "[A-Za-z_$@#][A-Za-z0-9_$@#:.\\-]{0,63}");

    /** The literals, shown as written. */
    private static final Set<String> LITERALS = Set.of("true", "false",
            "null");

    /** The record, decoded. */
    private final String text;

    /** Where the view is built. */
    private final ShapeReport report;

    /** The position being read. */
    private int position;

    /** The line being read, from 1. */
    private long line = 1;

    /** Where the line being read starts. */
    private int lineStart;

    /**
     * Why a record isn't well formed, where.
     */
    private static final class Unreadable extends Exception
    {

        /** Serializable, never serialized. */
        private static final long serialVersionUID = 1L;

        /**
         * Names a place.
         *
         * @param what what was wrong, as a class of fault
         */
        Unreadable(String what)
        {
            super(what, null, false, false);
        }
    }

    /**
     * Starts reading.
     *
     * @param text   the record, decoded
     * @param report where its view is built
     */
    private JsonShape(String text, ShapeReport report)
    {
        this.text = text;
        this.report = report;
    }

    /**
     * Reads a record.
     *
     * @param text   the record, decoded
     * @param report where its view is built
     */
    static void read(String text, ShapeReport report)
    {
        JsonShape reader = new JsonShape(text, report);
        try
        {
            reader.space();
            reader.value("", null, null, 0);
            reader.space();
            if (reader.position < text.length())
            {
                throw new Unreadable("TrailingContent");
            }
        }
        catch (Unreadable unreadable)
        {
            report.parseError(new ShapeReport.ParseError(reader.line,
                    reader.position - reader.lineStart + 1L,
                    unreadable.getMessage()));
        }
    }

    /**
     * Reads a value.
     *
     * @param path   its path
     * @param parent the key of the object it is in, or its array's; null at
     *               the top
     * @param name   its key; null for an array's item or the top
     * @param depth  how deeply it is nested
     * @throws Unreadable if it isn't well formed
     */
    private void value(String path, String parent, String name, int depth)
            throws Unreadable
    {
        if (depth > MAX_DEPTH)
        {
            throw new Unreadable("TooDeep");
        }
        if (position >= text.length())
        {
            throw new Unreadable("UnexpectedEnd");
        }
        char current = text.charAt(position);
        switch (current)
        {
            // An array's items belong to the array's key.
            case '{' -> object(path, name == null ? parent : name, depth);
            case '[' -> array(path, name == null ? parent : name, depth);
            case '"' -> report.value(path, parent, name, string(), Set.of());
            default ->
            {
                String scalar = scalar();
                if (LITERALS.contains(scalar))
                {
                    report.literal(path, scalar);
                }
                else
                {
                    report.value(path, parent, name, scalar,
                            Set.of("number"));
                }
            }
        }
    }

    /**
     * Reads an object.
     *
     * @param path  its path
     * @param name  its key, which its members' parent is; null if none
     * @param depth how deeply it is nested
     * @throws Unreadable if it isn't well formed
     */
    private void object(String path, String name, int depth)
            throws Unreadable
    {
        report.element(path.isEmpty() ? "/" : path);
        position++;
        space();
        if (peek() == '}')
        {
            position++;
            return;
        }
        while (true)
        {
            space();
            if (peek() != '"')
            {
                throw new Unreadable("ExpectedKey");
            }
            String key = string();
            space();
            expect(':');
            space();
            value(path + "/" + shownKey(key), name, key, depth + 1);
            space();
            char next = peek();
            position++;
            if (next == '}')
            {
                return;
            }
            if (next != ',')
            {
                position--;
                throw new Unreadable("ExpectedCommaOrEnd");
            }
        }
    }

    /**
     * Reads an array.
     *
     * @param path  its path
     * @param name  its key, which its items' parent is; null if none
     * @param depth how deeply it is nested
     * @throws Unreadable if it isn't well formed
     */
    private void array(String path, String name, int depth)
            throws Unreadable
    {
        report.element(path.isEmpty() ? "/" : path);
        position++;
        space();
        if (peek() == ']')
        {
            position++;
            return;
        }
        while (true)
        {
            space();
            value(path + "[]", name, null, depth + 1);
            space();
            char next = peek();
            position++;
            if (next == ']')
            {
                return;
            }
            if (next != ',')
            {
                position--;
                throw new Unreadable("ExpectedCommaOrEnd");
            }
        }
    }

    /**
     * Reads a string, unescaped.
     *
     * @return the string
     * @throws Unreadable if it isn't well formed
     */
    private String string() throws Unreadable
    {
        position++;
        StringBuilder value = new StringBuilder();
        while (true)
        {
            if (position >= text.length())
            {
                throw new Unreadable("UnterminatedString");
            }
            char current = text.charAt(position++);
            if (current == '"')
            {
                return value.toString();
            }
            if (current < 0x20)
            {
                position--;
                throw new Unreadable("ControlInString");
            }
            if (current != '\\')
            {
                value.append(current);
                continue;
            }
            if (position >= text.length())
            {
                throw new Unreadable("UnterminatedString");
            }
            char escaped = text.charAt(position++);
            switch (escaped)
            {
                case '"', '\\', '/' -> value.append(escaped);
                case 'b' -> value.append('\b');
                case 'f' -> value.append('\f');
                case 'n' -> value.append('\n');
                case 'r' -> value.append('\r');
                case 't' -> value.append('\t');
                case 'u' -> value.append(unicode());
                default ->
                {
                    position--;
                    throw new Unreadable("BadEscape");
                }
            }
        }
    }

    /**
     * Reads the four hexadecimal digits of a {@code \}{@code u} escape.
     *
     * @return the character
     * @throws Unreadable if they aren't four hexadecimal digits
     */
    private char unicode() throws Unreadable
    {
        if (position + 4 > text.length())
        {
            throw new Unreadable("BadEscape");
        }
        int code = 0;
        for (int digit = 0; digit < 4; digit++)
        {
            int value = Character.digit(text.charAt(position + digit), 16);
            if (value < 0)
            {
                throw new Unreadable("BadEscape");
            }
            code = code * 16 + value;
        }
        position += 4;
        return (char) code;
    }

    /**
     * Reads a number or a literal, as written.
     *
     * @return it
     * @throws Unreadable if it is neither
     */
    private String scalar() throws Unreadable
    {
        int start = position;
        while (position < text.length()
                && "{}[],: \t\r\n\"".indexOf(text.charAt(position)) < 0)
        {
            position++;
        }
        String scalar = text.substring(start, position);
        if (LITERALS.contains(scalar)
                || scalar.matches("-?(0|[1-9][0-9]*)(\\.[0-9]+)?"
                        + "([eE][+-]?[0-9]+)?"))
        {
            return scalar;
        }
        position = start;
        throw new Unreadable("BadValue");
    }

    /**
     * A key as its path shows it.
     *
     * @param key the key
     * @return the key, if it looks like a name; else its form in angle
     *         brackets
     */
    private static String shownKey(String key)
    {
        if (NAME.matcher(key).matches())
        {
            return key;
        }
        ValueForm form = ValueForm.of(key);
        return "⟨" + (form.form() == null ? "length " + form.length()
                : form.form()) + "⟩";
    }

    /**
     * Skips white space, counting lines.
     */
    private void space()
    {
        while (position < text.length())
        {
            char current = text.charAt(position);
            if (current == '\n')
            {
                line++;
                lineStart = position + 1;
            }
            else if (current != ' ' && current != '\t' && current != '\r')
            {
                return;
            }
            position++;
        }
    }

    /**
     * The character at the position.
     *
     * @return it
     * @throws Unreadable at the end of the record
     */
    private char peek() throws Unreadable
    {
        if (position >= text.length())
        {
            throw new Unreadable("UnexpectedEnd");
        }
        return text.charAt(position);
    }

    /**
     * Reads a character that must come next.
     *
     * @param expected the character
     * @throws Unreadable if another comes
     */
    private void expect(char expected) throws Unreadable
    {
        if (peek() != expected)
        {
            throw new Unreadable("Expected" + (expected == ':' ? "Colon"
                    : "Character"));
        }
        position++;
    }
}
