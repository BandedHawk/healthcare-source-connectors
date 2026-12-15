/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import com.nimbusds.jose.util.JSONObjectUtils;
import java.nio.charset.StandardCharsets;
import java.text.ParseException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * A producer's manifest of a batch of files or objects, read from
 * {@code <anything>.sdh-manifest} beside them (docs/PIPELINE-ACCOUNTING.md
 * §14; its JSON Schema is docs/schemas/sdh-manifest.schema.json):
 *
 * <pre>{@code
 * {"batchId": "2026-12-15-run-7",
 *  "files": [{"name": "a.xml", "size": 1024,
 *             "sha256": "<64 hex digits>", "documents": 1}]}
 * }</pre>
 *
 * <p>Each file's name is relative to the manifest's own folder; only
 * {@code name} is needed. The names are PHI as paths may be: they are only
 * ever hashed, never kept or logged, and an error never quotes one.
 *
 * @param batchId the producer's batch ID
 * @param files   the files it names
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record Manifest(String batchId, List<File> files)
{
    /** What a manifest's name ends with. */
    public static final String SUFFIX = ".sdh-manifest";

    /** The largest manifest read, in bytes. */
    public static final int MAX_BYTES = 16 * 1024 * 1024;

    /** The most files a manifest may name. */
    public static final int MAX_FILES = 100_000;

    /** A SHA-256 in hex. */
    private static final Pattern SHA256 = Pattern.compile("[0-9a-fA-F]{64}");

    /**
     * A file a manifest names.
     *
     * @param name      its name, relative to the manifest's folder
     * @param size      its size, in bytes; -1 if not declared
     * @param sha256    its SHA-256, in lower-case hex; null if not declared
     * @param documents its documents; null if not declared
     */
    public record File(String name, long size, String sha256, Long documents)
    {
    }

    /**
     * Checks the manifest.
     *
     * @param batchId the batch ID
     * @param files   the files
     */
    public Manifest
    {
        AccountingDeclared.checkBatch(batchId);
        files = List.copyOf(files);
    }

    /**
     * Whether a reference names a manifest.
     *
     * @param reference a file's path or object key
     * @return true if it ends with {@value #SUFFIX}
     */
    public static boolean names(String reference)
    {
        return reference.endsWith(SUFFIX);
    }

    /**
     * The reference of a file a manifest names: its name, in the manifest's
     * folder.
     *
     * @param manifest the manifest's reference
     * @param name     the file's name
     * @return the file's reference
     */
    public static String reference(String manifest, String name)
    {
        int slash = Math.max(manifest.lastIndexOf('/'),
                manifest.lastIndexOf('\\'));
        return slash < 0 ? name : manifest.substring(0, slash + 1) + name;
    }

    /**
     * Reads a manifest.
     *
     * @param content its bytes, in UTF-8
     * @return the manifest
     * @throws IllegalArgumentException if it isn't a valid manifest; the
     *                                  message quotes none of it
     */
    public static Manifest parse(byte[] content)
    {
        if (content.length > MAX_BYTES)
        {
            throw new IllegalArgumentException("A manifest may be at most "
                    + MAX_BYTES + " bytes");
        }
        Map<String, Object> json;
        try
        {
            json = JSONObjectUtils.parse(new String(content,
                    StandardCharsets.UTF_8));
        }
        catch (ParseException failure)
        {
            throw new IllegalArgumentException("A manifest must be a JSON"
                    + " object");
        }
        if (!(json.get("batchId") instanceof String batchId))
        {
            throw new IllegalArgumentException("A manifest needs a batchId");
        }
        if (!(json.get("files") instanceof List<?> listed)
                || listed.size() > MAX_FILES)
        {
            throw new IllegalArgumentException("A manifest needs files, at"
                    + " most " + MAX_FILES);
        }
        List<File> files = new ArrayList<>();
        Set<String> names = new HashSet<>();
        int index = 0;
        for (Object each : listed)
        {
            files.add(file(each, index, names));
            index++;
        }
        return new Manifest(batchId, files);
    }

    /**
     * Reads one file of a manifest.
     *
     * @param each  the file's JSON
     * @param index its place, for messages
     * @param names the names read so far
     * @return the file
     * @throws IllegalArgumentException if it isn't valid
     */
    private static File file(Object each, int index, Set<String> names)
    {
        String where = "files[" + index + "]";
        if (!(each instanceof Map<?, ?> file)
                || !(file.get("name") instanceof String name)
                || name.isEmpty() || name.startsWith("/")
                || name.startsWith("\\") || name.contains("..")
                || name.endsWith(SUFFIX))
        {
            throw new IllegalArgumentException(where + " needs a name"
                    + " within the manifest's folder");
        }
        if (!names.add(name))
        {
            throw new IllegalArgumentException(where + " names a file"
                    + " named before");
        }
        long size = whole(file.get("size"), where + ".size");
        long documents = whole(file.get("documents"), where + ".documents");
        Object digest = file.get("sha256");
        if (digest != null && !(digest instanceof String text
                && SHA256.matcher(text).matches()))
        {
            throw new IllegalArgumentException(where + ".sha256 must be 64"
                    + " hex digits");
        }
        return new File(name, size,
                digest == null ? null : HexFormat.of().formatHex(
                        HexFormat.of().parseHex((String) digest)),
                documents < 0 ? null : documents);
    }

    /**
     * A whole number of a manifest, if it is there.
     *
     * @param value the value
     * @param where where it is, for messages
     * @return it; -1 if it isn't there
     * @throws IllegalArgumentException if it isn't a whole number from 0
     */
    private static long whole(Object value, String where)
    {
        if (value == null)
        {
            return -1;
        }
        if (value instanceof Number number && number.doubleValue() >= 0
                && number.doubleValue() == Math.rint(number.doubleValue()))
        {
            return number.longValue();
        }
        throw new IllegalArgumentException(where + " must be a whole number"
                + " from 0");
    }
}
