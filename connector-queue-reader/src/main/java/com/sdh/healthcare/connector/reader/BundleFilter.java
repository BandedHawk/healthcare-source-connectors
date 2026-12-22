/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.reader;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Leaves resources out of a FHIR Bundle for a reader (LOCKBOX.md L5,
 * §6.4, §6.5): the entries a restriction covers, or those a permit didn't
 * open, and every trace of them a reader could follow. Values are never
 * masked: what is left is as stored, less:
 * <ul>
 * <li>references to an entry left out, from a list or a field;</li>
 * <li>the narrative ({@code text}) of a resource or Composition section
 * that referred to one, since it may describe it; a section left with
 * nothing goes too;</li>
 * <li>a Provenance left with no target;</li>
 * <li>the Bundle's {@code signature}, which no longer holds.</li>
 * </ul>
 * A record held back whole instead: one that isn't a Bundle, one with
 * nothing left, and one carrying a document (a {@code Binary}, a
 * {@code Media}, or an attachment with data or a URL), which may hold
 * what was left out: the category can't be told (L5).
 * <p>
 * The Bundle's own confidentiality stays as stored, the highest of what it
 * held, so it may be above what is left.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class BundleFilter
{

    /** v3 ObservationValue, which has {@code REDACTED}. */
    static final String OBSERVATION_VALUE =
            "http://terminology.hl7.org/CodeSystem/v3-ObservationValue";

    /** v3 ActCode, which has the policy and refrain codes. */
    static final String ACT_CODE =
            "http://terminology.hl7.org/CodeSystem/v3-ActCode";

    /** The flag that some of a record was filtered out. */
    static final String REDACTED = "REDACTED";

    /** No redisclosure without the person's consent directive. */
    static final String NO_REDISCLOSURE = "NORDSCLCDS";

    /** Reads and writes records. */
    private static final ObjectMapper JSON = JsonMapper.builder().build();

    /** Not instantiated: this class only has static methods. */
    private BundleFilter()
    {
    }

    /**
     * Filters a record.
     *
     * @param record   the record, as stored
     * @param left     the entries to leave out, each its {@code fullUrl}
     *                 or {@code Type/id}
     * @param only     the only entries to keep, likewise; null for no such
     *                 limit
     * @param redacted whether to flag a record with something left out as
     *                 {@code REDACTED}
     * @param part2    whether it is a Part 2 record opened by consent, to
     *                 carry the policy {@code 42CFRPart2} and the refrain
     *                 {@code NORDSCLCDS}
     * @param refrain  whether it carries {@code NORDSCLCDS}, opened by an
     *                 override grant on emergency treatment (LOCKBOX.md
     *                 §6.6)
     * @return the record as the reader gets it; empty if it is to be held
     *         back whole
     */
    static Optional<Filtered> apply(byte[] record, Set<String> left,
            Set<String> only, boolean redacted, boolean part2,
            boolean refrain)
    {
        ObjectNode root;
        try
        {
            JsonNode parsed = JSON.readTree(record);
            if (parsed == null || !parsed.isObject()
                    || !"Bundle".equals(parsed.path("resourceType").asText())
                    || !parsed.path("entry").isArray())
            {
                return Optional.empty();
            }
            root = (ObjectNode) parsed;
        }
        catch (Exception unreadable)
        {
            return Optional.empty();
        }
        ArrayNode entries = (ArrayNode) root.get("entry");
        Set<String> gone = new HashSet<>();
        for (Iterator<JsonNode> it = entries.elements(); it.hasNext();)
        {
            JsonNode entry = it.next();
            List<String> keys = keys(entry);
            boolean leave = keys.stream().anyMatch(left::contains)
                    || only != null
                            && keys.stream().noneMatch(only::contains);
            if (leave)
            {
                gone.addAll(keys);
                it.remove();
            }
        }
        boolean partial = !gone.isEmpty();
        if (partial)
        {
            if (entries.isEmpty())
            {
                return Optional.empty();
            }
            for (JsonNode entry : entries)
            {
                JsonNode resource = entry.path("resource");
                if (resource.isObject())
                {
                    strip((ObjectNode) resource, gone);
                }
            }
            dropOrphanProvenance(entries);
            if (entries.isEmpty() || carriesDocument(entries))
            {
                return Optional.empty();
            }
            root.remove("signature");
        }
        if (partial && redacted)
        {
            label(root, OBSERVATION_VALUE, REDACTED);
        }
        if (part2)
        {
            label(root, ACT_CODE, Lockbox.PART2);
        }
        if (part2 || refrain)
        {
            label(root, ACT_CODE, NO_REDISCLOSURE);
        }
        try
        {
            return Optional.of(new Filtered(JSON.writeValueAsBytes(root),
                    partial));
        }
        catch (Exception unwritable)
        {
            return Optional.empty();
        }
    }

    /**
     * The names an entry is referred to by: its {@code fullUrl}, and its
     * resource's {@code Type/id}.
     *
     * @param entry the entry
     * @return the names
     */
    static List<String> keys(JsonNode entry)
    {
        List<String> keys = new ArrayList<>();
        if (entry.path("fullUrl").isTextual())
        {
            keys.add(entry.get("fullUrl").asText());
        }
        JsonNode resource = entry.path("resource");
        if (resource.path("resourceType").isTextual()
                && resource.path("id").isTextual())
        {
            keys.add(resource.get("resourceType").asText() + "/"
                    + resource.get("id").asText());
        }
        return keys;
    }

    /**
     * Takes out of a resource every reference to an entry left out, and the
     * narrative of what referred to one.
     *
     * @param resource the resource
     * @param gone     the names of the entries left out
     */
    private static void strip(ObjectNode resource, Set<String> gone)
    {
        if ("Composition".equals(resource.path("resourceType").asText())
                && resource.path("section").isArray())
        {
            sections((ArrayNode) resource.get("section"), gone);
        }
        if (stripped(resource, gone))
        {
            resource.remove("text");
        }
    }

    /**
     * Takes references to entries left out from Composition sections: a
     * section that had one loses its narrative, and a section left with
     * nothing goes.
     *
     * @param sections the sections
     * @param gone     the names of the entries left out
     */
    private static void sections(ArrayNode sections, Set<String> gone)
    {
        for (Iterator<JsonNode> it = sections.elements(); it.hasNext();)
        {
            JsonNode node = it.next();
            if (!node.isObject())
            {
                continue;
            }
            ObjectNode section = (ObjectNode) node;
            if (section.path("section").isArray())
            {
                sections((ArrayNode) section.get("section"), gone);
                if (section.get("section").isEmpty())
                {
                    section.remove("section");
                }
            }
            JsonNode inner = section.remove("section");
            boolean changed = stripped(section, gone);
            if (inner != null)
            {
                section.set("section", inner);
            }
            if (changed)
            {
                section.remove("text");
            }
            if (!section.has("entry") && !section.has("text")
                    && !section.has("section"))
            {
                it.remove();
            }
        }
    }

    /**
     * Takes every reference to an entry left out from a node's content: an
     * element of a list, or a field.
     *
     * @param node the node
     * @param gone the names of the entries left out
     * @return whether anything was taken
     */
    private static boolean stripped(JsonNode node, Set<String> gone)
    {
        boolean changed = false;
        if (node.isObject())
        {
            for (Iterator<Map.Entry<String, JsonNode>> it =
                    node.fields(); it.hasNext();)
            {
                JsonNode value = it.next().getValue();
                if (refersTo(value, gone))
                {
                    it.remove();
                    changed = true;
                }
                else
                {
                    changed |= stripped(value, gone);
                }
            }
        }
        else if (node.isArray())
        {
            for (Iterator<JsonNode> it = node.elements(); it.hasNext();)
            {
                JsonNode value = it.next();
                if (refersTo(value, gone))
                {
                    it.remove();
                    changed = true;
                }
                else
                {
                    changed |= stripped(value, gone);
                }
            }
        }
        if (changed && node.isObject())
        {
            // A list emptied is invalid FHIR: the field goes.
            for (Iterator<Map.Entry<String, JsonNode>> it =
                    node.fields(); it.hasNext();)
            {
                JsonNode value = it.next().getValue();
                if (value.isArray() && value.isEmpty())
                {
                    it.remove();
                }
            }
        }
        return changed;
    }

    /**
     * Whether a node is a Reference to an entry left out: by its
     * {@code fullUrl}, its {@code Type/id}, or an absolute URL ending in
     * it.
     *
     * @param node the node
     * @param gone the names of the entries left out
     * @return true if so
     */
    private static boolean refersTo(JsonNode node, Set<String> gone)
    {
        if (!node.isObject() || !node.path("reference").isTextual())
        {
            return false;
        }
        String reference = node.get("reference").asText();
        if (gone.contains(reference))
        {
            return true;
        }
        int slash = reference.lastIndexOf('/');
        int before = slash <= 0 ? -1 : reference.lastIndexOf('/', slash - 1);
        return before >= 0 && reference.contains("://")
                && gone.contains(reference.substring(before + 1));
    }

    /**
     * Takes out each Provenance left with no target.
     *
     * @param entries the entries
     */
    private static void dropOrphanProvenance(ArrayNode entries)
    {
        for (Iterator<JsonNode> it = entries.elements(); it.hasNext();)
        {
            JsonNode resource = it.next().path("resource");
            if ("Provenance".equals(resource.path("resourceType").asText())
                    && (!resource.path("target").isArray()
                            || resource.path("target").isEmpty()))
            {
                it.remove();
            }
        }
    }

    /**
     * Whether what is left carries a document, which may hold what was
     * left out.
     *
     * @param entries the entries left
     * @return true if one is a {@code Binary} or {@code Media}, or any has
     *         an attachment with data or a URL
     */
    private static boolean carriesDocument(ArrayNode entries)
    {
        for (JsonNode entry : entries)
        {
            JsonNode resource = entry.path("resource");
            String type = resource.path("resourceType").asText();
            if ("Binary".equals(type) || "Media".equals(type)
                    || attachment(resource))
            {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a node holds an attachment with data or a URL.
     *
     * @param node the node
     * @return true if so
     */
    private static boolean attachment(JsonNode node)
    {
        if (node.isObject())
        {
            for (Iterator<Map.Entry<String, JsonNode>> it =
                    node.fields(); it.hasNext();)
            {
                Map.Entry<String, JsonNode> field = it.next();
                if ("attachment".equals(field.getKey())
                        && holdsContent(field.getValue()))
                {
                    return true;
                }
                if (attachment(field.getValue()))
                {
                    return true;
                }
            }
        }
        else if (node.isArray())
        {
            for (JsonNode element : node)
            {
                if (attachment(element))
                {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Whether an attachment, or a list of them, has data or a URL.
     *
     * @param node the attachment or list
     * @return true if so
     */
    private static boolean holdsContent(JsonNode node)
    {
        if (node.isArray())
        {
            for (JsonNode element : node)
            {
                if (holdsContent(element))
                {
                    return true;
                }
            }
            return false;
        }
        return node.has("data") || node.has("url");
    }

    /**
     * Adds a security label to the Bundle's {@code meta}, once.
     *
     * @param root   the Bundle
     * @param system the code's system
     * @param code   the code
     */
    private static void label(ObjectNode root, String system, String code)
    {
        ObjectNode meta = root.path("meta").isObject()
                ? (ObjectNode) root.get("meta") : root.putObject("meta");
        ArrayNode security = meta.path("security").isArray()
                ? (ArrayNode) meta.get("security")
                : meta.putArray("security");
        for (JsonNode label : security)
        {
            if (system.equals(label.path("system").asText())
                    && code.equals(label.path("code").asText()))
            {
                return;
            }
        }
        security.addObject().put("system", system).put("code", code);
    }

    /**
     * A record as a reader gets it.
     *
     * @param content the record
     * @param partial whether something was left out
     */
    record Filtered(byte[] content, boolean partial)
    {
    }
}
