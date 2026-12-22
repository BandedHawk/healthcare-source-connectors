/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.labels;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.core.StreamWriteFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.cfg.JsonNodeFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.function.Predicate;

/**
 * The floor of configured security labels on a record's FHIR output
 * (DS4P-TAGGING.md §5.3), applied after the mapping and outside it, so no
 * set can skip or change it. The rules live here once, for every stage
 * that labels.
 *
 * <p>On every resource of the output (each entry's resource of a Bundle,
 * or a lone resource): its confidentiality in {@code meta.security} is
 * raised to the floor's, or added where there is none, and the floor's
 * sensitivity, policy and handling codes not already there are added. A
 * sender's label is never removed or lowered, so the mapping's labelling
 * down stops at the floor (T2). The Bundle and the Composition then take
 * the high-water confidentiality of the resources; sensitivity codes never
 * go on the Bundle (HL7's FHIR DS4P guide). Codes are added with their
 * system and no display.
 *
 * <p>Before the floor, a {@link LabelSource} (none by default) may add
 * labels it infers, by the same rule.
 *
 * <p>Safe to use from several threads at once.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class SecurityLabels
{

    /** No floor and no source: nothing is changed. */
    public static final SecurityLabels NONE =
            new SecurityLabels(Labels.NONE, null);

    /**
     * Reads and writes JSON with every number as it came: decimals exact,
     * trailing zeros kept, as FHIR's decimals need.
     */
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .disable(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES)
            .enable(StreamWriteFeature.WRITE_BIGDECIMAL_AS_PLAIN)
            .build();

    /** A FHIR resource's type. */
    private static final String RESOURCE_TYPE = "resourceType";

    /** The labels every resource gets at least. */
    private final Labels floor;

    /**
     * The intake's facilities told by organization that have labels, which
     * add to the floor for a record from one (§5.2).
     */
    private final List<Facility> facilities;

    /** Where the set's output says the facility is; null for nowhere. */
    private final FacilityRule rule;

    /**
     * The intake's facilities told by landing prefix, by digest: a record
     * names its own on its message ({@link #apply(byte[], String)}).
     */
    private final StageLabels stage;

    /** Adds inferred labels before the floor; null for none. */
    private final LabelSource source;

    /**
     * Creates the floor, with no facilities.
     *
     * @param floor  the labels every resource gets at least; their
     *               declaration and reason aren't put on a record
     * @param source adds inferred labels before the floor; null for none
     */
    public SecurityLabels(Labels floor, LabelSource source)
    {
        this(floor, List.of(), null, StageLabels.NONE, source);
    }

    /**
     * Creates the floor.
     *
     * @param floor      the labels every resource gets at least
     * @param facilities the facilities told by organization with labels
     * @param rule       where the output says the facility is; null for
     *                   nowhere
     * @param stage      the intake's facilities told by prefix
     * @param source     adds inferred labels before the floor; null for
     *                   none
     */
    private SecurityLabels(Labels floor, List<Facility> facilities,
            FacilityRule rule, StageLabels stage, LabelSource source)
    {
        this.floor = Objects.requireNonNull(floor, "floor");
        this.facilities = List.copyOf(facilities);
        this.rule = rule;
        this.stage = stage;
        this.source = source;
    }

    /**
     * The floor of an intake's records, from the setting: the intake's own
     * labels, those of its facilities told by organization, with no rule
     * for telling them yet ({@link #withRule}), and those told by landing
     * prefix, which a record names on its message; no source.
     *
     * @param settings the setting
     * @param intake   the intake's name; null if not known, for none
     * @return the floor
     */
    public static SecurityLabels of(LabelSettings settings, String intake)
    {
        IntakeLabels found = intake == null ? null
                : settings.intakes().get(intake);
        List<Facility> facilities = new ArrayList<>();
        if (found != null)
        {
            for (Facility facility : found.facilities())
            {
                if (facility.prefix() == null
                        && facility.labels().labelled())
                {
                    facilities.add(facility);
                }
            }
        }
        return new SecurityLabels(settings.intake(intake), facilities, null,
                StageLabels.of(settings, intake), null);
    }

    /**
     * The same floor, with labels inferred before it.
     *
     * @param inferring the source; null for none
     * @return the floor
     */
    public SecurityLabels withSource(LabelSource inferring)
    {
        return new SecurityLabels(floor, facilities, rule, stage,
                inferring);
    }

    /**
     * The same floor, telling a record's facility from its output by a
     * set's rule.
     *
     * @param telling the rule, from the set's manifest; null for none
     * @return the floor
     */
    public SecurityLabels withRule(FacilityRule telling)
    {
        return new SecurityLabels(floor, facilities, telling, stage,
                source);
    }

    /**
     * Whether facilities with labels are configured that no record could
     * be told from: the set's manifest names no rule. Their records would
     * get only the intake's labels, so the stage refuses start.
     *
     * @return true if so
     */
    public boolean facilitiesUntold()
    {
        return !facilities.isEmpty() && rule == null;
    }

    /**
     * The labels every resource gets at least.
     *
     * @return them
     */
    public Labels floor()
    {
        return floor;
    }

    /**
     * Whether anything would be added: a floor with labels, or a source.
     *
     * @return true if so
     */
    public boolean applies()
    {
        return floor.labelled() || !facilities.isEmpty() && rule != null
                || stage.any() || source != null;
    }

    /**
     * The least any row of the intake holds in plain, made or failed: the
     * floor's confidentiality and policy codes (§5.3: a failed record has
     * no resources to label, but is as restricted as a stored one).
     *
     * @return the labels
     */
    public RowLabels rowFloor()
    {
        return RowLabels.of(floor);
    }

    /**
     * The least any row of the intake from a landing-prefix facility holds
     * in plain, made or failed: the floor's, with the facility's added.
     *
     * @param facility the facility's digest, as the record names it; null
     *                 for none
     * @return the labels
     */
    public RowLabels rowFloor(String facility)
    {
        return RowLabels.of(LabelSettings.combined(floor,
                stage.labels(facility)));
    }

    /**
     * Whether a facility digest a record names is one of the intake's
     * facilities told by prefix.
     *
     * @param facility the digest; null for none
     * @return true if so, or none is named
     */
    public boolean knows(String facility)
    {
        return stage.knows(facility);
    }

    /**
     * A short digest of the floor, for the stage's version, which says
     * what made an output: the first 12 hex digits of the SHA-256 of its
     * codes ({@link Labels#codes}), then, if there are any, each
     * facility's key and codes, a line each.
     *
     * @return the digest; null if neither the floor nor a facility has
     *         labels
     */
    public String digest()
    {
        Map<String, Labels> prefixed = stage.byDigest();
        if (!floor.labelled() && facilities.isEmpty() && prefixed.isEmpty())
        {
            return null;
        }
        StringBuilder text = new StringBuilder(floor.codes());
        for (Facility facility : facilities)
        {
            text.append('\n').append(facility.key()).append(' ')
                    .append(facility.labels().codes());
        }
        prefixed.forEach((digest, labels) -> text.append('\n')
                .append(digest).append(' ').append(labels.codes()));
        try
        {
            return HexFormat.of().formatHex(MessageDigest
                    .getInstance("SHA-256")
                    .digest(text.toString().getBytes(UTF_8)))
                    .substring(0, 12);
        }
        catch (NoSuchAlgorithmException missing)
        {
            throw new IllegalStateException(missing);
        }
    }

    /**
     * A record's output, labelled.
     *
     * @param bytes      the output, as stored: the same array if nothing
     *                   changed
     * @param row        what its row holds in plain: the high-water
     *                   confidentiality and the policy codes of every
     *                   resource
     * @param changed    whether a label was added or raised
     * @param facilities how many of the intake's facilities the record was
     *                   told to be from
     */
    public record Labelled(byte[] bytes, RowLabels row, boolean changed,
            int facilities)
    {
    }

    /**
     * An output the floor can't be applied to: not a FHIR resource or
     * Bundle, labels in the wrong form, or a source that couldn't answer.
     * The record fails. The message names no value.
     */
    public static final class NotLabelled extends RuntimeException
    {

        /** Serializable. */
        private static final long serialVersionUID = 1L;

        /**
         * Creates the failure.
         *
         * @param why   what was wrong, naming no value
         * @param cause what was thrown; null for nothing
         */
        public NotLabelled(String why, Throwable cause)
        {
            super(why, cause);
        }
    }

    /**
     * Applies the source, then the floor, to a record's output from no
     * landing-prefix facility.
     *
     * @param output the output, FHIR JSON: a Bundle or one resource
     * @return the output labelled, and its row's labels
     * @throws NotLabelled if it can't be labelled
     */
    public Labelled apply(byte[] output)
    {
        return apply(output, null);
    }

    /**
     * Applies the source, then the floor, to a record's output: the
     * intake's labels, its landing-prefix facility's, and those of the
     * facilities its output is told to be from.
     *
     * @param output   the output, FHIR JSON: a Bundle or one resource
     * @param facility the digest of the landing-prefix facility the record
     *                 names; null for none
     * @return the output labelled, and its row's labels
     * @throws NotLabelled if it can't be labelled
     */
    public Labelled apply(byte[] output, String facility)
    {
        ObjectNode root = read(output);
        List<ObjectNode> resources = resources(root);
        boolean changed = false;
        Map<Integer, Labels> inferred = inferred(root);
        Labels least = facility == null || !stage.knows(facility) ? floor
                : LabelSettings.combined(floor, stage.labels(facility));
        int told = facility != null && stage.knows(facility) ? 1 : 0;
        if (rule != null && !facilities.isEmpty())
        {
            Set<FacilityRule.Identifier> from = rule.identifiers(root);
            for (Facility each : facilities)
            {
                if (from.contains(new FacilityRule.Identifier(
                        each.system(), each.value())))
                {
                    least = LabelSettings.combined(least, each.labels());
                    told++;
                }
            }
        }
        for (int i = 0; i < resources.size(); i++)
        {
            ObjectNode resource = resources.get(i);
            if (resource == null)
            {
                continue;
            }
            Labels more = inferred.get(i);
            Labels labels = more == null ? least
                    : LabelSettings.combined(more, least);
            changed |= label(resource, labels);
        }
        String high = highest(root);
        for (ObjectNode resource : resources)
        {
            if (resource != null && LabelCodes.rank(highest(resource))
                    > LabelCodes.rank(high))
            {
                high = highest(resource);
            }
        }
        if (bundle(root))
        {
            changed |= raise(root, high);
            for (ObjectNode resource : resources)
            {
                if (resource != null && "Composition".equals(
                        text(resource.get(RESOURCE_TYPE))))
                {
                    changed |= raise(resource, high);
                }
            }
        }
        SortedSet<String> policy = new TreeSet<>(codes(root,
                LabelCodes::policy));
        for (ObjectNode resource : resources)
        {
            if (resource != null)
            {
                policy.addAll(codes(resource, LabelCodes::policy));
            }
        }
        RowLabels row = new RowLabels(high, policy);
        return new Labelled(changed ? write(root) : output, row, changed,
                told);
    }

    /**
     * Reads an output.
     *
     * @param output its bytes
     * @return its root, a FHIR resource
     * @throws NotLabelled if it isn't JSON, or not an object with a
     *                     resource type
     */
    private static ObjectNode read(byte[] output)
    {
        JsonNode root;
        try
        {
            root = JSON.readTree(output);
        }
        catch (IOException | RuntimeException notJson)
        {
            throw new NotLabelled("The output isn't JSON", null);
        }
        if (!(root instanceof ObjectNode object)
                || text(object.get(RESOURCE_TYPE)) == null)
        {
            throw new NotLabelled("The output isn't a FHIR resource", null);
        }
        return object;
    }

    /**
     * Writes an output.
     *
     * @param root its root
     * @return its bytes
     */
    private static byte[] write(ObjectNode root)
    {
        try
        {
            return JSON.writeValueAsBytes(root);
        }
        catch (IOException failed)
        {
            throw new NotLabelled("The output couldn't be written", null);
        }
    }

    /**
     * Whether the root is a Bundle.
     *
     * @param root the root
     * @return true if it is
     */
    private static boolean bundle(ObjectNode root)
    {
        return "Bundle".equals(text(root.get(RESOURCE_TYPE)));
    }

    /**
     * The output's resources, by place: each entry's resource of a Bundle,
     * null for an entry with none; or the lone resource.
     *
     * @param root the root
     * @return the resources
     * @throws NotLabelled if a Bundle's entries aren't in the right form
     */
    private static List<ObjectNode> resources(ObjectNode root)
    {
        List<ObjectNode> resources = new ArrayList<>();
        if (!bundle(root))
        {
            resources.add(root);
            return resources;
        }
        JsonNode entries = root.get("entry");
        if (entries == null || entries.isNull())
        {
            return resources;
        }
        if (!entries.isArray())
        {
            throw new NotLabelled("The Bundle's entries aren't a list", null);
        }
        for (JsonNode entry : entries)
        {
            JsonNode resource = entry.get("resource");
            resources.add(resource instanceof ObjectNode object
                    && text(object.get(RESOURCE_TYPE)) != null ? object
                            : null);
        }
        return resources;
    }

    /**
     * The labels the source infers, checked.
     *
     * @param root the output's root; the source is given a copy
     * @return the labels by place; empty without a source
     * @throws NotLabelled if the source fails, or gives a code not of its
     *                     kind in the pinned list
     */
    private Map<Integer, Labels> inferred(ObjectNode root)
    {
        if (source == null)
        {
            return Map.of();
        }
        Map<Integer, Labels> given;
        try
        {
            given = source.infer(root.deepCopy());
        }
        catch (RuntimeException failed)
        {
            // Only the kind: a message could quote the record.
            throw new NotLabelled("The label source couldn't answer: "
                    + failed.getClass().getName(), null);
        }
        if (given == null)
        {
            return Map.of();
        }
        for (Labels labels : given.values())
        {
            if (labels == null)
            {
                throw new NotLabelled("The label source gave no labels",
                        null);
            }
            if (labels.confidentiality() != null
                    && !LabelCodes.confidentiality(labels.confidentiality())
                    || !labels.sensitivity().stream()
                            .allMatch(LabelCodes::sensitivity)
                    || !labels.policy().stream().allMatch(LabelCodes::policy)
                    || !labels.handling().stream()
                            .allMatch(LabelCodes::handling))
            {
                throw new NotLabelled("The label source gave a code not in"
                        + " " + LabelCodes.RELEASE, null);
            }
        }
        return given;
    }

    /**
     * Puts labels on a resource: its confidentiality raised to theirs, and
     * their codes added.
     *
     * @param resource the resource
     * @param labels   the labels
     * @return whether anything changed
     */
    private static boolean label(ObjectNode resource, Labels labels)
    {
        boolean changed = raise(resource, labels.confidentiality());
        for (SortedSet<String> codes : List.of(labels.sensitivity(),
                labels.policy(), labels.handling()))
        {
            for (String code : codes)
            {
                changed |= add(resource, LabelCodes.ACT_CODE_SYSTEM, code);
            }
        }
        return changed;
    }

    /**
     * Raises a resource's confidentiality: if its most restrictive label
     * is below the code, or it has none, its confidentiality labels are
     * replaced by the code.
     *
     * @param resource the resource
     * @param code     the confidentiality; null for none
     * @return whether it changed
     */
    private static boolean raise(ObjectNode resource, String code)
    {
        if (code == null
                || LabelCodes.rank(highest(resource)) >= LabelCodes.rank(code))
        {
            return false;
        }
        ArrayNode security = security(resource, true);
        for (int i = security.size() - 1; i >= 0; i--)
        {
            if (confidentialityOf(security.get(i)) != null)
            {
                security.remove(i);
            }
        }
        security.addObject()
                .put("system", LabelCodes.CONFIDENTIALITY_SYSTEM)
                .put("code", code);
        return true;
    }

    /**
     * Adds a code to a resource's labels, if it isn't there.
     *
     * @param resource the resource
     * @param system   the code's system
     * @param code     the code
     * @return whether it was added
     */
    private static boolean add(ObjectNode resource, String system,
            String code)
    {
        ArrayNode security = security(resource, false);
        if (security != null)
        {
            for (JsonNode label : security)
            {
                if (system.equals(text(label.get("system")))
                        && code.equals(text(label.get("code"))))
                {
                    return false;
                }
            }
        }
        security(resource, true).addObject().put("system", system)
                .put("code", code);
        return true;
    }

    /**
     * A resource's most restrictive confidentiality label.
     *
     * @param resource the resource
     * @return its code; null if it has none
     */
    private static String highest(ObjectNode resource)
    {
        ArrayNode security = security(resource, false);
        String found = null;
        if (security != null)
        {
            for (JsonNode label : security)
            {
                String code = confidentialityOf(label);
                if (LabelCodes.rank(code) > LabelCodes.rank(found))
                {
                    found = code;
                }
            }
        }
        return found;
    }

    /**
     * A resource's codes of v3 ActCode of a kind.
     *
     * @param resource the resource
     * @param kind     which codes
     * @return the codes
     */
    private static SortedSet<String> codes(ObjectNode resource,
            Predicate<String> kind)
    {
        SortedSet<String> codes = new TreeSet<>();
        ArrayNode security = security(resource, false);
        if (security != null)
        {
            for (JsonNode label : security)
            {
                String code = text(label.get("code"));
                if (LabelCodes.ACT_CODE_SYSTEM.equals(
                        text(label.get("system")))
                        && code != null && kind.test(code))
                {
                    codes.add(code);
                }
            }
        }
        return codes;
    }

    /**
     * A label's confidentiality code.
     *
     * @param label the label
     * @return the code; null if it isn't a confidentiality label
     */
    private static String confidentialityOf(JsonNode label)
    {
        String code = text(label.get("code"));
        return LabelCodes.CONFIDENTIALITY_SYSTEM.equals(
                text(label.get("system")))
                && LabelCodes.confidentiality(code) ? code : null;
    }

    /**
     * A resource's {@code meta.security}.
     *
     * @param resource the resource
     * @param make     whether to make it if it isn't there
     * @return the labels; null if there are none and none are made
     * @throws NotLabelled if {@code meta} or {@code meta.security} is of
     *                     the wrong kind
     */
    private static ArrayNode security(ObjectNode resource, boolean make)
    {
        JsonNode meta = resource.get("meta");
        if (meta != null && !meta.isNull() && !meta.isObject())
        {
            throw new NotLabelled("A resource's meta isn't an object", null);
        }
        if (meta == null || meta.isNull())
        {
            if (!make)
            {
                return null;
            }
            meta = resource.putObject("meta");
        }
        JsonNode security = meta.get("security");
        if (security != null && !security.isNull() && !security.isArray())
        {
            throw new NotLabelled("A resource's meta.security isn't a list",
                    null);
        }
        if (security == null || security.isNull())
        {
            return make ? ((ObjectNode) meta).putArray("security") : null;
        }
        return (ArrayNode) security;
    }

    /**
     * A node's text.
     *
     * @param node the node; null or another kind gives null
     * @return its text; null if it isn't text
     */
    private static String text(JsonNode node)
    {
        return node == null || !node.isTextual() ? null : node.asText();
    }
}
