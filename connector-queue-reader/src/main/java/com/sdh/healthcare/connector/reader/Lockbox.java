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
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * What the lockbox lets one reader have of a gold record (LOCKBOX.md §6.4,
 * §6.4a): the restrictions register's covered records for it, and its
 * row's labels. Decided before anything is decrypted.
 * <p>
 * <b>A person's restriction</b> (a {@code deny}) holds back what it covers
 * from a reader it applies to: one it names as recipient, or any reader
 * if it names none or the reader declares no identifier of its own; and
 * for the reader's purpose, if it lists purposes. A nested exception (a
 * {@code permit}) that names the reader, by recipient or purpose and with
 * no data of its own, lifts it; one scoped by data as well isn't applied
 * here, so it holds back more, never less. A version still
 * {@code resolving} holds back the whole record from every reader (L8).
 * <p>
 * <b>A closed record</b>, by a Part 2 label once Part 2 handling is on
 * (L9) or by a refrain blocking it at its source (§6.3), is held back
 * unless an active {@code permit} opens it: one that lists the reader's
 * purpose, and names the reader or no recipient; for a Part 2 record, a
 * Part 2 consent, and for one blocked at its source, a consent directive
 * or a Part 2 consent. A permit whose covered entries can't be read opens
 * nothing. A reader with no register (unrestricted) has nothing to
 * open them with, so it gets none of them.
 * <p>
 * The register can't be read: {@link RestrictionsUnavailableException},
 * never the record (fail closed, L8). Thread-safe.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class Lockbox
{

    /** The Part 2 policy code, v3 ActCode. */
    static final String PART2 = "42CFRPart2";

    /**
     * The refrains that block a record at its source, kept in plain in the
     * row's {@code policy} column: as connector-core's
     * {@code LabelCodes.block}.
     */
    static final Set<String> BLOCK = Set.of("NOAUTH", "NODSCLCD",
            "NODSCLCDS");

    /** The basis of a Part 2 consent, which alone opens a Part 2 record. */
    static final String PART2_CONSENT = "part2-consent";

    /**
     * The basis of a consent directive, which opens a record its source
     * blocked, as a Part 2 consent does too.
     */
    static final String CONSENT_DIRECTIVE = "consent-directive";

    /**
     * The v3 ActReason system, which the register's purposes are from:
     * each kept as {@code system|code}, while a reader declares the code.
     */
    static final String ACT_REASON =
            "http://terminology.hl7.org/CodeSystem/v3-ActReason";

    /** What the {@code resources} column holds for a whole record. */
    static final String ALL = "all";

    /** The register's restrictions table, as connector-core names it. */
    static final String RESTRICTIONS = "sdh_restriction";

    /**
     * The pipeline's lockbox policy, one row the transform stage sets at
     * each start: connector-core's {@code RestrictionRegister.POLICY}
     * (LB7).
     */
    static final String POLICY = "sdh_restriction_policy";

    /** The register's covered records table. */
    static final String RESTRICTED_RECORDS = "sdh_restricted_record";

    /**
     * The override grants' table, beside the register (connector-core's
     * {@code RestrictionOverrides}, which this library doesn't take).
     */
    static final String OVERRIDES = "sdh_restriction_override";

    /** The ground that opens a Part 2 record (42 CFR 2.51). */
    static final String MEDICAL_EMERGENCY = "medical-emergency";

    /**
     * The grounds that open a record its source blocked, as
     * connector-core's {@code OverrideGround.OPEN_BLOCKED}; a test keeps
     * the two the same.
     */
    static final Set<String> OPEN_BLOCKED = Set.of("express-consent",
            "risk-of-harm-to-individual", "risk-of-harm-to-others",
            "emergency-treatment", MEDICAL_EMERGENCY, "vital-interests");

    /** The ground whose grant asks the reader not to disclose further. */
    static final String EMERGENCY_TREATMENT = "emergency-treatment";

    /** A plain schema name. */
    private static final Pattern SCHEMA =
            Pattern.compile("[a-z_][a-z0-9_]{0,62}");

    /** How long the register may take to answer, in seconds. */
    private static final int TIMEOUT = 10;

    /** The scope's fields that are about the data, not the reader. */
    private static final List<String> DATA = List.of("dataStart", "dataEnd",
            "classes", "codes", "sources", "labels", "documents");

    /** Reads scopes and resource lists. */
    private static final ObjectMapper JSON = JsonMapper.builder().build();

    /** The register; null for an unrestricted reader. */
    private final DataSource register;

    /** The query for a record's restrictions; null without a register. */
    private final String query;

    /** The transform stage's schema; null without a register. */
    private final String schema;

    /** The reader's identifiers, each {@code system|value}. */
    private final Set<String> identifiers;

    /** The reader's purpose; null only without a register. */
    private final String purpose;

    /** Whether Part 2 records are closed (L9, after counsel's answer). */
    private final boolean part2Handling;

    /** Whether the pipeline's intake is declared Part 2. */
    private final boolean part2Intake;

    /** The digests of the prefix facilities declared Part 2. */
    private final Set<String> part2Facilities;

    /**
     * A version still resolving that is decided as though active, for its
     * test ({@link RestrictionCheck}), as {@code id/version}; null for
     * none.
     */
    private final String underTest;

    /**
     * Creates the lockbox for a reader.
     *
     * @param register        the register, as the reader's
     *                        {@code restrictions_reader_<p>} login; null
     *                        for an unrestricted reader
     * @param schema          the transform stage's schema, which holds it;
     *                        ignored without a register
     * @param identifiers     the reader's own identifiers, each
     *                        {@code system|value}
     * @param purpose         its purpose code; required with a register
     * @param part2Handling   whether Part 2 records are closed
     * @param part2Intake     whether the pipeline's intake is declared
     *                        Part 2 in the reader's {@code sdh.labels}
     * @param part2Facilities the digests of the prefix facilities declared
     *                        Part 2 there
     * @throws IllegalArgumentException if the schema isn't a plain name
     * @throws IllegalStateException    if there is a register and no
     *                                  purpose
     */
    Lockbox(DataSource register, String schema,
            Collection<String> identifiers, String purpose,
            boolean part2Handling, boolean part2Intake,
            Collection<String> part2Facilities)
    {
        this(register, schema, identifiers, purpose, part2Handling,
                part2Intake, part2Facilities, null);
    }

    /**
     * Applies a register to a reader, deciding one version still resolving
     * as though active, for its test.
     *
     * @param register        connections to the register
     * @param schema          the transform stage's schema
     * @param identifiers     the reader's identifiers, {@code system|value}
     * @param purpose         the reader's purpose
     * @param part2Handling   whether Part 2 records are closed
     * @param part2Intake     whether the reader's intake is declared Part 2
     * @param part2Facilities the digests of facilities declared Part 2
     * @param underTest       the version, {@code id/version}; null for none
     * @throws IllegalArgumentException if the schema isn't a plain name
     * @throws IllegalStateException    if there is a register and no
     *                                  purpose
     */
    Lockbox(DataSource register, String schema,
            Collection<String> identifiers, String purpose,
            boolean part2Handling, boolean part2Intake,
            Collection<String> part2Facilities, String underTest)
    {
        if (register != null)
        {
            if (schema == null || !SCHEMA.matcher(schema).matches())
            {
                throw new IllegalArgumentException(
                        "The register's schema must be a plain name");
            }
            if (purpose == null)
            {
                throw new IllegalStateException("A reader the lockbox"
                        + " applies to must declare its purpose");
            }
        }
        this.register = register;
        this.schema = register == null ? null : schema;
        this.query = register == null ? null : """
                SELECT r.restriction_id, r.version, r.status, r.kind,
                       r.basis, r.scope, r.effective_at, r.ended_at,
                       c.resources
                  FROM %1$s.%2$s c
                  JOIN %1$s.%3$s r
                    ON r.restriction_id = c.restriction_id
                   AND r.version = c.version
                 WHERE c.record_id = ?
                   AND r.status IN ('resolving', 'active')
                """.formatted(schema, RESTRICTED_RECORDS, RESTRICTIONS);
        this.identifiers = Set.copyOf(identifiers);
        this.purpose = purpose;
        this.underTest = underTest;
        this.part2Handling = part2Handling;
        this.part2Intake = part2Intake;
        this.part2Facilities = Set.copyOf(part2Facilities);
    }

    /**
     * Checks a reader against the pipeline's lockbox policy as it is
     * built (LOCKBOX.md §6.8): a reader of a pipeline under both
     * {@code ontario-phipa} and {@code eu-ehds} must say which notice it
     * gives, since they differ ({@code restrictions-notice}); and one
     * closing Part 2 records may only once counsel's answer is recorded,
     * and must tell them as the transform stage's {@code sdh.labels} do
     * ({@code restrictions-part2}, L9, §6.4a). A pipeline whose transform
     * stage hasn't set the policy yet has none: no jurisdiction, nothing
     * declared Part 2, and no counsel's answer.
     *
     * @param register        connections to the register
     * @param schema          the transform stage's schema
     * @param noticeSet       whether the reader said its notice
     * @param part2Handling   whether it closes Part 2 records
     * @param part2Intake     whether it holds its intake Part 2
     * @param part2Facilities the facilities it holds Part 2
     * @throws IllegalStateException            if the reader fails a check
     * @throws RestrictionsUnavailableException if the register can't be
     *                                          read
     */
    static void checkPolicy(DataSource register, String schema,
            boolean noticeSet, boolean part2Handling, boolean part2Intake,
            Collection<String> part2Facilities)
    {
        Set<String> jurisdictions = Set.of();
        boolean intake = false;
        Set<String> facilities = Set.of();
        String counsel = null;
        try (Connection connection = register.getConnection();
             PreparedStatement table = connection.prepareStatement(
                     "SELECT to_regclass(?) IS NOT NULL"))
        {
            table.setQueryTimeout(TIMEOUT);
            table.setString(1, schema + "." + POLICY);
            boolean exists;
            try (ResultSet rows = table.executeQuery())
            {
                exists = rows.next() && rows.getBoolean(1);
            }
            if (exists)
            {
                try (PreparedStatement query = connection.prepareStatement(
                        "SELECT jurisdictions, part2_intake,"
                        + " part2_facilities, part2_counsel FROM " + schema
                        + "." + POLICY + " WHERE id = 1"))
                {
                    query.setQueryTimeout(TIMEOUT);
                    try (ResultSet rows = query.executeQuery())
                    {
                        if (rows.next())
                        {
                            jurisdictions = codes(rows.getString(1));
                            intake = rows.getBoolean(2);
                            facilities = codes(rows.getString(3));
                            counsel = rows.getString(4);
                        }
                    }
                }
            }
        }
        catch (SQLException failure)
        {
            throw new RestrictionsUnavailableException(failure);
        }
        if (!noticeSet && jurisdictions.contains("ontario-phipa")
                && jurisdictions.contains("eu-ehds"))
        {
            throw new IllegalStateException("restrictions-notice: the"
                    + " pipeline is under ontario-phipa and eu-ehds, whose"
                    + " notices differ; say the reader's with notice(...)"
                    + " (LOCKBOX.md §6.8)");
        }
        if (!part2Handling)
        {
            return;
        }
        if (counsel == null || counsel.isBlank())
        {
            throw new IllegalStateException("restrictions-part2: Part 2"
                    + " records are closed only once counsel's answer is"
                    + " recorded in the transform stage's"
                    + " sdh.stage.part2-counsel (LOCKBOX.md L9)");
        }
        if (intake != part2Intake
                || !facilities.equals(Set.copyOf(part2Facilities)))
        {
            throw new IllegalStateException("restrictions-part2: the"
                    + " reader's part2Sources aren't what the transform"
                    + " stage's sdh.labels declare Part 2; give it the"
                    + " pipeline's sdh.labels (LOCKBOX.md §6.4a)");
        }
    }

    /**
     * What the reader may have of a record.
     *
     * @param recordId the record
     * @param policy   its row's {@code policy} column; null for none
     * @param facility its row's {@code facility} column; null for none
     * @param now      the time of the read
     * @return the decision
     * @throws RestrictionsUnavailableException if the register can't be
     *                                          read
     */
    Decision decide(String recordId, String policy, String facility,
            Instant now)
    {
        Set<String> codes = codes(policy);
        boolean part2 = part2Handling && (codes.contains(PART2)
                || part2Intake
                || facility != null && part2Facilities.contains(facility));
        boolean blocked = codes.stream().anyMatch(BLOCK::contains);
        List<Covering> coverings = register == null ? List.of()
                : coverings(recordId);
        boolean closed = part2 || blocked;
        // The reader's override grants (LOCKBOX.md §6.6, LB5): over a
        // restriction, which then holds nothing back from it; or opening
        // this record, closed by its labels, on a ground that opens it.
        Map<String, String[]> overriding = new HashMap<>();
        String[] opening = null;
        if (register != null && (closed
                || coverings.stream().anyMatch(Covering::deny)))
        {
            for (String[] grant : grants(recordId, coverings))
            {
                if (grant[1] != null)
                {
                    overriding.putIfAbsent(grant[1], grant);
                }
                else if (closed && opening == null && (part2
                        ? MEDICAL_EMERGENCY.equals(grant[2])
                        : OPEN_BLOCKED.contains(grant[2])))
                {
                    opening = grant;
                }
            }
        }
        Set<String> grantsUsed = new TreeSet<>();
        boolean refrain = false;

        List<String> holding = new ArrayList<>();
        List<String> passed = new ArrayList<>();
        Set<String> denied = new TreeSet<>();
        boolean whole = false;
        Set<String> opened = new TreeSet<>();
        boolean openedAll = false;
        for (Covering covering : coverings)
        {
            String[] grant = covering.deny() ? overriding.get(
                    restrictionOf(covering.id())) : null;
            if (grant != null)
            {
                grantsUsed.add(grant[0]);
                refrain |= EMERGENCY_TREATMENT.equals(grant[2]);
                continue;
            }
            if (covering.deny())
            {
                if (covering.resolving())
                {
                    holding.add(covering.id());
                    whole = true;
                }
                else if (covering.inForce(now)
                        && applies(covering.scope(), now))
                {
                    holding.add(covering.id());
                    if (covering.resources() == null)
                    {
                        whole = true;
                    }
                    else
                    {
                        denied.addAll(covering.resources());
                    }
                }
                else if (covering.inForce(now))
                {
                    // In force, but not for this reader's purpose, or the
                    // reader is an exception the person made.
                    passed.add(covering.id());
                }
            }
            else if ((part2 || blocked) && covering.readable()
                    && !covering.resolving() && covering.inForce(now)
                    && (PART2_CONSENT.equals(covering.basis()) || !part2
                            && CONSENT_DIRECTIVE.equals(covering.basis()))
                    && opens(covering.scope(), now))
            {
                if (covering.resources() == null)
                {
                    openedAll = true;
                }
                else
                {
                    opened.addAll(covering.resources());
                }
            }
        }
        if (opening != null && !openedAll)
        {
            openedAll = true;
            grantsUsed.add(opening[0]);
            refrain |= EMERGENCY_TREATMENT.equals(opening[2]);
        }
        boolean shut = closed && !openedAll && opened.isEmpty();
        boolean held = whole || shut;
        return new Decision(held, denied,
                closed && !openedAll ? opened : null, part2 && !shut,
                holding, held ? List.of() : List.copyOf(grantsUsed),
                refrain && !held, held ? List.of() : passed);
    }

    /**
     * The codes of a row's {@code policy} column.
     *
     * @param policy the column; null for none
     * @return the codes
     */
    static Set<String> codes(String policy)
    {
        Set<String> codes = new HashSet<>();
        if (policy != null)
        {
            for (String code : policy.split(","))
            {
                if (!code.isBlank())
                {
                    codes.add(code.strip());
                }
            }
        }
        return codes;
    }

    /**
     * The restrictions that cover a record, as the register found them.
     *
     * @param recordId the record
     * @return them; resolving and active versions only
     * @throws RestrictionsUnavailableException if the register can't be
     *                                          read
     */
    private List<Covering> coverings(String recordId)
    {
        List<Covering> found = new ArrayList<>();
        try (Connection connection = register.getConnection();
             PreparedStatement statement = connection.prepareStatement(query))
        {
            statement.setQueryTimeout(TIMEOUT);
            statement.setString(1, recordId);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    String id = rows.getString(1) + "/" + rows.getInt(2);
                    found.add(new Covering(id,
                            "resolving".equals(rows.getString(3))
                                    && !id.equals(underTest),
                            !"permit".equals(rows.getString(4)),
                            rows.getString(5), scopeOf(rows.getString(6)),
                            instant(rows.getTimestamp(7)),
                            instant(rows.getTimestamp(8)),
                            resources(rows.getString(9)),
                            readable(rows.getString(9))));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new RestrictionsUnavailableException(failure);
        }
        return found;
    }

    /**
     * The reader's override grants in force over the deny restrictions
     * covering a record, or opening it.
     *
     * @param recordId  the record
     * @param coverings the restrictions covering it
     * @return each grant as {@code {id, restriction or null, ground}}
     * @throws RestrictionsUnavailableException if they can't be read
     */
    private List<String[]> grants(String recordId, List<Covering> coverings)
    {
        Set<String> ids = new TreeSet<>();
        for (Covering covering : coverings)
        {
            if (covering.deny())
            {
                ids.add(restrictionOf(covering.id()));
            }
        }
        List<String[]> found = new ArrayList<>();
        try (Connection connection = register.getConnection();
             PreparedStatement select = connection.prepareStatement(
                     "SELECT id, restriction_id, ground FROM " + schema + "."
                     + OVERRIDES + " WHERE grantee_kind = 'reader' AND"
                     + " grantee = ANY (?) AND state = 'active' AND until >"
                     + " now() AND (restriction_id = ANY (?) OR ? = ANY"
                     + " (records))"))
        {
            select.setQueryTimeout(TIMEOUT);
            select.setArray(1, connection.createArrayOf("text",
                    identifiers.toArray()));
            select.setArray(2, connection.createArrayOf("text",
                    ids.toArray()));
            select.setString(3, recordId);
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    found.add(new String[] {rows.getString(1),
                        rows.getString(2), rows.getString(3)});
                }
            }
        }
        catch (SQLException failure)
        {
            throw new RestrictionsUnavailableException(failure);
        }
        return found;
    }

    /**
     * A restriction's ID, from a version's {@code <id>/<version>}.
     *
     * @param version the version
     * @return the restriction's ID
     */
    static String restrictionOf(String version)
    {
        int slash = version.lastIndexOf('/');
        return slash < 0 ? version : version.substring(0, slash);
    }

    /**
     * Reads a scope.
     *
     * @param text the column
     * @return the scope; an empty object if it can't be read, which a
     *         deny then applies to every reader by, and which opens
     *         nothing
     */
    static JsonNode scopeOf(String text)
    {
        try
        {
            JsonNode node = JSON.readTree(text);
            return node != null && node.isObject() ? node
                    : JSON.createObjectNode();
        }
        catch (Exception unreadable)
        {
            return JSON.createObjectNode().put("unreadable", true);
        }
    }

    /**
     * Reads a covered record's resources.
     *
     * @param text the column: {@value #ALL}, or a JSON array of the
     *             entries covered, each its {@code fullUrl} or
     *             {@code Type/id}
     * @return the entries; null for the whole record, and for a column
     *         that can't be read
     */
    static Set<String> resources(String text)
    {
        if (text == null || ALL.equals(text))
        {
            return null;
        }
        try
        {
            JsonNode node = JSON.readTree(text);
            if (node == null || !node.isArray() || node.isEmpty())
            {
                return null;
            }
            Set<String> entries = new TreeSet<>();
            for (JsonNode entry : node)
            {
                if (!entry.isTextual() || entry.asText().isBlank())
                {
                    return null;
                }
                entries.add(entry.asText());
            }
            return entries;
        }
        catch (Exception unreadable)
        {
            return null;
        }
    }

    /**
     * Whether a covered record's resources can be read.
     *
     * @param text the column
     * @return true for {@value #ALL} and for a list {@link #resources}
     *         reads; false otherwise, when a deny covers the whole record
     *         and a permit opens nothing
     */
    static boolean readable(String text)
    {
        return ALL.equals(text) || resources(text) != null;
    }

    /**
     * A timestamp as an instant.
     *
     * @param at the timestamp; null for none
     * @return the instant; null for none
     */
    private static Instant instant(Timestamp at)
    {
        return at == null ? null : at.toInstant();
    }

    /**
     * Whether a deny applies to this reader: it names the reader, or any
     * reader, and its purpose, if it lists any; and no exception lifts it.
     *
     * @param scope the deny's scope
     * @param now   the time of the read
     * @return true if it applies
     */
    private boolean applies(JsonNode scope, Instant now)
    {
        if (!names(scope, true) || !forPurpose(scope))
        {
            return false;
        }
        for (JsonNode exception : scope.path("exceptions"))
        {
            if (!aboutData(exception) && period(exception, now)
                    && names(exception, false) && singlesOut(exception))
            {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether a permit opens a closed record to this reader: it lists the
     * reader's purpose and names the reader, or no recipient; and no
     * exception, a nested deny naming the reader, takes it back: one scoped
     * by data as well takes it back from that reader whole.
     *
     * @param scope the permit's scope
     * @param now   the time of the read
     * @return true if it opens
     */
    private boolean opens(JsonNode scope, Instant now)
    {
        JsonNode purposes = scope.path("purposes");
        if (scope.has("unreadable") || !purposes.isArray()
                || purposes.isEmpty() || !listsPurpose(scope)
                || !names(scope, false))
        {
            return false;
        }
        for (JsonNode exception : scope.path("exceptions"))
        {
            if (period(exception, now) && names(exception, true)
                    && forPurpose(exception))
            {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether a provision names this reader as recipient.
     *
     * @param scope      the provision
     * @param anyNoIdent what a reader with no identifier of its own gets,
     *                   when the provision names any recipient: true for
     *                   what holds back (fail closed), false for what lets
     *                   through
     * @return true if it names none, or one of the reader's
     */
    private boolean names(JsonNode scope, boolean anyNoIdent)
    {
        JsonNode recipients = scope.path("recipients");
        if (!recipients.isArray() || recipients.isEmpty())
        {
            return true;
        }
        if (identifiers.isEmpty())
        {
            return anyNoIdent;
        }
        for (JsonNode recipient : recipients)
        {
            if (identifiers.contains(recipient.path("identifier").asText()))
            {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a provision is for this reader's purpose: it lists none, or
     * lists the reader's.
     *
     * @param scope the provision
     * @return true if so
     */
    private boolean forPurpose(JsonNode scope)
    {
        JsonNode purposes = scope.path("purposes");
        return !purposes.isArray() || purposes.isEmpty()
                || listsPurpose(scope);
    }

    /**
     * Whether an exception singles out this reader by recipient or
     * purpose: it must list one of them, and what it lists of either must
     * include the reader's. One that lists neither, an exception for
     * everyone, isn't taken to lift a restriction.
     *
     * @param scope the exception
     * @return true if so
     */
    private boolean singlesOut(JsonNode scope)
    {
        JsonNode purposes = scope.path("purposes");
        boolean byPurpose = purposes.isArray() && !purposes.isEmpty();
        boolean byRecipient = scope.path("recipients").isArray()
                && !scope.path("recipients").isEmpty();
        if (byPurpose && !listsPurpose(scope))
        {
            return false;
        }
        return byPurpose || byRecipient && !identifiers.isEmpty();
    }

    /**
     * Whether a provision lists the reader's purpose: as the register
     * keeps it, {@code system|code} of v3 ActReason, or the code alone.
     *
     * @param scope the provision
     * @return true if it does
     */
    private boolean listsPurpose(JsonNode scope)
    {
        for (JsonNode listed : scope.path("purposes"))
        {
            String text = listed.asText();
            if (text.equals(purpose) || text.equals(ACT_REASON + "|"
                    + purpose))
            {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a provision is scoped by data, which the register's matching
     * resolves, not the reader.
     *
     * @param scope the provision
     * @return true if it is
     */
    private static boolean aboutData(JsonNode scope)
    {
        for (String field : DATA)
        {
            if (scope.has(field))
            {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a provision's own period, if any, holds a time.
     *
     * @param scope the provision
     * @param now   the time
     * @return true if it does, or it has none; false if it can't be read
     */
    static boolean period(JsonNode scope, Instant now)
    {
        try
        {
            if (scope.hasNonNull("start")
                    && now.isBefore(Instant.parse(scope.get("start")
                            .asText())))
            {
                return false;
            }
            return !scope.hasNonNull("end") || now.isBefore(
                    Instant.parse(scope.get("end").asText()));
        }
        catch (DateTimeParseException unreadable)
        {
            return false;
        }
    }

    /**
     * What a reader may have of a record.
     *
     * @param whole        whether it may have none of it
     * @param denied       the entries a restriction holds back, each its
     *                     {@code fullUrl} or {@code Type/id}
     * @param only         for a closed record a permit opened in part, the
     *                     entries it opened; null for no such limit
     * @param part2        whether it is a Part 2 record opened by consent,
     *                     which goes with the refrain and the § 2.32
     *                     statement
     * @param restrictions the restrictions holding some of it back, each
     *                     {@code <id>/<version>}
     * @param overrides    the reader's override grants that opened what
     *                     would have been held back, by ID; empty for none
     * @param refrain      whether what is opened carries {@code
     *                     NORDSCLCDS}, as a grant on emergency treatment
     *                     asks (45 CFR 164.522(a)(1)(iv))
     * @param accessed     the restrictions in force covering the record
     *                     that don't apply to this reader, for its
     *                     purpose or as a recipient, each
     *                     {@code <id>/<version>}: the reader has what a
     *                     locked person's record holds, and a privacy
     *                     official is told ({@code restriction.accessed},
     *                     LOCKBOX.md §6.7)
     */
    record Decision(boolean whole, Set<String> denied, Set<String> only,
            boolean part2, List<String> restrictions, List<String> overrides,
            boolean refrain, List<String> accessed)
    {

        /**
         * Keeps the lists unchangeable.
         *
         * @param whole        as in the record, above
         * @param denied       as in the record, above
         * @param only         as in the record, above
         * @param part2        as in the record, above
         * @param restrictions as in the record, above
         * @param overrides    as in the record, above
         * @param refrain      as in the record, above
         * @param accessed     as in the record, above
         */
        Decision
        {
            denied = Set.copyOf(denied);
            only = only == null ? null : Set.copyOf(only);
            restrictions = List.copyOf(restrictions);
            overrides = List.copyOf(overrides);
            accessed = List.copyOf(accessed);
        }

        /**
         * Whether the reader gets the record as stored, unchanged.
         *
         * @return true if nothing is held back and nothing added
         */
        boolean clear()
        {
            return !whole && denied.isEmpty() && only == null && !part2
                    && overrides.isEmpty();
        }
    }

    /**
     * A restriction version covering a record.
     *
     * @param id          {@code <id>/<version>}
     * @param resolving   whether its matching hasn't finished
     * @param deny        a deny; false for a permit
     * @param basis       its basis
     * @param scope       its scope
     * @param effectiveAt when it took effect
     * @param endedAt     when it ended; null if it hasn't
     * @param resources   the entries it covers; null for all, or if they
     *                    can't be read
     * @param readable    whether they could be read
     */
    private record Covering(String id, boolean resolving, boolean deny,
            String basis, JsonNode scope, Instant effectiveAt,
            Instant endedAt, Set<String> resources, boolean readable)
    {

        /**
         * Whether it is in force at a time.
         *
         * @param now the time
         * @return true if it has taken effect and not ended, by its own
         *         dates and its provision's
         */
        boolean inForce(Instant now)
        {
            return (effectiveAt == null || !now.isBefore(effectiveAt))
                    && (endedAt == null || now.isBefore(endedAt))
                    && period(scope, now);
        }
    }
}
