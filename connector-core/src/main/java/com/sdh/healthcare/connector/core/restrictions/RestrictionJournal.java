/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * The lockbox's changes as the store's control log keeps them
 * (LOCKBOX.md §6.11): each version of a restriction the register took, its
 * Consent still sealed under the register's KEK, and each state of an
 * override grant. Text fields only, as the log takes them; no value of a
 * record, and nothing in the plain but what the register's plain columns
 * already hold.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RestrictionJournal
{

    /** What a list field's parts are joined by: never inside a part. */
    private static final String JOIN = "\n";

    /** Creates nothing: a holder of static methods. */
    private RestrictionJournal()
    {
    }

    /**
     * A version's name in the log: its restriction's name digested, so no
     * identifier goes into an object's name, and its version.
     *
     * @param id      the restriction's name
     * @param version the version
     * @return e.g. {@code r0123456789abcdef0123456789abcdef-v2}
     */
    public static String id(String id, int version)
    {
        byte[] digest;
        try
        {
            digest = MessageDigest.getInstance("SHA-256").digest(
                    id.getBytes(StandardCharsets.UTF_8));
        }
        catch (NoSuchAlgorithmException missing)
        {
            throw new IllegalStateException(missing);
        }
        return "r" + HexFormat.of().formatHex(digest, 0, 16) + "-v"
                + version;
    }

    /**
     * A version's name in the log, as {@link #id(String, int)}, with the
     * KEK its data key is wrapped under: a version moved to another KEK is
     * kept again as an entry of its own, since the log never replaces one
     * (KEYS.md §5). A restore takes the newest of a version's entries.
     *
     * @param id      the restriction's name
     * @param version the version
     * @param kekRef  the KEK it is wrapped under
     * @return e.g. {@code r0123456789abcdef0123456789abcdef-v2-k01234567}
     */
    public static String id(String id, int version, String kekRef)
    {
        byte[] digest;
        try
        {
            digest = MessageDigest.getInstance("SHA-256").digest(
                    kekRef.getBytes(StandardCharsets.UTF_8));
        }
        catch (NoSuchAlgorithmException missing)
        {
            throw new IllegalStateException(missing);
        }
        return id(id, version) + "-k" + HexFormat.of().formatHex(digest, 0,
                4);
    }

    /**
     * A grant's state's name in the log.
     *
     * @param grant the grant
     * @return e.g. {@code o<uuid>-active} or {@code o<uuid>-expired-reviewed}
     */
    public static String id(RestrictionOverrides.Override grant)
    {
        return "o" + grant.id() + "-" + RestrictionOverrides.journalState(
                grant).replace('+', '-');
    }

    /**
     * A version as the log's fields.
     *
     * @param kept the version
     * @return its fields
     */
    public static Map<String, String> fields(RestrictionRegister.Kept kept)
    {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("restriction", kept.id());
        fields.put("version", Integer.toString(kept.version()));
        fields.put("withdrawn", Boolean.toString(kept.withdrawn()));
        fields.put("kind", kept.kind());
        fields.put("basis", kept.basis());
        fields.put("subjectKeys", String.join(JOIN, kept.subjectKeys()));
        fields.put("scope", kept.scope());
        fields.put("consent", base64(kept.consent()));
        fields.put("consentLength", Integer.toString(kept.consentLength()));
        fields.put("consentDigest", kept.consentDigest());
        fields.put("sealId", kept.sealId().toString());
        fields.put("bdkWrapped", base64(kept.bdkWrapped()));
        fields.put("kekRef", kept.kekRef());
        fields.put("source", kept.source());
        fields.put("receivedBy", kept.receivedBy());
        fields.put("receivedAt", kept.receivedAt().toString());
        fields.put("effectiveAt", kept.effectiveAt().toString());
        put(fields, "endedAt", kept.endedAt());
        return fields;
    }

    /**
     * A version from the log's fields.
     *
     * @param fields its fields
     * @return the version
     * @throws IllegalArgumentException if a field is missing or malformed
     */
    public static RestrictionRegister.Kept kept(Map<String, String> fields)
    {
        try
        {
            String keys = required(fields, "subjectKeys");
            return new RestrictionRegister.Kept(required(fields,
                    "restriction"), Integer.parseInt(required(fields,
                            "version")), Boolean.parseBoolean(required(
                                    fields, "withdrawn")),
                    required(fields, "kind"), required(fields, "basis"),
                    keys.isEmpty() ? List.of() : List.of(keys.split(JOIN)),
                    required(fields, "scope"),
                    Base64.getDecoder().decode(required(fields, "consent")),
                    Integer.parseInt(required(fields, "consentLength")),
                    required(fields, "consentDigest"),
                    UUID.fromString(required(fields, "sealId")),
                    Base64.getDecoder().decode(required(fields,
                            "bdkWrapped")), required(fields, "kekRef"),
                    required(fields, "source"), required(fields,
                            "receivedBy"),
                    Instant.parse(required(fields, "receivedAt")),
                    Instant.parse(required(fields, "effectiveAt")),
                    instant(fields.get("endedAt")));
        }
        catch (RuntimeException malformed)
        {
            throw new IllegalArgumentException("A restriction the control"
                    + " log kept is malformed", malformed);
        }
    }

    /**
     * A grant's state as the log's fields.
     *
     * @param grant the grant
     * @return its fields
     */
    public static Map<String, String> fields(
            RestrictionOverrides.Override grant)
    {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("override", grant.id().toString());
        put(fields, "restriction", grant.restrictionId());
        fields.put("records", String.join(JOIN, grant.records()));
        fields.put("granteeKind", grant.grantee().wire());
        fields.put("grantee", grant.name());
        fields.put("ground", grant.ground().wire());
        put(fields, "basis", grant.basis());
        put(fields, "consentFrom", grant.consentFrom());
        fields.put("lengthMinutes", Long.toString(grant.length()
                .toMinutes()));
        fields.put("reason", grant.reason());
        fields.put("requestedBy", grant.requestedBy());
        fields.put("requestedAt", grant.requestedAt().toString());
        fields.put("approveBy", grant.approveBy().toString());
        fields.put("state", grant.state().wire());
        put(fields, "decidedBy", grant.decidedBy());
        put(fields, "decidedAt", grant.decidedAt());
        put(fields, "until", grant.until());
        put(fields, "endedBy", grant.endedBy());
        put(fields, "endedAt", grant.endedAt());
        put(fields, "reviewedBy", grant.reviewedBy());
        put(fields, "reviewedAt", grant.reviewedAt());
        return fields;
    }

    /**
     * A grant's state from the log's fields.
     *
     * @param fields its fields
     * @return the grant as it was then
     * @throws IllegalArgumentException if a field is missing or malformed
     */
    public static RestrictionOverrides.Override grant(
            Map<String, String> fields)
    {
        try
        {
            String records = required(fields, "records");
            return new RestrictionOverrides.Override(UUID.fromString(
                    required(fields, "override")), fields.get("restriction"),
                    records.isEmpty() ? List.of()
                            : List.of(records.split(JOIN)),
                    RestrictionOverrides.Grantee.of(required(fields,
                            "granteeKind")), required(fields, "grantee"),
                    OverrideGround.of(required(fields, "ground")),
                    fields.get("basis"), fields.get("consentFrom"),
                    Duration.ofMinutes(Long.parseLong(required(fields,
                            "lengthMinutes"))), required(fields, "reason"),
                    required(fields, "requestedBy"),
                    Instant.parse(required(fields, "requestedAt")),
                    Instant.parse(required(fields, "approveBy")),
                    RestrictionOverrides.State.of(required(fields, "state")),
                    fields.get("decidedBy"), instant(fields.get("decidedAt")),
                    instant(fields.get("until")), fields.get("endedBy"),
                    instant(fields.get("endedAt")), fields.get("reviewedBy"),
                    instant(fields.get("reviewedAt")));
        }
        catch (RuntimeException malformed)
        {
            throw new IllegalArgumentException("An override grant the"
                    + " control log kept is malformed", malformed);
        }
    }

    /**
     * How far a grant's state has gone, so of a grant's states in the log
     * the furthest is the one put back: asked, granted, ended; reviewed
     * after each.
     *
     * @param grant the grant's state
     * @return its rank
     */
    public static int rank(RestrictionOverrides.Override grant)
    {
        int rank = switch (grant.state())
        {
            case AWAITING_APPROVAL -> 0;
            case ACTIVE -> 2;
            default -> 4;
        };
        return grant.reviewedAt() == null ? rank : rank + 1;
    }

    /**
     * A field that must be there.
     *
     * @param fields the fields
     * @param name   its name
     * @return its value
     * @throws IllegalArgumentException if it isn't
     */
    private static String required(Map<String, String> fields, String name)
    {
        String value = fields.get(name);
        if (value == null)
        {
            throw new IllegalArgumentException("Missing: " + name);
        }
        return value;
    }

    /**
     * Puts a field if it has a value: the log keeps no empty ones.
     *
     * @param fields the fields
     * @param name   its name
     * @param value  its value; may be null
     */
    private static void put(Map<String, String> fields, String name,
            Object value)
    {
        if (value != null)
        {
            fields.put(name, value.toString());
        }
    }

    /**
     * Bytes as Base64.
     *
     * @param bytes the bytes
     * @return their text
     */
    private static String base64(byte[] bytes)
    {
        return Base64.getEncoder().encodeToString(bytes);
    }

    /**
     * A time from its text.
     *
     * @param text its ISO form; null for none
     * @return it; null for none
     */
    private static Instant instant(String text)
    {
        return text == null ? null : Instant.parse(text);
    }
}
