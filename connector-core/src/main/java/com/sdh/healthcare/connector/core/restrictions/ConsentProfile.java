/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.sdh.healthcare.connector.core.labels.LabelCodes;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The Consent profile the restrictions register takes (LOCKBOX.md §6.2):
 * reads a FHIR R4 {@code Consent} and gives the restriction it says, or the
 * reason it can't be carried out exactly. A Consent is taken when:
 * <ul>
 *   <li>its {@code status} is {@code active}, or {@code inactive} for a
 *       withdrawal, and its {@code scope} is {@code patient-privacy};</li>
 *   <li>it has an {@code identifier} with a system and value, which names
 *       the restriction across its versions, and a {@code category};</li>
 *   <li>its {@code patient} is a reference to a contained {@code Patient}
 *       holding every identifier the custodian knows for the person, each
 *       with its system, since matching is by identifier, exactly;</li>
 *   <li>its {@code policyRule} names a basis (R4's ppc-1 lets a
 *       {@code policy} stand in for it, which says no basis);</li>
 *   <li>its {@code provision} has a type, and nests provisions of the other
 *       type one level deep at most;</li>
 *   <li>each provision names only what the register can match: actions
 *       {@code access}, {@code use} and {@code disclose}; recipients
 *       ({@code IRCP}, {@code PRCP}) and sources ({@code AUT},
 *       {@code CST}) as Organizations or Devices by identifier; purposes
 *       from v3 ActReason; classes as FHIR resource types; codes as LOINC
 *       document types; security labels from the pinned lists; data as
 *       instances by identifier; periods it can read;</li>
 *   <li>an active one for care paid in full lists payment or health care
 *       operations as its purposes, and no other: all the law restricts,
 *       and no ground overrides it (45 CFR 164.522(a)(1)(vi)).</li>
 * </ul>
 * Anything else is refused, never applied loosely. A modifier extension
 * is refused, since its meaning can't be known. Other elements, such as
 * {@code meta.versionId}, are kept in the sealed Consent and don't change
 * what is matched: the register gives versions itself.
 * <p>
 * A date with no time is read in UTC: a start from the beginning of its
 * day, month or year, an end up to the beginning of the next.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ConsentProfile
{

    /** The largest Consent taken, in bytes. */
    public static final int MAX_BYTES = 64 * 1024;

    /** The most identifiers of the person taken. */
    public static final int MAX_IDENTIFIERS = 32;

    /** The most entries of a provision's list, or nested provisions. */
    public static final int MAX_ENTRIES = 64;

    /** The consent scope code system. */
    static final String SCOPE_SYSTEM =
            "http://terminology.hl7.org/CodeSystem/consentscope";

    /** The v3 ParticipationType system, which actor roles are from. */
    static final String PARTICIPATION_SYSTEM =
            "http://terminology.hl7.org/CodeSystem/v3-ParticipationType";

    /** The v3 ActReason system, which purposes of use are from. */
    static final String PURPOSE_SYSTEM =
            "http://terminology.hl7.org/CodeSystem/v3-ActReason";

    /**
     * The purposes a paid-in-full restriction may list: payment and health
     * care operations (45 CFR 164.522(a)(1)(vi)(A)).
     */
    static final Set<String> SELF_PAY_PURPOSES = Set.of(
            PURPOSE_SYSTEM + "|HPAYMT", PURPOSE_SYSTEM + "|HOPERAT");

    /** FHIR's resource types system, which classes are from. */
    static final String RESOURCE_TYPES_SYSTEM =
            "http://hl7.org/fhir/resource-types";

    /** LOINC, which document types are from. */
    static final String LOINC = "http://loinc.org";

    /** The actor roles naming a recipient. */
    private static final Set<String> RECIPIENT_ROLES = Set.of("IRCP",
            "PRCP");

    /** The actor roles naming a source. */
    private static final Set<String> SOURCE_ROLES = Set.of("AUT", "CST");

    /** The actions a restriction may limit. */
    private static final Set<String> ACTIONS = Set.of("access", "use",
            "disclose");

    /** The consent action system. */
    private static final String ACTION_SYSTEM =
            "http://terminology.hl7.org/CodeSystem/consentaction";

    /** A FHIR resource type's name. */
    private static final Pattern RESOURCE_TYPE =
            Pattern.compile("[A-Z][A-Za-z]{1,63}");

    /** A FHIR date or dateTime. */
    private static final Pattern DATE = Pattern.compile(
            "\\d{4}(-\\d{2}(-\\d{2}(T.+)?)?)?");

    /** Reads the Consent. */
    private static final JsonMapper JSON = JsonMapper.builder().build();

    /** Not instantiated. */
    private ConsentProfile()
    {
    }

    /**
     * What reading a Consent gave: the restriction, or why it was refused.
     *
     * @param restriction the restriction; null if refused
     * @param refusal     why it was refused; null if taken
     * @param at          where in the Consent, as a path of element names
     *                    and positions, never a value; null if taken
     */
    public record Outcome(Restriction restriction, ConsentRefusal refusal,
            String at)
    {

        /**
         * Whether the Consent was taken.
         *
         * @return true if so
         */
        public boolean taken()
        {
            return restriction != null;
        }
    }

    /**
     * Reads a Consent.
     *
     * @param consent the Consent, JSON in UTF-8
     * @return the restriction, or why it was refused
     */
    public static Outcome read(byte[] consent)
    {
        try
        {
            return new Outcome(restriction(consent), null, null);
        }
        catch (Refused refused)
        {
            return new Outcome(null, refused.reason, refused.at);
        }
    }

    /**
     * Reads a Consent into a restriction.
     *
     * @param consent the Consent
     * @return the restriction
     * @throws Refused if it can't be carried out exactly
     */
    private static Restriction restriction(byte[] consent) throws Refused
    {
        if (consent.length > MAX_BYTES)
        {
            throw new Refused(ConsentRefusal.TOO_LARGE, "Consent");
        }
        JsonNode root;
        try
        {
            root = JSON.readTree(consent);
        }
        catch (IOException unreadable)
        {
            throw new Refused(ConsentRefusal.NOT_JSON, "Consent");
        }
        if (root == null || !root.isObject())
        {
            throw new Refused(ConsentRefusal.NOT_JSON, "Consent");
        }
        if (!"Consent".equals(root.path("resourceType").asText(null)))
        {
            throw new Refused(ConsentRefusal.NOT_CONSENT,
                    "Consent.resourceType");
        }
        modifiers(root, "Consent");
        String id = identifier(root);
        String status = root.path("status").asText("");
        if (!"active".equals(status) && !"inactive".equals(status))
        {
            throw new Refused(ConsentRefusal.STATUS, "Consent.status");
        }
        if (!hasCoding(root.path("scope"), SCOPE_SYSTEM, "patient-privacy"))
        {
            throw new Refused(ConsentRefusal.SCOPE, "Consent.scope");
        }
        if (!root.path("category").isArray()
                || root.path("category").isEmpty())
        {
            throw new Refused(ConsentRefusal.NO_CATEGORY,
                    "Consent.category");
        }
        List<Restriction.Identifier> subject = patient(root);
        JsonNode provision = root.path("provision");
        if (!provision.isObject())
        {
            throw new Refused(ConsentRefusal.PROVISION_TYPE,
                    "Consent.provision");
        }
        Restriction.Provision read = provision(provision,
                "Consent.provision", 0);
        RestrictionBasis basis = basis(root, read.permit());
        boolean withdrawn = "inactive".equals(status);
        // A withdrawal is taken whatever it lists: it holds nothing back.
        if (basis == RestrictionBasis.HIPAA_164_522_PAID_IN_FULL
                && !withdrawn && (read.purposes().isEmpty()
                        || !SELF_PAY_PURPOSES.containsAll(read.purposes())))
        {
            throw new Refused(ConsentRefusal.SELF_PAY_PURPOSE,
                    "Consent.provision.purpose");
        }
        return new Restriction(id, basis, withdrawn, subject, read, consent);
    }

    /**
     * Refuses a modifier extension on an element.
     *
     * @param element the element
     * @param at      its path
     * @throws Refused if it has one
     */
    private static void modifiers(JsonNode element, String at)
            throws Refused
    {
        if (element.has("modifierExtension"))
        {
            throw new Refused(ConsentRefusal.MODIFIER_EXTENSION,
                    at + ".modifierExtension");
        }
    }

    /**
     * The Consent's identifier: the first with a system and value.
     *
     * @param root the Consent
     * @return {@code system|value}
     * @throws Refused if it has none
     */
    private static String identifier(JsonNode root) throws Refused
    {
        for (JsonNode each : root.path("identifier"))
        {
            String system = each.path("system").asText("");
            String value = each.path("value").asText("");
            if (!system.isBlank() && !value.isBlank())
            {
                return system.strip() + "|" + value.strip();
            }
        }
        throw new Refused(ConsentRefusal.NO_IDENTIFIER,
                "Consent.identifier");
    }

    /**
     * The person's identifiers, from the contained Patient the Consent's
     * patient refers to.
     *
     * @param root the Consent
     * @return the identifiers, each once
     * @throws Refused if there is no such Patient, or an identifier lacks
     *                 its system
     */
    private static List<Restriction.Identifier> patient(JsonNode root)
            throws Refused
    {
        JsonNode reference = root.path("patient");
        if (!reference.isObject())
        {
            throw new Refused(ConsentRefusal.NO_PATIENT, "Consent.patient");
        }
        String local = reference.path("reference").asText("");
        if (!local.startsWith("#") || local.length() < 2)
        {
            throw new Refused(ConsentRefusal.PATIENT_NOT_CONTAINED,
                    "Consent.patient.reference");
        }
        JsonNode patient = null;
        int index = 0;
        for (JsonNode contained : root.path("contained"))
        {
            if ("Patient".equals(contained.path("resourceType").asText(null))
                    && local.substring(1).equals(
                            contained.path("id").asText(null)))
            {
                patient = contained;
                break;
            }
            index++;
        }
        if (patient == null)
        {
            throw new Refused(ConsentRefusal.PATIENT_NOT_CONTAINED,
                    "Consent.patient.reference");
        }
        String at = "Consent.contained[" + index + "]";
        modifiers(patient, at);
        JsonNode identifiers = patient.path("identifier");
        if (!identifiers.isArray() || identifiers.isEmpty())
        {
            throw new Refused(ConsentRefusal.NO_PATIENT_IDENTIFIER,
                    at + ".identifier");
        }
        if (identifiers.size() > MAX_IDENTIFIERS)
        {
            throw new Refused(ConsentRefusal.TOO_MANY, at + ".identifier");
        }
        List<Restriction.Identifier> found = new ArrayList<>();
        for (int i = 0; i < identifiers.size(); i++)
        {
            Restriction.Identifier identifier = identifier(
                    identifiers.get(i), at + ".identifier[" + i + "]");
            if (!found.contains(identifier))
            {
                found.add(identifier);
            }
        }
        return found;
    }

    /**
     * An identifier with its system and value.
     *
     * @param identifier the identifier
     * @param at         its path
     * @return it
     * @throws Refused if it lacks either
     */
    private static Restriction.Identifier identifier(JsonNode identifier,
            String at) throws Refused
    {
        String system = identifier.path("system").asText("");
        String value = identifier.path("value").asText("");
        if (system.isBlank() || value.isBlank())
        {
            throw new Refused(ConsentRefusal.IDENTIFIER_WITHOUT_SYSTEM, at);
        }
        return new Restriction.Identifier(system.strip(), value.strip());
    }

    /**
     * The basis the policy rule names for the provision's type.
     *
     * @param root   the Consent
     * @param permit true if the provision permits
     * @return the basis
     * @throws Refused if there is no policy rule, or it names no basis or
     *                 two
     */
    private static RestrictionBasis basis(JsonNode root, boolean permit)
            throws Refused
    {
        JsonNode codings = root.path("policyRule").path("coding");
        if (!codings.isArray() || codings.isEmpty())
        {
            throw new Refused(ConsentRefusal.NO_POLICY_RULE,
                    "Consent.policyRule");
        }
        RestrictionBasis found = null;
        for (JsonNode coding : codings)
        {
            Optional<RestrictionBasis> basis = RestrictionBasis.of(
                    coding.path("system").asText(""),
                    coding.path("code").asText(""), permit);
            if (basis.isPresent())
            {
                if (found != null && found != basis.get())
                {
                    throw new Refused(ConsentRefusal.UNKNOWN_BASIS,
                            "Consent.policyRule");
                }
                found = basis.get();
            }
        }
        if (found == null)
        {
            throw new Refused(ConsentRefusal.UNKNOWN_BASIS,
                    "Consent.policyRule");
        }
        return found;
    }

    /**
     * Reads a provision and those nested in it.
     *
     * @param provision the provision
     * @param at        its path
     * @param depth     0 for the Consent's own, 1 for one nested in it
     * @return it
     * @throws Refused if it can't be carried out exactly
     */
    private static Restriction.Provision provision(JsonNode provision,
            String at, int depth) throws Refused
    {
        modifiers(provision, at);
        String type = provision.path("type").asText("");
        if (!"deny".equals(type) && !"permit".equals(type))
        {
            throw new Refused(ConsentRefusal.PROVISION_TYPE, at + ".type");
        }
        boolean permit = "permit".equals(type);
        Instant[] period = period(provision.path("period"),
                at + ".period");
        Instant[] data = period(provision.path("dataPeriod"),
                at + ".dataPeriod");
        List<Restriction.Actor> recipients = new ArrayList<>();
        List<Restriction.Actor> sources = new ArrayList<>();
        actors(provision.path("actor"), at + ".actor", recipients, sources);
        List<Restriction.Provision> exceptions = new ArrayList<>();
        JsonNode nested = provision.path("provision");
        if (nested.isArray() && !nested.isEmpty())
        {
            if (depth > 0)
            {
                throw new Refused(ConsentRefusal.NESTED_TOO_DEEP,
                        at + ".provision");
            }
            limit(nested, at + ".provision");
            for (int i = 0; i < nested.size(); i++)
            {
                String inner = at + ".provision[" + i + "]";
                Restriction.Provision exception = provision(nested.get(i),
                        inner, depth + 1);
                if (exception.permit() == permit)
                {
                    throw new Refused(ConsentRefusal.NESTED_SAME_TYPE,
                            inner + ".type");
                }
                exceptions.add(exception);
            }
        }
        return new Restriction.Provision(permit, period[0], period[1],
                data[0], data[1],
                classes(provision.path("class"), at + ".class"),
                codes(provision.path("code"), at + ".code"),
                purposes(provision.path("purpose"), at + ".purpose"),
                recipients, sources,
                labels(provision.path("securityLabel"),
                        at + ".securityLabel"),
                documents(provision.path("data"), at + ".data"),
                actions(provision.path("action"), at + ".action"),
                exceptions);
    }

    /**
     * Refuses a list longer than the register takes.
     *
     * @param list the list
     * @param at   its path
     * @throws Refused if it is too long
     */
    private static void limit(JsonNode list, String at) throws Refused
    {
        if (list.size() > MAX_ENTRIES)
        {
            throw new Refused(ConsentRefusal.TOO_MANY, at);
        }
    }

    /**
     * The actions a provision names.
     *
     * @param actions its actions, CodeableConcepts
     * @param at      their path
     * @return the codes; empty for all
     * @throws Refused if one is another action
     */
    private static List<String> actions(JsonNode actions, String at)
            throws Refused
    {
        limit(actions, at);
        List<String> found = new ArrayList<>();
        for (int i = 0; i < actions.size(); i++)
        {
            String code = only(actions.get(i), ACTION_SYSTEM);
            if (code == null || !ACTIONS.contains(code))
            {
                throw new Refused(ConsentRefusal.ACTION, at + "[" + i + "]");
            }
            if (!found.contains(code))
            {
                found.add(code);
            }
        }
        return found;
    }

    /**
     * Sorts a provision's actors into recipients and sources.
     *
     * @param actors     its actors
     * @param at         their path
     * @param recipients takes the recipients
     * @param sources    takes the sources
     * @throws Refused if an actor's role or reference can't be matched
     */
    private static void actors(JsonNode actors, String at,
            List<Restriction.Actor> recipients,
            List<Restriction.Actor> sources) throws Refused
    {
        limit(actors, at);
        for (int i = 0; i < actors.size(); i++)
        {
            String each = at + "[" + i + "]";
            JsonNode actor = actors.get(i);
            String role = only(actor.path("role"), PARTICIPATION_SYSTEM);
            boolean recipient = role != null && RECIPIENT_ROLES.contains(role);
            if (!recipient && (role == null || !SOURCE_ROLES.contains(role)))
            {
                throw new Refused(ConsentRefusal.ACTOR_ROLE, each + ".role");
            }
            JsonNode reference = actor.path("reference");
            String type = reference.path("type").asText("");
            if (!"Organization".equals(type) && !"Device".equals(type)
                    || !reference.path("identifier").isObject())
            {
                throw new Refused(ConsentRefusal.ACTOR_REFERENCE,
                        each + ".reference");
            }
            Restriction.Identifier identifier;
            try
            {
                identifier = identifier(reference.path("identifier"),
                        each + ".reference.identifier");
            }
            catch (Refused missing)
            {
                throw new Refused(ConsentRefusal.ACTOR_REFERENCE,
                        each + ".reference.identifier");
            }
            (recipient ? recipients : sources).add(
                    new Restriction.Actor(type, identifier));
        }
    }

    /**
     * A provision's purposes of use.
     *
     * @param purposes its purposes, Codings
     * @param at       their path
     * @return {@code system|code} each
     * @throws Refused if one isn't from v3 ActReason
     */
    private static List<String> purposes(JsonNode purposes, String at)
            throws Refused
    {
        return codings(purposes, at, ConsentRefusal.PURPOSE, PURPOSE_SYSTEM);
    }

    /**
     * A provision's classes: FHIR resource types.
     *
     * @param classes its classes, Codings
     * @param at      their path
     * @return the type names
     * @throws Refused if one isn't a resource type
     */
    private static List<String> classes(JsonNode classes, String at)
            throws Refused
    {
        List<String> found = new ArrayList<>();
        for (String each : codings(classes, at, ConsentRefusal.CLASS,
                RESOURCE_TYPES_SYSTEM))
        {
            String type = each.substring(each.indexOf('|') + 1);
            if (!RESOURCE_TYPE.matcher(type).matches())
            {
                throw new Refused(ConsentRefusal.CLASS, at);
            }
            found.add(type);
        }
        return found;
    }

    /**
     * A provision's codes: LOINC document types.
     *
     * @param codes its codes, CodeableConcepts
     * @param at    their path
     * @return {@code system|code} each
     * @throws Refused if one isn't LOINC
     */
    private static List<String> codes(JsonNode codes, String at)
            throws Refused
    {
        limit(codes, at);
        List<String> found = new ArrayList<>();
        for (int i = 0; i < codes.size(); i++)
        {
            String code = only(codes.get(i), LOINC);
            if (code == null)
            {
                throw new Refused(ConsentRefusal.CODE, at + "[" + i + "]");
            }
            String text = LOINC + "|" + code;
            if (!found.contains(text))
            {
                found.add(text);
            }
        }
        return found;
    }

    /**
     * A provision's security labels, each in the pinned lists.
     *
     * @param labels its labels, Codings
     * @param at     their path
     * @return {@code system|code} each
     * @throws Refused if one isn't in the pinned lists
     */
    private static List<String> labels(JsonNode labels, String at)
            throws Refused
    {
        limit(labels, at);
        List<String> found = new ArrayList<>();
        for (int i = 0; i < labels.size(); i++)
        {
            JsonNode label = labels.get(i);
            String system = label.path("system").asText("");
            String code = label.path("code").asText("");
            boolean known = LabelCodes.CONFIDENTIALITY_SYSTEM.equals(system)
                    ? LabelCodes.confidentiality(code)
                    : LabelCodes.ACT_CODE_SYSTEM.equals(system)
                            && (LabelCodes.sensitivity(code)
                                    || LabelCodes.policy(code)
                                    || LabelCodes.handling(code));
            if (!known)
            {
                throw new Refused(ConsentRefusal.SECURITY_LABEL,
                        at + "[" + i + "]");
            }
            String text = system + "|" + code;
            if (!found.contains(text))
            {
                found.add(text);
            }
        }
        return found;
    }

    /**
     * A provision's data: specific documents, each an instance named by
     * the source's own identifier.
     *
     * @param data its data
     * @param at   their path
     * @return the identifiers
     * @throws Refused if one isn't an instance by identifier
     */
    private static List<Restriction.Identifier> documents(JsonNode data,
            String at) throws Refused
    {
        limit(data, at);
        List<Restriction.Identifier> found = new ArrayList<>();
        for (int i = 0; i < data.size(); i++)
        {
            String each = at + "[" + i + "]";
            JsonNode entry = data.get(i);
            JsonNode identifier = entry.path("reference").path("identifier");
            if (!"instance".equals(entry.path("meaning").asText(""))
                    || !identifier.isObject())
            {
                throw new Refused(ConsentRefusal.DATA, each);
            }
            Restriction.Identifier document;
            try
            {
                document = identifier(identifier, each);
            }
            catch (Refused missing)
            {
                throw new Refused(ConsentRefusal.DATA, each);
            }
            if (!found.contains(document))
            {
                found.add(document);
            }
        }
        return found;
    }

    /**
     * Codings, each from one system.
     *
     * @param codings the Codings
     * @param at      their path
     * @param reason  the refusal if one is from another system
     * @param system  the system
     * @return {@code system|code} each, once
     * @throws Refused if one is from another system or has no code
     */
    private static List<String> codings(JsonNode codings, String at,
            ConsentRefusal reason, String system) throws Refused
    {
        limit(codings, at);
        List<String> found = new ArrayList<>();
        for (int i = 0; i < codings.size(); i++)
        {
            JsonNode coding = codings.get(i);
            String code = coding.path("code").asText("");
            if (!system.equals(coding.path("system").asText(""))
                    || code.isBlank())
            {
                throw new Refused(reason, at + "[" + i + "]");
            }
            String text = system + "|" + code.strip();
            if (!found.contains(text))
            {
                found.add(text);
            }
        }
        return found;
    }

    /**
     * The code of a CodeableConcept whose codings are all from one system
     * and agree.
     *
     * @param concept the CodeableConcept
     * @param system  the system
     * @return the code; null if it has none, or one from another system,
     *         or two that differ
     */
    private static String only(JsonNode concept, String system)
    {
        String found = null;
        JsonNode codings = concept.path("coding");
        if (!codings.isArray() || codings.isEmpty())
        {
            return null;
        }
        for (JsonNode coding : codings)
        {
            String code = coding.path("code").asText("");
            if (!system.equals(coding.path("system").asText(""))
                    || code.isBlank()
                    || found != null && !found.equals(code))
            {
                return null;
            }
            found = code;
        }
        return found;
    }

    /**
     * Whether a CodeableConcept has a coding.
     *
     * @param concept the CodeableConcept
     * @param system  the coding's system
     * @param code    its code
     * @return true if one of its codings is that
     */
    private static boolean hasCoding(JsonNode concept, String system,
            String code)
    {
        for (JsonNode coding : concept.path("coding"))
        {
            if (system.equals(coding.path("system").asText(""))
                    && code.equals(coding.path("code").asText("")))
            {
                return true;
            }
        }
        return false;
    }

    /**
     * A Period's start and end.
     *
     * @param period the Period; missing for none
     * @param at     its path
     * @return the start and end; either null where not given
     * @throws Refused if either can't be read, or the end isn't after the
     *                 start
     */
    private static Instant[] period(JsonNode period, String at)
            throws Refused
    {
        if (period.isMissingNode() || period.isNull())
        {
            return new Instant[2];
        }
        Instant start = time(period.path("start"), false, at + ".start");
        Instant end = time(period.path("end"), true, at + ".end");
        if (start != null && end != null && !end.isAfter(start))
        {
            throw new Refused(ConsentRefusal.PERIOD, at);
        }
        return new Instant[] {start, end};
    }

    /**
     * A FHIR dateTime as an instant: a partial one from the start of its
     * day, month or year in UTC, or as an end, up to the start of the next.
     *
     * @param value the dateTime; missing for none
     * @param end   true if it ends a period
     * @param at    its path
     * @return the instant; null if not given
     * @throws Refused if it can't be read
     */
    private static Instant time(JsonNode value, boolean end, String at)
            throws Refused
    {
        if (value.isMissingNode() || value.isNull())
        {
            return null;
        }
        String text = value.asText("");
        if (!DATE.matcher(text).matches())
        {
            throw new Refused(ConsentRefusal.PERIOD, at);
        }
        try
        {
            if (text.length() == 4)
            {
                int year = Integer.parseInt(text);
                return LocalDate.of(end ? year + 1 : year, 1, 1)
                        .atStartOfDay(ZoneOffset.UTC).toInstant();
            }
            if (text.length() == 7)
            {
                YearMonth month = YearMonth.parse(text);
                return (end ? month.plusMonths(1) : month).atDay(1)
                        .atStartOfDay(ZoneOffset.UTC).toInstant();
            }
            if (text.length() == 10)
            {
                LocalDate day = LocalDate.parse(text);
                return (end ? day.plusDays(1) : day)
                        .atStartOfDay(ZoneOffset.UTC).toInstant();
            }
            return OffsetDateTime.parse(text).toInstant();
        }
        catch (DateTimeParseException | NumberFormatException unreadable)
        {
            throw new Refused(ConsentRefusal.PERIOD, at);
        }
    }

    /**
     * A Consent refused, with where.
     */
    private static final class Refused extends Exception
    {

        /** Serial form, not used. */
        private static final long serialVersionUID = 1L;

        /** Why. */
        private final transient ConsentRefusal reason;

        /** Where in the Consent. */
        private final String at;

        /**
         * Refuses a Consent.
         *
         * @param reason why
         * @param at     where in it
         */
        Refused(ConsentRefusal reason, String at)
        {
            super(reason.code(), null, false, false);
            this.reason = reason;
            this.at = at;
        }
    }
}
