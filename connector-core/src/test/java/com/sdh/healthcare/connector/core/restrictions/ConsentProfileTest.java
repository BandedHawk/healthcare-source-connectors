/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link ConsentProfile}: the Consents the register takes, and one
 * refused for each reason (LOCKBOX.md §9, LB1).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ConsentProfileTest
{

    /** Builds the Consents. */
    static final JsonMapper JSON = JsonMapper.builder().build();

    /** The reasons a test below refuses for, to check every one is. */
    static final Set<ConsentRefusal> TRIED =
            EnumSet.noneOf(ConsentRefusal.class);

    /** Creates the tests. */
    ConsentProfileTest()
    {
    }

    /**
     * A lockbox Consent the register takes: PHIPA, the person's health card
     * and an MRN, denying disclosure to one organization of their lab
     * results for treatment, with an exception for one reader.
     *
     * @return the Consent
     */
    static ObjectNode lockbox()
    {
        ObjectNode consent = JSON.createObjectNode();
        consent.put("resourceType", "Consent");
        ObjectNode patient = consent.putArray("contained").addObject();
        patient.put("resourceType", "Patient").put("id", "p");
        ArrayNode ids = patient.putArray("identifier");
        ids.addObject().put("system",
                "https://fhir.infoway-inforoute.ca/NamingSystem/"
                + "ca-on-patient-hcn").put("value", "9876543225");
        ids.addObject().put("system", "urn:oid:2.16.840.1.113883.19.5")
                .put("value", "MRN-1");
        consent.putArray("identifier").addObject()
                .put("system", "urn:ietf:rfc:3986")
                .put("value", "urn:uuid:7a3b6c58-1f0e-4bde-9c1a-0d5ef1c2a9b4");
        consent.put("status", "active");
        coding(consent.putObject("scope"),
                ConsentProfile.SCOPE_SYSTEM, "patient-privacy");
        coding(consent.putArray("category").addObject(), "http://loinc.org",
                "59284-0");
        consent.putObject("patient").put("reference", "#p");
        coding(consent.putObject("policyRule"), RestrictionBasis.SYSTEM,
                "ontario-phipa");
        ObjectNode provision = consent.putObject("provision");
        provision.put("type", "deny");
        provision.putObject("period").put("start", "2026-12-01");
        coding(provision.putArray("action").addObject(),
                "http://terminology.hl7.org/CodeSystem/consentaction",
                "disclose");
        ObjectNode actor = provision.putArray("actor").addObject();
        coding(actor.putObject("role"), ConsentProfile.PARTICIPATION_SYSTEM,
                "IRCP");
        actor.putObject("reference").put("type", "Organization")
                .putObject("identifier").put("system", "urn:oid:1.2.3")
                .put("value", "clinic");
        provision.putArray("purpose").addObject()
                .put("system", ConsentProfile.PURPOSE_SYSTEM)
                .put("code", "TREAT");
        provision.putArray("class").addObject()
                .put("system", ConsentProfile.RESOURCE_TYPES_SYSTEM)
                .put("code", "Observation");
        ObjectNode except = provision.putArray("provision").addObject();
        except.put("type", "permit");
        ObjectNode reader = except.putArray("actor").addObject();
        coding(reader.putObject("role"), ConsentProfile.PARTICIPATION_SYSTEM,
                "PRCP");
        reader.putObject("reference").put("type", "Device")
                .putObject("identifier").put("system", "urn:sdh:reader")
                .put("value", "oncall");
        return consent;
    }

    /**
     * Gives a CodeableConcept one coding.
     *
     * @param concept the concept
     * @param system  the coding's system
     * @param code    its code
     */
    static void coding(ObjectNode concept, String system, String code)
    {
        concept.putArray("coding").addObject().put("system", system)
                .put("code", code);
    }

    /**
     * Sets the purposes a Consent's provision lists.
     *
     * @param consent the Consent
     * @param codes   the v3 ActReason codes; none for no purpose
     */
    static void purposes(ObjectNode consent, String... codes)
    {
        ObjectNode provision = (ObjectNode) consent.path("provision");
        provision.remove("purpose");
        for (String code : codes)
        {
            provision.withArray("purpose").addObject()
                    .put("system", ConsentProfile.PURPOSE_SYSTEM)
                    .put("code", code);
        }
    }

    /**
     * A paid-in-full restriction is taken only for payment and health care
     * operations (45 CFR 164.522(a)(1)(vi)): with no purpose, or with
     * treatment, it would keep the record from care, with no override. A
     * withdrawal of one is always taken, and other bases may list any.
     */
    @Test
    void limitsPaidInFullToPaymentAndOperations()
    {
        ObjectNode paid = lockbox();
        coding((ObjectNode) paid.path("policyRule"),
                RestrictionBasis.POLICY_CODES_SYSTEM, "hipaa-self-pay");
        for (String[] taken : new String[][] {{"HPAYMT"}, {"HOPERAT"},
            {"HPAYMT", "HOPERAT"}})
        {
            purposes(paid, taken);
            assertThat(read(paid).taken()).isTrue();
        }
        for (String[] refused : new String[][] {{}, {"TREAT"},
            {"HPAYMT", "TREAT"}, {"ETREAT"}})
        {
            purposes(paid, refused);
            paid.put("status", "active");
            assertThat(read(paid).refusal())
                    .isEqualTo(ConsentRefusal.SELF_PAY_PURPOSE);
            assertThat(read(paid).at())
                    .isEqualTo("Consent.provision.purpose");
            TRIED.add(ConsentRefusal.SELF_PAY_PURPOSE);
            paid.put("status", "inactive");
            assertThat(read(paid).taken()).isTrue();
        }

        ObjectNode agreed = lockbox();
        coding((ObjectNode) agreed.path("policyRule"),
                RestrictionBasis.ACT_CODE_SYSTEM, "HIPAAConsent");
        purposes(agreed);
        assertThat(read(agreed).taken()).isTrue();
    }

    /**
     * Reads a Consent.
     *
     * @param consent the Consent
     * @return what the profile gave
     */
    static ConsentProfile.Outcome read(ObjectNode consent)
    {
        return ConsentProfile.read(consent.toString()
                .getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Checks a changed lockbox Consent is refused for a reason, at a place.
     *
     * @param reason the reason
     * @param at     where
     * @param change the change
     */
    static void refused(ConsentRefusal reason, String at,
            Consumer<ObjectNode> change)
    {
        ObjectNode consent = lockbox();
        change.accept(consent);
        ConsentProfile.Outcome outcome = read(consent);
        assertThat(outcome.taken()).as(reason.code()).isFalse();
        assertThat(outcome.refusal()).isEqualTo(reason);
        assertThat(outcome.at()).isEqualTo(at);
        TRIED.add(reason);
    }

    /** A lockbox Consent is taken, with what the register keeps. */
    @Test
    void takesALockbox()
    {
        ConsentProfile.Outcome outcome = read(lockbox());

        assertThat(outcome.taken()).isTrue();
        Restriction restriction = outcome.restriction();
        assertThat(restriction.id()).isEqualTo("urn:ietf:rfc:3986|urn:uuid:"
                + "7a3b6c58-1f0e-4bde-9c1a-0d5ef1c2a9b4");
        assertThat(restriction.basis())
                .isEqualTo(RestrictionBasis.ONTARIO_PHIPA);
        assertThat(restriction.withdrawn()).isFalse();
        assertThat(restriction.subject()).extracting(
                Restriction.Identifier::system).containsExactly(
                        "https://fhir.infoway-inforoute.ca/NamingSystem/"
                        + "ca-on-patient-hcn",
                        "urn:oid:2.16.840.1.113883.19.5");
        Restriction.Provision provision = restriction.provision();
        assertThat(provision.permit()).isFalse();
        assertThat(provision.start())
                .isEqualTo(Instant.parse("2026-12-01T00:00:00Z"));
        assertThat(provision.end()).isNull();
        assertThat(provision.actions()).containsExactly("disclose");
        assertThat(provision.recipients()).containsExactly(
                new Restriction.Actor("Organization",
                        new Restriction.Identifier("urn:oid:1.2.3",
                                "clinic")));
        assertThat(provision.purposes()).containsExactly(
                ConsentProfile.PURPOSE_SYSTEM + "|TREAT");
        assertThat(provision.classes()).containsExactly("Observation");
        assertThat(provision.exceptions()).singleElement().satisfies(
                exception ->
                {
                    assertThat(exception.permit()).isTrue();
                    assertThat(exception.recipients()).extracting(
                            Restriction.Actor::type).containsExactly(
                                    "Device");
                });
        assertThat(restriction.toString()).doesNotContain("9876543225")
                .doesNotContain("MRN-1");
    }

    /** An inactive Consent withdraws; an end date ends at the next day. */
    @Test
    void readsAWithdrawalAndADateEnd()
    {
        ObjectNode consent = lockbox();
        consent.put("status", "inactive");
        ((ObjectNode) consent.path("provision").path("period"))
                .put("end", "2027-01-31");

        Restriction restriction = read(consent).restriction();

        assertThat(restriction.withdrawn()).isTrue();
        assertThat(restriction.provision().end())
                .isEqualTo(Instant.parse("2027-02-01T00:00:00Z"));
    }

    /**
     * A Part 2 consent is a permit; the same rule on a deny is a § 2.26
     * restriction; paid in full takes HL7's two codes; a consent directive
     * is a permit only.
     */
    @Test
    void tellsTheBasisFromTheRuleAndType()
    {
        ObjectNode permit = lockbox();
        coding((ObjectNode) permit.path("policyRule"),
                RestrictionBasis.ACT_CODE_SYSTEM, "42CFRPart2");
        ((ObjectNode) permit.path("provision")).put("type", "permit");
        ((ObjectNode) permit.path("provision").path("provision").get(0))
                .put("type", "deny");
        assertThat(read(permit).restriction().basis())
                .isEqualTo(RestrictionBasis.PART2_CONSENT);

        ObjectNode deny = lockbox();
        coding((ObjectNode) deny.path("policyRule"),
                RestrictionBasis.ACT_CODE_SYSTEM, "42CFRPart2");
        assertThat(read(deny).restriction().basis())
                .isEqualTo(RestrictionBasis.PART2_2_26);

        for (List<String> rule : List.of(
                List.of(RestrictionBasis.POLICY_CODES_SYSTEM,
                        "hipaa-self-pay"),
                List.of(RestrictionBasis.ACT_CODE_SYSTEM, "HIPAASelfPay")))
        {
            ObjectNode paid = lockbox();
            coding((ObjectNode) paid.path("policyRule"), rule.get(0),
                    rule.get(1));
            purposes(paid, "HPAYMT");
            assertThat(read(paid).restriction().basis())
                    .isEqualTo(RestrictionBasis.HIPAA_164_522_PAID_IN_FULL);
        }

        ObjectNode directive = lockbox();
        coding((ObjectNode) directive.path("policyRule"),
                RestrictionBasis.SYSTEM, "consent-directive");
        ((ObjectNode) directive.path("provision")).put("type", "permit");
        ((ObjectNode) directive.path("provision").path("provision").get(0))
                .put("type", "deny");
        assertThat(read(directive).restriction().basis())
                .isEqualTo(RestrictionBasis.CONSENT_DIRECTIVE);
        ((ObjectNode) directive.path("provision")).put("type", "deny");
        ((ObjectNode) directive.path("provision").path("provision").get(0))
                .put("type", "permit");
        assertThat(read(directive).refusal())
                .isEqualTo(ConsentRefusal.UNKNOWN_BASIS);
    }

    /** A specific document, a data period and a security label are read. */
    @Test
    void readsDocumentsDataPeriodsAndLabels()
    {
        ObjectNode consent = lockbox();
        ObjectNode provision = (ObjectNode) consent.path("provision");
        provision.putArray("data").addObject().put("meaning", "instance")
                .putObject("reference").putObject("identifier")
                .put("system", "urn:oid:2.16.840.1.113883.19.5.99")
                .put("value", "doc-1");
        provision.putObject("dataPeriod").put("start", "2020")
                .put("end", "2021-06");
        provision.putArray("securityLabel").addObject()
                .put("system", "http://terminology.hl7.org/CodeSystem/"
                        + "v3-ActCode").put("code", "HIV");
        provision.putArray("code").addObject().putArray("coding")
                .addObject().put("system", "http://loinc.org")
                .put("code", "34133-9");

        Restriction.Provision read = read(consent).restriction().provision();

        assertThat(read.documents()).containsExactly(
                new Restriction.Identifier(
                        "urn:oid:2.16.840.1.113883.19.5.99", "doc-1"));
        assertThat(read.dataStart())
                .isEqualTo(Instant.parse("2020-01-01T00:00:00Z"));
        assertThat(read.dataEnd())
                .isEqualTo(Instant.parse("2021-07-01T00:00:00Z"));
        assertThat(read.labels()).containsExactly(
                "http://terminology.hl7.org/CodeSystem/v3-ActCode|HIV");
        assertThat(read.codes()).containsExactly("http://loinc.org|34133-9");
    }

    /** What isn't a Consent, or isn't one the register can name. */
    @Test
    void refusesWhatIsntAConsentItCanName()
    {
        assertThat(ConsentProfile.read("[]".getBytes(
                StandardCharsets.UTF_8)).refusal())
                .isEqualTo(ConsentRefusal.NOT_JSON);
        assertThat(ConsentProfile.read("{".getBytes(
                StandardCharsets.UTF_8)).refusal())
                .isEqualTo(ConsentRefusal.NOT_JSON);
        TRIED.add(ConsentRefusal.NOT_JSON);
        assertThat(ConsentProfile.read(
                new byte[ConsentProfile.MAX_BYTES + 1]).refusal())
                .isEqualTo(ConsentRefusal.TOO_LARGE);
        TRIED.add(ConsentRefusal.TOO_LARGE);
        refused(ConsentRefusal.NOT_CONSENT, "Consent.resourceType",
                c -> c.put("resourceType", "Patient"));
        refused(ConsentRefusal.MODIFIER_EXTENSION,
                "Consent.modifierExtension",
                c -> c.putArray("modifierExtension").addObject()
                        .put("url", "urn:x"));
        refused(ConsentRefusal.NO_IDENTIFIER, "Consent.identifier",
                c -> ((ObjectNode) c.path("identifier").get(0))
                        .remove("system"));
        refused(ConsentRefusal.STATUS, "Consent.status",
                c -> c.put("status", "proposed"));
        refused(ConsentRefusal.SCOPE, "Consent.scope",
                c -> coding((ObjectNode) c.path("scope"),
                        ConsentProfile.SCOPE_SYSTEM, "research"));
        refused(ConsentRefusal.NO_CATEGORY, "Consent.category",
                c -> c.remove("category"));
    }

    /** A patient the register can't match exactly. */
    @Test
    void refusesAPatientItCantMatch()
    {
        refused(ConsentRefusal.NO_PATIENT, "Consent.patient",
                c -> c.remove("patient"));
        refused(ConsentRefusal.PATIENT_NOT_CONTAINED,
                "Consent.patient.reference",
                c -> ((ObjectNode) c.path("patient"))
                        .put("reference", "Patient/123"));
        refused(ConsentRefusal.PATIENT_NOT_CONTAINED,
                "Consent.patient.reference",
                c -> ((ObjectNode) c.path("patient"))
                        .put("reference", "#other"));
        refused(ConsentRefusal.MODIFIER_EXTENSION,
                "Consent.contained[0].modifierExtension",
                c -> ((ObjectNode) c.path("contained").get(0))
                        .putArray("modifierExtension").addObject());
        refused(ConsentRefusal.NO_PATIENT_IDENTIFIER,
                "Consent.contained[0].identifier",
                c -> ((ObjectNode) c.path("contained").get(0))
                        .remove("identifier"));
        refused(ConsentRefusal.IDENTIFIER_WITHOUT_SYSTEM,
                "Consent.contained[0].identifier[1]",
                c -> ((ObjectNode) c.path("contained").get(0)
                        .path("identifier").get(1)).remove("system"));
        refused(ConsentRefusal.TOO_MANY, "Consent.contained[0].identifier",
                c ->
                {
                    ArrayNode ids = (ArrayNode) c.path("contained").get(0)
                            .path("identifier");
                    for (int i = 0; i < ConsentProfile.MAX_IDENTIFIERS; i++)
                    {
                        ids.addObject().put("system", "urn:x")
                                .put("value", "v" + i);
                    }
                });
    }

    /** A basis the register doesn't know, or a provision it can't read. */
    @Test
    void refusesAnUnknownBasisOrProvision()
    {
        refused(ConsentRefusal.NO_POLICY_RULE, "Consent.policyRule",
                c -> c.remove("policyRule"));
        refused(ConsentRefusal.UNKNOWN_BASIS, "Consent.policyRule",
                c -> coding((ObjectNode) c.path("policyRule"),
                        RestrictionBasis.POLICY_CODES_SYSTEM,
                        "hipaa-restrictions"));
        refused(ConsentRefusal.UNKNOWN_BASIS, "Consent.policyRule",
                c -> ((ArrayNode) c.path("policyRule").path("coding"))
                        .addObject().put("system",
                                RestrictionBasis.ACT_CODE_SYSTEM)
                        .put("code", "HIPAAConsent"));
        refused(ConsentRefusal.UNKNOWN_BASIS, "Consent.policyRule",
                c ->
                {
                    ((ObjectNode) c.path("provision")).put("type", "permit");
                    ((ObjectNode) c.path("provision").path("provision")
                            .get(0)).put("type", "deny");
                });
        refused(ConsentRefusal.PROVISION_TYPE, "Consent.provision",
                c -> c.remove("provision"));
        refused(ConsentRefusal.PROVISION_TYPE, "Consent.provision.type",
                c -> ((ObjectNode) c.path("provision")).remove("type"));
        refused(ConsentRefusal.NESTED_SAME_TYPE,
                "Consent.provision.provision[0].type",
                c -> ((ObjectNode) c.path("provision").path("provision")
                        .get(0)).put("type", "deny"));
        refused(ConsentRefusal.NESTED_TOO_DEEP,
                "Consent.provision.provision[0].provision",
                c -> ((ObjectNode) c.path("provision").path("provision")
                        .get(0)).putArray("provision").addObject()
                        .put("type", "deny"));
        refused(ConsentRefusal.TOO_MANY, "Consent.provision.purpose",
                c ->
                {
                    ArrayNode purposes = (ArrayNode) c.path("provision")
                            .path("purpose");
                    for (int i = 0; i < ConsentProfile.MAX_ENTRIES; i++)
                    {
                        purposes.addObject().put("system",
                                ConsentProfile.PURPOSE_SYSTEM)
                                .put("code", "P" + i);
                    }
                });
    }

    /** What a provision names that the register can't match. */
    @Test
    void refusesWhatAProvisionCantMatch()
    {
        refused(ConsentRefusal.ACTION, "Consent.provision.action[0]",
                c -> coding((ObjectNode) c.path("provision").path("action")
                        .get(0), "http://terminology.hl7.org/CodeSystem/"
                        + "consentaction", "collect"));
        refused(ConsentRefusal.ACTOR_ROLE,
                "Consent.provision.actor[0].role",
                c -> coding((ObjectNode) c.path("provision").path("actor")
                        .get(0).path("role"),
                        ConsentProfile.PARTICIPATION_SYSTEM, "SBJ"));
        refused(ConsentRefusal.ACTOR_REFERENCE,
                "Consent.provision.actor[0].reference",
                c -> ((ObjectNode) c.path("provision").path("actor").get(0)
                        .path("reference")).put("type", "Practitioner"));
        refused(ConsentRefusal.ACTOR_REFERENCE,
                "Consent.provision.actor[0].reference.identifier",
                c -> ((ObjectNode) c.path("provision").path("actor").get(0)
                        .path("reference").path("identifier"))
                        .remove("system"));
        refused(ConsentRefusal.PURPOSE, "Consent.provision.purpose[0]",
                c -> ((ObjectNode) c.path("provision").path("purpose")
                        .get(0)).put("system", "urn:other"));
        refused(ConsentRefusal.CLASS, "Consent.provision.class",
                c -> ((ObjectNode) c.path("provision").path("class").get(0))
                        .put("code", "not a type"));
        refused(ConsentRefusal.CODE, "Consent.provision.code[0]",
                c -> ((ObjectNode) c.path("provision")).putArray("code")
                        .addObject().putArray("coding").addObject()
                        .put("system", "http://snomed.info/sct")
                        .put("code", "1234"));
        refused(ConsentRefusal.SECURITY_LABEL,
                "Consent.provision.securityLabel[0]",
                c -> ((ObjectNode) c.path("provision"))
                        .putArray("securityLabel").addObject()
                        .put("system", "http://terminology.hl7.org/"
                                + "CodeSystem/v3-ActCode")
                        .put("code", "NOTACODE"));
        refused(ConsentRefusal.DATA, "Consent.provision.data[0]",
                c -> ((ObjectNode) c.path("provision")).putArray("data")
                        .addObject().put("meaning", "related")
                        .putObject("reference").putObject("identifier")
                        .put("system", "urn:x").put("value", "y"));
        refused(ConsentRefusal.PERIOD, "Consent.provision.period",
                c -> ((ObjectNode) c.path("provision").path("period"))
                        .put("end", "2026-11-30"));
        refused(ConsentRefusal.PERIOD, "Consent.provision.period.start",
                c -> ((ObjectNode) c.path("provision").path("period"))
                        .put("start", "first of December"));
    }

    /** Every reason is tried by one of the tests above. */
    @Test
    void triesEveryReason()
    {
        refusesWhatIsntAConsentItCanName();
        refusesAPatientItCantMatch();
        refusesAnUnknownBasisOrProvision();
        refusesWhatAProvisionCantMatch();
        limitsPaidInFullToPaymentAndOperations();

        assertThat(TRIED).containsExactlyInAnyOrder(ConsentRefusal.values());
    }
}
