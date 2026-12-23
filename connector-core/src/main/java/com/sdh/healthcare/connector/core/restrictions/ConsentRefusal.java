/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

/**
 * Why a Consent was refused (LOCKBOX.md §6.2): one it can't carry out
 * exactly is never applied loosely. Each reason names what was wrong, never
 * a value from the Consent, so it can be returned, logged and audited.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public enum ConsentRefusal
{

    /** Not JSON, or not a JSON object. */
    NOT_JSON("not-json", "The Consent isn't a JSON object"),

    /** Larger than the register takes. */
    TOO_LARGE("too-large", "The Consent is larger than the register takes"),

    /** Not a FHIR Consent. */
    NOT_CONSENT("not-consent", "The resource isn't a Consent"),

    /** A modifier extension, which the register can't know the meaning of. */
    MODIFIER_EXTENSION("modifier-extension",
            "The Consent has a modifier extension the register can't carry"
            + " out"),

    /** No identifier with a system and value to name it by. */
    NO_IDENTIFIER("no-identifier",
            "The Consent has no identifier with a system and value"),

    /** A status other than active or inactive. */
    STATUS("status", "The Consent's status is neither active nor inactive"),

    /** A scope other than patient privacy. */
    SCOPE("scope", "The Consent's scope isn't patient-privacy"),

    /** No category, which R4 requires. */
    NO_CATEGORY("no-category", "The Consent has no category"),

    /** No patient, which R4's ppc-2 requires for patient privacy. */
    NO_PATIENT("no-patient", "The Consent names no patient"),

    /** A patient that isn't a contained Patient. */
    PATIENT_NOT_CONTAINED("patient-not-contained",
            "The Consent's patient isn't a contained Patient"),

    /** A contained Patient with no identifier. */
    NO_PATIENT_IDENTIFIER("no-patient-identifier",
            "The contained Patient has no identifier"),

    /** An identifier without its system, which can't be matched exactly. */
    IDENTIFIER_WITHOUT_SYSTEM("identifier-without-system",
            "An identifier has no system or no value"),

    /** More entries than the register takes. */
    TOO_MANY("too-many", "A list in the Consent is longer than the register"
            + " takes"),

    /** No policy rule; a policy alone doesn't say the basis. */
    NO_POLICY_RULE("no-policy-rule", "The Consent has no policyRule"),

    /** A policy rule that names no basis, or two. */
    UNKNOWN_BASIS("unknown-basis", "The Consent's policyRule names no"
            + " basis the register knows for its provision type"),

    /** No provision, or one with no type. */
    PROVISION_TYPE("provision-type", "The Consent's provision has no type"),

    /** Provisions nested more than one level. */
    NESTED_TOO_DEEP("nested-too-deep",
            "The Consent's provisions are nested more than one level"),

    /** A nested provision of the same type as the one it is in. */
    NESTED_SAME_TYPE("nested-same-type",
            "A nested provision has the same type as the one it is in"),

    /** An action the register can't limit. */
    ACTION("action", "A provision names an action other than access, use"
            + " or disclose"),

    /** An actor role that is neither a recipient nor a source. */
    ACTOR_ROLE("actor-role", "A provision's actor role is neither a"
            + " recipient nor a source"),

    /** An actor not named by an Organization's or Device's identifier. */
    ACTOR_REFERENCE("actor-reference", "A provision's actor isn't an"
            + " Organization or Device named by identifier"),

    /** A purpose not from v3 ActReason. */
    PURPOSE("purpose", "A provision's purpose isn't a v3 ActReason code"),

    /**
     * A paid-in-full restriction not limited to payment and health care
     * operations, all that 45 CFR 164.522(a)(1)(vi) covers: no ground
     * overrides it, so a wider one could keep a record from treatment.
     */
    SELF_PAY_PURPOSE("self-pay-purpose", "A paid-in-full restriction's"
            + " purposes must be payment (HPAYMT), health care operations"
            + " (HOPERAT) or both, and no other"),

    /** A class that isn't a FHIR resource type. */
    CLASS("class", "A provision's class isn't a FHIR resource type"),

    /** A code that isn't a LOINC document type. */
    CODE("code", "A provision's code isn't a LOINC document type: a"
            + " clinical code would need inference"),

    /** A security label outside the pinned lists. */
    SECURITY_LABEL("security-label", "A provision's security label isn't"
            + " in the pinned lists"),

    /** Data not named as an instance by identifier. */
    DATA("data", "A provision's data isn't an instance named by"
            + " identifier"),

    /** A period or data period that can't be read, or ends first. */
    PERIOD("period", "A period can't be read or ends before it starts");

    /** The reason's name, for answers and events. */
    private final String code;

    /** What it says, without any value from the Consent. */
    private final String text;

    /**
     * Makes a reason.
     *
     * @param code its name
     * @param text what it says
     */
    ConsentRefusal(String code, String text)
    {
        this.code = code;
        this.text = text;
    }

    /**
     * The reason's name, for answers and events.
     *
     * @return the name, such as {@code no-patient}
     */
    public String code()
    {
        return code;
    }

    /**
     * What it says, without any value from the Consent.
     *
     * @return the text
     */
    public String text()
    {
        return text;
    }
}
