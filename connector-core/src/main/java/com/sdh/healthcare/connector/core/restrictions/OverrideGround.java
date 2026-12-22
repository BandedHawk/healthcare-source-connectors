/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import java.time.Duration;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * A ground the law gives for reading what a person's restriction, or a
 * record's closing label, holds back (LOCKBOX.md §6.6, L7): each basis has
 * its own, and every one of them is always available, as the IPC's 2021
 * review asked. Consent and emergencies are granted by one person, who
 * signs in again; every other ground needs a second person. No ground
 * opens a restriction to a health plan for care paid in full.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public enum OverrideGround
{

    /**
     * The person's, or their substitute decision-maker's, express consent
     * (PHIPA; Ontario Health's override).
     */
    EXPRESS_CONSENT("express-consent", true, true, null,
            EnumSet.of(RestrictionBasis.ONTARIO_PHIPA)),

    /** A risk of serious bodily harm to the person (PHIPA s. 40(1)). */
    RISK_OF_HARM_TO_INDIVIDUAL("risk-of-harm-to-individual", true, false,
            Duration.ofHours(4), EnumSet.of(RestrictionBasis.ONTARIO_PHIPA)),

    /**
     * A risk of serious bodily harm to others (PHIPA s. 40(1); in the EHR,
     * s. 55.7(3), with the IPC told).
     */
    RISK_OF_HARM_TO_OTHERS("risk-of-harm-to-others", true, false,
            Duration.ofHours(4), EnumSet.of(RestrictionBasis.ONTARIO_PHIPA)),

    /**
     * Emergency treatment (45 CFR 164.522(a)(1)(iii), 2.26(a)(3)): what is
     * read carries {@code NORDSCLCDS}, asking the provider not to use or
     * disclose it further (§ 164.522(a)(1)(iv)).
     */
    EMERGENCY_TREATMENT("emergency-treatment", true, false,
            Duration.ofHours(4), EnumSet.of(RestrictionBasis.HIPAA_164_522,
                    RestrictionBasis.PART2_2_26)),

    /** A bona fide medical emergency (42 CFR 2.51). */
    MEDICAL_EMERGENCY("medical-emergency", true, false, Duration.ofHours(4),
            EnumSet.noneOf(RestrictionBasis.class)),

    /** The person's consent (GDPR Art. 18(2)). */
    CONSENT("consent", false, true, null,
            EnumSet.of(RestrictionBasis.GDPR_18)),

    /** Legal claims (GDPR Art. 18(2), 21(1)). */
    LEGAL_CLAIMS("legal-claims", false, false, null,
            EnumSet.of(RestrictionBasis.GDPR_18, RestrictionBasis.GDPR_21)),

    /** Protecting the rights of another person (GDPR Art. 18(2)). */
    RIGHTS_OF_ANOTHER("rights-of-another", false, false, null,
            EnumSet.of(RestrictionBasis.GDPR_18)),

    /** An important public interest (GDPR Art. 18(2)). */
    PUBLIC_INTEREST("public-interest", false, false, null,
            EnumSet.of(RestrictionBasis.GDPR_18)),

    /**
     * Compelling legitimate grounds that override the person's interests
     * (GDPR Art. 21(1)).
     */
    COMPELLING_LEGITIMATE_GROUNDS("compelling-legitimate-grounds", false,
            false, null, EnumSet.of(RestrictionBasis.GDPR_21)),

    /** The vital interests of the person or another (EHDS Art. 8, 10). */
    VITAL_INTERESTS("vital-interests", true, false, Duration.ofHours(4),
            EnumSet.of(RestrictionBasis.EU_EHDS_8,
                    RestrictionBasis.EU_EHDS_10));

    /** The longest a four-eyes ground's grant lasts, as a debug grant's. */
    public static final Duration MAX_FOUR_EYES = Duration.ofHours(24);

    /**
     * The longest the buyer may let a consent override last (the IPC's
     * Decision 144).
     */
    public static final Duration MAX_CONSENT = Duration.ofDays(7);

    /**
     * How long a consent override lasts at most, unless the buyer sets
     * longer.
     */
    public static final Duration DEFAULT_CONSENT = Duration.ofHours(8);

    /** The shortest any override lasts. */
    public static final Duration MIN = Duration.ofMinutes(15);

    /**
     * The grounds that open a record its source blocked ({@code NOAUTH},
     * {@code NODSCLCD}, {@code NODSCLCDS}): the person's consent, and the
     * emergencies (LOCKBOX.md §6.6, DESIGN.md (kh)).
     */
    public static final Set<OverrideGround> OPEN_BLOCKED = EnumSet.of(
            EXPRESS_CONSENT, RISK_OF_HARM_TO_INDIVIDUAL,
            RISK_OF_HARM_TO_OTHERS, EMERGENCY_TREATMENT, MEDICAL_EMERGENCY,
            VITAL_INTERESTS);

    /** The ground's name. */
    private final String wire;

    /** Whether one person grants it, signing in again. */
    private final boolean singlePerson;

    /** Whether it records who gave the consent. */
    private final boolean consent;

    /** The longest it lasts; null for its kind's own. */
    private final Duration max;

    /** The bases of the restrictions it overrides. */
    private final Set<RestrictionBasis> bases;

    /**
     * Names a ground.
     *
     * @param wire         its name
     * @param singlePerson whether one person grants it
     * @param consent      whether it records who gave the consent
     * @param max          the longest it lasts; null for its kind's own
     * @param bases        the bases it overrides
     */
    OverrideGround(String wire, boolean singlePerson, boolean consent,
            Duration max, Set<RestrictionBasis> bases)
    {
        this.wire = wire;
        this.singlePerson = singlePerson;
        this.consent = consent;
        this.max = max;
        this.bases = bases;
    }

    /**
     * The ground's name, as a request and an event give it.
     *
     * @return the name, such as {@code express-consent}
     */
    public String wire()
    {
        return wire;
    }

    /**
     * Whether one person grants it, signing in again; otherwise a second
     * person approves.
     *
     * @return true for consent and the emergencies
     */
    public boolean singlePerson()
    {
        return singlePerson;
    }

    /**
     * Whether a grant on it records who gave the consent: the person or
     * their substitute decision-maker.
     *
     * @return true for the consent grounds
     */
    public boolean consent()
    {
        return consent;
    }

    /**
     * Whether it overrides a restriction of a basis.
     *
     * @param basis the restriction's basis
     * @return true if so; never for a health plan's paid-in-full
     *         restriction, nor a permit
     */
    public boolean overrides(RestrictionBasis basis)
    {
        return bases.contains(basis);
    }

    /**
     * Whether it opens a closed record: Part 2 only on a medical emergency
     * (42 CFR 2.51); a block at the source on consent or an emergency.
     *
     * @param part2 whether the record is Part 2, rather than blocked
     * @return true if so
     */
    public boolean opens(boolean part2)
    {
        return part2 ? this == MEDICAL_EMERGENCY
                : OPEN_BLOCKED.contains(this);
    }

    /**
     * The longest a grant on it lasts.
     *
     * @param consentMax how long the buyer lets a consent override last
     * @return the longest
     */
    public Duration max(Duration consentMax)
    {
        if (max != null)
        {
            return max;
        }
        return singlePerson ? consentMax : MAX_FOUR_EYES;
    }

    /**
     * Whether what it opens carries the refrain {@code NORDSCLCDS}.
     *
     * @return true for emergency treatment
     */
    public boolean refrain()
    {
        return this == EMERGENCY_TREATMENT;
    }

    /**
     * The ground of a name.
     *
     * @param wire the name
     * @return the ground
     * @throws IllegalArgumentException if no ground has it
     */
    public static OverrideGround of(String wire)
    {
        for (OverrideGround each : values())
        {
            if (each.wire.equals(wire))
            {
                return each;
            }
        }
        throw new IllegalArgumentException("Unknown override ground; known: "
                + String.join(", ", names()));
    }

    /**
     * The grounds' names.
     *
     * @return them, in order
     */
    public static Set<String> names()
    {
        Set<String> names = new LinkedHashSet<>();
        for (OverrideGround each : values())
        {
            names.add(each.wire);
        }
        return names;
    }
}
