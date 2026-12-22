/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * A person's instruction not to use or disclose their data, or a Part 2
 * consent that opens it, as read from a FHIR R4 {@code Consent} that the
 * profile took (LOCKBOX.md §6.2). It holds what the register keeps in
 * plain, apart from the patient, and the Consent itself, which the register
 * seals.
 *
 * @param id        the Consent's identifier, {@code system|value}: the
 *                  restriction's name across its versions
 * @param basis     the law or agreement it is made under
 * @param withdrawn true if the Consent is {@code inactive}: the restriction
 *                  is withdrawn from now on
 * @param subject   the person's identifiers, each with its system
 * @param provision what it covers, and its exceptions
 * @param consent   the Consent as received, in UTF-8
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record Restriction(String id, RestrictionBasis basis,
        boolean withdrawn, List<Identifier> subject, Provision provision,
        byte[] consent)
{

    /**
     * Copies the lists and the Consent.
     *
     * @param id        as in the record, above
     * @param basis     as in the record, above
     * @param withdrawn as in the record, above
     * @param subject   as in the record, above
     * @param provision as in the record, above
     * @param consent   as in the record, above
     */
    public Restriction
    {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(basis, "basis");
        Objects.requireNonNull(provision, "provision");
        subject = List.copyOf(subject);
        consent = consent.clone();
    }

    /**
     * The Consent as received, a copy.
     *
     * @return its bytes
     */
    @Override
    public byte[] consent()
    {
        return consent.clone();
    }

    /**
     * Whether two restrictions hold the same, the Consent's bytes
     * compared by content.
     *
     * @param other the other
     * @return true if equal
     */
    @Override
    public boolean equals(Object other)
    {
        return other instanceof Restriction that && id.equals(that.id)
                && basis == that.basis && withdrawn == that.withdrawn
                && subject.equals(that.subject)
                && provision.equals(that.provision)
                && Arrays.equals(consent, that.consent);
    }

    /**
     * A hash agreeing with {@link #equals}.
     *
     * @return the hash
     */
    @Override
    public int hashCode()
    {
        return Objects.hash(id, basis, withdrawn, subject, provision,
                Arrays.hashCode(consent));
    }

    /**
     * Names the restriction without its patient or Consent.
     *
     * @return the text
     */
    @Override
    public String toString()
    {
        return "Restriction[" + basis.code() + (withdrawn ? ", withdrawn"
                : "") + "]";
    }

    /**
     * An identifier, of the person or of an organization, device or
     * document the restriction names.
     *
     * @param system the system that issued it
     * @param value  the value
     */
    public record Identifier(String system, String value)
    {

        /**
         * Checks both parts are given.
         *
         * @param system as in the record, above
         * @param value  as in the record, above
         */
        public Identifier
        {
            Objects.requireNonNull(system, "system");
            Objects.requireNonNull(value, "value");
        }

        /**
         * The identifier as {@code system|value}.
         *
         * @return the text
         */
        public String text()
        {
            return system + "|" + value;
        }

        /**
         * Hides the value, which may identify a person.
         *
         * @return the text
         */
        @Override
        public String toString()
        {
            return "Identifier[" + system + "]";
        }
    }

    /**
     * What a restriction covers (LOCKBOX.md L3): every list empty means
     * every record of the person, at every time, for every recipient and
     * purpose. A record is covered when it matches every list that isn't
     * empty, and none of the exceptions.
     *
     * @param permit       true if it permits (a Part 2 consent), false if
     *                     it denies
     * @param start        when it starts to apply; null for from receipt
     * @param end          when it stops applying; null for never
     * @param dataStart    the earliest time of the data covered; null for
     *                     any
     * @param dataEnd      the latest time of the data covered; null for
     *                     any
     * @param classes      FHIR resource types covered
     * @param codes        document types covered, {@code system|code}
     * @param purposes     purposes of use covered, {@code system|code}
     * @param recipients   recipients covered: organizations and readers
     * @param sources      sources covered: the organizations whose records
     *                     they are
     * @param labels       security labels covered, {@code system|code}
     * @param documents    specific documents covered, by the source's own
     *                     identifier
     * @param actions      the actions it names ({@code access},
     *                     {@code use}, {@code disclose}); empty for all
     * @param exceptions   nested provisions of the opposite kind, one level
     *                     deep
     */
    public record Provision(boolean permit, Instant start, Instant end,
            Instant dataStart, Instant dataEnd, List<String> classes,
            List<String> codes, List<String> purposes,
            List<Actor> recipients, List<Actor> sources,
            List<String> labels, List<Identifier> documents,
            List<String> actions, List<Provision> exceptions)
    {

        /**
         * Copies the lists.
         *
         * @param permit     as in the record, above
         * @param start      as in the record, above
         * @param end        as in the record, above
         * @param dataStart  as in the record, above
         * @param dataEnd    as in the record, above
         * @param classes    as in the record, above
         * @param codes      as in the record, above
         * @param purposes   as in the record, above
         * @param recipients as in the record, above
         * @param sources    as in the record, above
         * @param labels     as in the record, above
         * @param documents  as in the record, above
         * @param actions    as in the record, above
         * @param exceptions as in the record, above
         */
        public Provision
        {
            classes = List.copyOf(classes);
            codes = List.copyOf(codes);
            purposes = List.copyOf(purposes);
            recipients = List.copyOf(recipients);
            sources = List.copyOf(sources);
            labels = List.copyOf(labels);
            documents = List.copyOf(documents);
            actions = List.copyOf(actions);
            exceptions = List.copyOf(exceptions);
        }
    }

    /**
     * An organization or one of the pipeline's readers that a provision
     * names, by identifier.
     *
     * @param type       {@code Organization} or {@code Device}
     * @param identifier its identifier
     */
    public record Actor(String type, Identifier identifier)
    {

        /**
         * Checks both parts are given.
         *
         * @param type       as in the record, above
         * @param identifier as in the record, above
         */
        public Actor
        {
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(identifier, "identifier");
        }
    }
}
