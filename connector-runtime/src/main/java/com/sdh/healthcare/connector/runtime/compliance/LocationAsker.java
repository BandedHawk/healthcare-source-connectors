/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import java.util.List;

/**
 * Asks a cloud provider where a destination is held, its copies included
 * (docs/security/DATA-BOUNDARY.md, B2 and B4).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
@FunctionalInterface
interface LocationAsker extends AutoCloseable
{

    /** What a question is about. */
    enum Kind
    {
        /** An S3 bucket. */
        S3_BUCKET,
        /** An S3 access point, of one region or several, by its ARN. */
        S3_ACCESS_POINT,
        /** A Google Cloud Storage bucket. */
        GCS_BUCKET,
        /** An AWS KMS key, by its alias, ID or ARN. */
        KMS_KEY
    }

    /**
     * A login set beside a bucket, in place of the node's own.
     *
     * @param id     the access key's ID
     * @param secret the secret key
     * @param token  the session's token; null if none
     */
    record Login(String id, String secret, String token)
    {

        /** Says nothing of the login. */
        @Override
        public String toString()
        {
            return "Login";
        }
    }

    /**
     * A question for a provider.
     *
     * @param kind     what is asked about
     * @param id       the destination's name, as the boundary's settings
     *                 give it: {@code s3://<bucket>}, an ARN, a key's
     *                 reference in lower case
     * @param name     its name as the provider knows it
     * @param region   the region the settings tell; null if they don't
     * @param endpoint the provider's endpoint, such as a private one; null
     *                 for its own
     * @param login    the login; null for the node's own
     */
    record Question(Kind kind, String id, String name, String region,
            String endpoint, Login login)
    {
    }

    /**
     * A place that holds the destination, or a copy of it.
     *
     * @param id     what is held there: the destination, or a replica
     *               bucket of its own name
     * @param region the region, as the provider names it; null if the
     *               provider wouldn't say
     */
    record Held(String id, String region)
    {
    }

    /**
     * What a provider said.
     *
     * @param places the places found; empty if it wouldn't say
     * @param whole  whether it answered everything asked: false if a
     *               place, or whether there are copies, isn't known
     */
    record Answer(List<Held> places, boolean whole)
    {

        /** Copies the list, so the answer can't change. */
        public Answer
        {
            places = List.copyOf(places);
        }

        /**
         * No answer.
         *
         * @return it
         */
        static Answer none()
        {
            return new Answer(List.of(), false);
        }
    }

    /**
     * Asks one question. A provider that can't be reached, or refuses, is
     * an answer too, never an exception.
     *
     * @param question the question
     * @return the answer
     */
    Answer ask(Question question);

    /** Closes the clients, if any. */
    @Override
    default void close()
    {
    }
}
