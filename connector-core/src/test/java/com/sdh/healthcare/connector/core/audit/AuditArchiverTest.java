/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.audit;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.UncheckedIOException;
import org.junit.jupiter.api.Test;

/**
 * What the archiver logs of a store's refusal: the HTTP status and error
 * code of a cloud SDK's service exception, found anywhere in the cause chain,
 * read without the SDK on the class path.
 */
class AuditArchiverTest
{
    /**
     * Shaped as the AWS SDK's service exceptions are: a status, and error
     * details holding a code.
     */
    public static final class ServiceRefusal extends RuntimeException
    {
        private static final long serialVersionUID = 1L;

        /**
         * Error details, as the SDK's are.
         *
         * @param errorCode the code
         */
        public record Details(String errorCode)
        {
        }

        /**
         * A refusal.
         */
        ServiceRefusal()
        {
            super("refused");
        }

        /**
         * The HTTP status.
         *
         * @return 403
         */
        public int statusCode()
        {
            return 403;
        }

        /**
         * The error details.
         *
         * @return AccessDenied
         */
        public Details awsErrorDetails()
        {
            return new Details("AccessDenied");
        }
    }

    @Test
    void findsTheStatusAndCodeOfAServiceRefusalBelowAWrapper()
    {
        RuntimeException wrapped = new UncheckedIOException(
                new IOException(new ServiceRefusal()));

        assertThat(AuditArchiver.serviceAnswer(wrapped, "statusCode"))
                .isEqualTo("403");
        assertThat(AuditArchiver.serviceAnswer(wrapped, "errorCode"))
                .isEqualTo("AccessDenied");
    }

    @Test
    void answersNothingWhereNoCauseIsAServiceException()
    {
        RuntimeException plain = new IllegalStateException(
                new IOException("closed"));

        assertThat(AuditArchiver.serviceAnswer(plain, "statusCode"))
                .isEmpty();
        assertThat(AuditArchiver.serviceAnswer(plain, "errorCode")).isEmpty();
    }
}
