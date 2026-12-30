/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.telemetry;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * When the things a process has loaded run out: its listeners'
 * certificates, the CAs it trusts, revocation lists, and a key
 * replacement's overlap. The gauge {@code sdh.expiry.remaining} gives the
 * seconds each has left, negative once it is past, so that an alert warns
 * before clients are refused (DESIGN.md (lw)).
 * <p>
 * What is watched is what was loaded, not what a file holds now: a
 * renewed certificate counts once the process has read it. Kept apart from
 * {@link Telemetry}, as keys and listeners are set up before it is
 * installed. Thread-safe.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class Expiries
{

    /** A listener's own certificate, with its chain. */
    public static final String CERTIFICATE = "certificate";

    /** The CA certificates a peer is checked against. */
    public static final String TRUSTED_CA = "trusted_ca";

    /** The certificate revocation lists in force. */
    public static final String REVOCATION_LIST = "revocation_list";

    /** The time an old key still opens messages for. */
    public static final String KEY_OVERLAP = "key_overlap";

    /** The logger. */
    private static final Logger LOG = LoggerFactory.getLogger(Expiries.class);

    /** One certificate in a PEM file, which may hold keys as well. */
    private static final Pattern PEM_CERTIFICATE = Pattern.compile(
            "-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----",
            Pattern.DOTALL);

    /** What is watched: when each runs out; a null time isn't reported. */
    private static final Map<Key, Supplier<Instant>> WATCHED =
            new ConcurrentHashMap<>();

    /**
     * What a time is kept under.
     *
     * @param kind  what runs out, such as {@value Expiries#CERTIFICATE}
     * @param where where it is used, such as {@code control}
     */
    private record Key(String kind, String where)
    {
    }

    /** Not instantiated: this class only has static methods. */
    private Expiries()
    {
    }

    /**
     * Watches something that runs out, in place of what was watched there
     * before.
     *
     * @param kind  what it is, such as {@value #REVOCATION_LIST}
     * @param where where it is used, such as {@code control}
     * @param until gives when it runs out each time it is asked; null
     *              while there is nothing to report
     */
    public static void watch(String kind, String where,
            Supplier<Instant> until)
    {
        WATCHED.put(new Key(kind, where), until);
    }

    /**
     * Watches the certificates in a PEM file, as they are now: the first
     * of them to run out. A file that can't be read is left to whatever
     * uses it to refuse.
     *
     * @param kind  {@value #CERTIFICATE} or {@value #TRUSTED_CA}
     * @param where where they are used, such as {@code control}
     * @param pem   the file; null for none
     */
    public static void watchCertificates(String kind, String where, Path pem)
    {
        if (pem == null)
        {
            return;
        }
        try
        {
            Instant first = firstToExpire(Files.readString(pem,
                    StandardCharsets.ISO_8859_1));
            if (first != null)
            {
                watch(kind, where, () -> first);
                return;
            }
            LOG.warn("expiry.unknown kind={} where={}", kind, where);
        }
        catch (IOException | CertificateException | RuntimeException failure)
        {
            LOG.warn("expiry.unknown kind={} where={} error={}", kind, where,
                    failure.getClass().getSimpleName());
        }
    }

    /**
     * When the first of a PEM's certificates runs out.
     *
     * @param pem the PEM; anything in it but certificates is passed over
     * @return the time; null if it holds no certificate
     * @throws CertificateException if one can't be parsed
     */
    static Instant firstToExpire(String pem) throws CertificateException
    {
        CertificateFactory factory = CertificateFactory.getInstance("X.509");
        Instant first = null;
        Matcher found = PEM_CERTIFICATE.matcher(pem);
        while (found.find())
        {
            Certificate certificate = factory.generateCertificate(
                    new ByteArrayInputStream(found.group().getBytes(
                            StandardCharsets.ISO_8859_1)));
            Instant ends = ((X509Certificate) certificate).getNotAfter()
                    .toInstant();
            if (first == null || ends.isBefore(first))
            {
                first = ends;
            }
        }
        return first;
    }

    /**
     * Gives the time each thing watched has left.
     *
     * @param now  the time
     * @param each takes its attributes and its seconds left
     */
    static void report(Instant now, BiConsumer<Fields, Long> each)
    {
        WATCHED.forEach((key, until) ->
        {
            Instant ends = until.get();
            if (ends != null)
            {
                each.accept(Fields.of(Attr.KIND, key.kind())
                        .with(Attr.LISTENER, key.where()),
                        ends.getEpochSecond() - now.getEpochSecond());
            }
        });
    }

    /** Forgets everything watched: for tests. */
    static void clear()
    {
        WATCHED.clear();
    }
}
