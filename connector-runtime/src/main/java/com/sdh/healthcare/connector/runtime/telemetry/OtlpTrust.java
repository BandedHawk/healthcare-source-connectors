/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.telemetry;

import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import io.micrometer.core.ipc.http.HttpSender;
import io.micrometer.core.ipc.http.HttpUrlConnectionSender;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/**
 * The CAs a collector's certificate is checked against, when it isn't
 * signed by one the JVM trusts (OBSERVABILITY.md §2.1):
 * {@code sdh.telemetry.otlp.trusted-cas}, a PEM file of one or more CA
 * certificates. Set, the exporters trust those CAs only; unset, the JVM's
 * default trust store, as before.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class OtlpTrust
{

    /** The setting, for messages. */
    static final String SETTING = "sdh.telemetry.otlp.trusted-cas";

    /** Not made: a holder of static methods. */
    private OtlpTrust()
    {
    }

    /**
     * The CA certificates' PEM, for the OpenTelemetry exporters'
     * {@code setTrustedCertificates}.
     *
     * @param otlp the export settings
     * @return the PEM; null if none is set
     * @throws IllegalArgumentException if the file can't be read or holds
     *                                  no certificate
     */
    public static byte[] pem(CommonSettings.Otlp otlp)
    {
        if (otlp.trustedCas() == null)
        {
            return null;
        }
        byte[] pem;
        try
        {
            pem = Files.readAllBytes(otlp.trustedCas());
        }
        catch (IOException | SecurityException unreadable)
        {
            throw new IllegalArgumentException(SETTING + " can't be read");
        }
        if (certificates(pem).isEmpty())
        {
            throw new IllegalArgumentException(SETTING
                    + " holds no certificate");
        }
        return pem;
    }

    /**
     * The sender of the JVM's metrics (Micrometer's OTLP registry): one
     * trusting only the CAs when they are set, else Micrometer's own.
     *
     * @param otlp the export settings
     * @return the sender
     */
    static HttpSender sender(CommonSettings.Otlp otlp)
    {
        Duration timeout = otlp.timeout() == null ? Duration.ofSeconds(10)
                : otlp.timeout();
        byte[] pem = pem(otlp);
        if (pem == null)
        {
            return new HttpUrlConnectionSender(timeout, timeout);
        }
        HttpClient client = HttpClient.newBuilder().sslContext(context(pem))
                .connectTimeout(timeout).build();
        return request ->
        {
            HttpRequest.Builder send = HttpRequest.newBuilder(
                    URI.create(request.getUrl().toString())).timeout(timeout)
                    .method(request.getMethod().name(),
                            HttpRequest.BodyPublishers.ofByteArray(
                                    request.getEntity()));
            for (Map.Entry<String, String> header
                    : request.getRequestHeaders().entrySet())
            {
                send.header(header.getKey(), header.getValue());
            }
            HttpResponse<String> answer = client.send(send.build(),
                    HttpResponse.BodyHandlers.ofString());
            return new HttpSender.Response(answer.statusCode(),
                    answer.body());
        };
    }

    /**
     * A TLS context trusting only the CAs.
     *
     * @param pem the CA certificates
     * @return the context
     */
    static SSLContext context(byte[] pem)
    {
        try
        {
            KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
            store.load(null, null);
            int n = 0;
            for (Certificate certificate : certificates(pem))
            {
                store.setCertificateEntry("ca-" + n++, certificate);
            }
            TrustManagerFactory trust = TrustManagerFactory.getInstance(
                    TrustManagerFactory.getDefaultAlgorithm());
            trust.init(store);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, trust.getTrustManagers(), null);
            return context;
        }
        catch (GeneralSecurityException | IOException failed)
        {
            throw new IllegalArgumentException(SETTING
                    + " can't be used as a trust store");
        }
    }

    /**
     * The certificates in a PEM file.
     *
     * @param pem the file's bytes
     * @return its certificates; empty if it holds none
     */
    private static List<Certificate> certificates(byte[] pem)
    {
        try
        {
            Collection<? extends Certificate> found = CertificateFactory
                    .getInstance("X.509")
                    .generateCertificates(new ByteArrayInputStream(pem));
            return List.copyOf(found);
        }
        catch (GeneralSecurityException malformed)
        {
            return List.of();
        }
    }
}
