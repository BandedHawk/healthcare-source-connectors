/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.cert.CRLException;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.catalina.connector.Connector;
import org.apache.tomcat.util.net.SSLHostConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.tomcat.TomcatConnectorCustomizer;

/**
 * The revocation checks of client certificates on a Tomcat connector with
 * mTLS, in the TLS handshake: the control API's
 * ({@code sdh.control.auth.mtls}; CONTROL-API-DEPLOYMENT.md §3.2) and an
 * HTTP push intake's ({@code sdh.landing.http.mtls}). With any check on,
 * each TLS host's trust manager becomes the listener's {@link
 * RevokingTrustManager}, which checks a client's chain to the host's
 * trusted CAs and asks a {@link RevocationChecker} about each certificate
 * of it (DESIGN.md (jm)): revocation lists from a file, from addresses
 * set, or from the certificates' distribution points, fetched on a
 * schedule; then OCSP, its answers cached; failing closed unless soft fail
 * is set. Tomcat's own revocation settings are left off. The checker's
 * lists are refreshed on a schedule while the connector runs.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ClientRevocation implements TomcatConnectorCustomizer,
        AutoCloseable
{

    /** Where set-up failures are logged. */
    private static final Logger LOG = LoggerFactory.getLogger(
            ClientRevocation.class);

    /** The longest between refreshes of the checker. */
    private static final Duration MOST_BETWEEN = Duration.ofMinutes(1);

    /** The listener's name. */
    private final String listener;

    /** The settings. */
    private final RevocationChecker.Settings settings;

    /** The checks; null when none is on. */
    private final RevocationChecker checker;

    /** Refreshes the checker; null until the connector is customized. */
    private ScheduledExecutorService refreshes;

    /**
     * Creates it.
     *
     * @param listener the listener: {@value RevokingTrustManager.Control#LISTENER}
     *                 or {@value RevokingTrustManager.Push#LISTENER}
     * @param settings the checks
     * @throws IllegalArgumentException if the listener is neither
     */
    public ClientRevocation(String listener,
            RevocationChecker.Settings settings)
    {
        trustManager(listener);
        this.listener = listener;
        this.settings = settings;
        this.checker = settings.checks()
                ? new RevocationChecker(listener, settings,
                        Clock.systemUTC())
                : null;
    }

    /**
     * The trust manager class of a listener.
     *
     * @param listener the listener
     * @return its class's name
     */
    private static String trustManager(String listener)
    {
        return switch (listener)
        {
            case RevokingTrustManager.Control.LISTENER ->
                    RevokingTrustManager.Control.class.getName();
            case RevokingTrustManager.Push.LISTENER ->
                    RevokingTrustManager.Push.class.getName();
            default -> throw new IllegalArgumentException(
                    "No trust manager for " + listener);
        };
    }

    /**
     * Whether a file holds at least one X.509 CRL, PEM or DER.
     *
     * @param file the file
     * @return true if it does
     */
    public static boolean readable(Path file)
    {
        try
        {
            return !RevocationChecker.parse(Files.readAllBytes(file))
                    .isEmpty();
        }
        catch (IOException | CRLException | RuntimeException unreadable)
        {
            return false;
        }
    }

    /**
     * Sets the listener's trust manager on the connector's TLS hosts, and
     * starts refreshing the checker.
     *
     * @param connector the connector
     */
    @Override
    public synchronized void customize(Connector connector)
    {
        if (checker == null || connector.findSslHostConfigs().length == 0)
        {
            return;
        }
        for (SSLHostConfig host : connector.findSslHostConfigs())
        {
            try
            {
                KeyStore truststore = host.getTruststore();
                if (truststore == null)
                {
                    throw new KeyStoreException("No truststore");
                }
                RevokingTrustManager.register(truststore, checker);
            }
            catch (IOException | KeyStoreException unset)
            {
                // Without the CAs no client could be checked: the node
                // mustn't serve.
                throw new IllegalStateException(
                        "The trusted CAs can't be read for " + listener,
                        unset);
            }
            host.setRevocationEnabled(false);
            host.setOcspEnabled(false);
            host.setTrustManagerClassName(trustManager(listener));
        }
        if (refreshes == null)
        {
            Duration every = Stream.of(settings.crlReload(),
                    settings.crlRefresh(), MOST_BETWEEN)
                    .min(Duration::compareTo).orElseThrow();
            refreshes = Executors.newSingleThreadScheduledExecutor(
                    runnable ->
                    {
                        Thread thread = new Thread(runnable,
                                listener + "-revocation");
                        thread.setDaemon(true);
                        return thread;
                    });
            refreshes.scheduleWithFixedDelay(this::refresh, 0,
                    every.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** Refreshes the checker, logging a failure. */
    private void refresh()
    {
        try
        {
            checker.refresh();
        }
        catch (RuntimeException failure)
        {
            LOG.warn("{}.revocation_refresh_failed {}", listener,
                    failure.getClass().getSimpleName());
        }
    }

    /** Stops refreshing, and removes the registration. */
    @Override
    public synchronized void close()
    {
        if (refreshes != null)
        {
            refreshes.shutdownNow();
        }
        if (checker != null)
        {
            RevokingTrustManager.unregister(listener);
            checker.close();
        }
    }
}
