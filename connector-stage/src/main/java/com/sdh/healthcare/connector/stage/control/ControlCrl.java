/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.control;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.CRLException;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.catalina.connector.Connector;
import org.apache.coyote.http11.AbstractHttp11Protocol;
import org.apache.tomcat.util.net.SSLHostConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.tomcat.TomcatConnectorCustomizer;

/**
 * The control API's certificate revocation list, for mTLS
 * ({@code sdh.control.auth.mtls.crl}; CONTROL-API-DEPLOYMENT.md §3.2): Tomcat
 * refuses, in the TLS handshake, a client certificate the list revokes, or
 * any client certificate once the list is past its next update. The file
 * is read again when its contents change, looked at every
 * {@code crl-reload}; a file that can't be read or parsed then is logged and
 * the list in force is kept.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ControlCrl implements TomcatConnectorCustomizer,
        AutoCloseable
{

    /** Where the reloads are logged. */
    private static final Logger LOG = LoggerFactory.getLogger(
            ControlCrl.class);

    /** The list's file; null when revocation isn't checked. */
    private final Path file;

    /** How often the file is looked at. */
    private final Duration reload;

    /** Looks at the file; null until the connector is customized. */
    private ScheduledExecutorService looks;

    /** The SHA-256 of the contents in force. */
    private byte[] digest;

    /**
     * Creates it.
     *
     * @param file   the list's file; null when revocation isn't checked
     * @param reload how often the file is looked at
     */
    public ControlCrl(Path file, Duration reload)
    {
        this.file = file;
        this.reload = reload;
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
            return !parse(Files.readAllBytes(file));
        }
        catch (IOException | RuntimeException unreadable)
        {
            return false;
        }
    }

    /**
     * Whether contents hold no CRL.
     *
     * @param contents the contents
     * @return true if they hold none or can't be parsed
     */
    private static boolean parse(byte[] contents)
    {
        try
        {
            return CertificateFactory.getInstance("X.509").generateCRLs(
                    new ByteArrayInputStream(contents)).isEmpty();
        }
        catch (CRLException | CertificateException unparsed)
        {
            return true;
        }
    }

    /**
     * Sets the list on the connector's TLS hosts, and starts looking at
     * the file.
     *
     * @param connector the API's connector
     */
    @Override
    public synchronized void customize(Connector connector)
    {
        if (file == null || connector.findSslHostConfigs().length == 0)
        {
            return;
        }
        for (SSLHostConfig host : connector.findSslHostConfigs())
        {
            host.setCertificateRevocationListFile(file.toString());
        }
        digest = sha256(file);
        if (looks == null
                && connector.getProtocolHandler()
                        instanceof AbstractHttp11Protocol<?> protocol)
        {
            looks = Executors.newSingleThreadScheduledExecutor(runnable ->
            {
                Thread thread = new Thread(runnable, "control-crl");
                thread.setDaemon(true);
                return thread;
            });
            looks.scheduleWithFixedDelay(() -> look(protocol),
                    reload.toMillis(), reload.toMillis(),
                    TimeUnit.MILLISECONDS);
        }
    }

    /**
     * Reloads the TLS hosts if the file's contents changed and hold a CRL.
     *
     * @param protocol the connector's protocol
     */
    private synchronized void look(AbstractHttp11Protocol<?> protocol)
    {
        try
        {
            byte[] contents = Files.readAllBytes(file);
            byte[] now = MessageDigest.getInstance("SHA-256")
                    .digest(contents);
            if (Arrays.equals(now, digest))
            {
                return;
            }
            if (parse(contents))
            {
                // Kept until the file is right; once past its next update
                // the list in force refuses every client certificate.
                LOG.warn("control.crl_unreadable");
                return;
            }
            protocol.reloadSslHostConfigs();
            digest = now;
            LOG.info("control.crl_reloaded");
        }
        catch (IOException | NoSuchAlgorithmException
                | RuntimeException failure)
        {
            // The class alone is logged: a message could name a path.
            LOG.warn("control.crl_reload_failed {}",
                    failure.getClass().getSimpleName());
        }
    }

    /**
     * A file's SHA-256.
     *
     * @param path the file
     * @return its digest; empty if it can't be read
     */
    private static byte[] sha256(Path path)
    {
        try
        {
            return MessageDigest.getInstance("SHA-256").digest(
                    Files.readAllBytes(path));
        }
        catch (IOException | NoSuchAlgorithmException unread)
        {
            return new byte[0];
        }
    }

    /** Stops looking at the file. */
    @Override
    public synchronized void close()
    {
        if (looks != null)
        {
            looks.shutdownNow();
        }
    }
}
