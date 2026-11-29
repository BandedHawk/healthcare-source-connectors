/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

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
 * The revocation checks of client certificates on a Tomcat connector with
 * mTLS, in the TLS handshake: the control API's
 * ({@code sdh.control.auth.mtls}; CONTROL-API-DEPLOYMENT.md §3.2) and an
 * HTTP push intake's ({@code sdh.landing.http.mtls}). With certificate
 * revocation lists, one for each CA in a client's chain in one file,
 * Tomcat refuses a client certificate a list revokes, and any client
 * certificate once a list it needs is past its next update. The file is
 * read again when its contents change, looked at every {@code reload}; a
 * file that can't be read or parsed then is logged and the lists in force
 * are kept. With OCSP, Tomcat's revocation checker asks the responder each
 * certificate names (its authority information access) about each
 * certificate of the chain, falling back to the lists; a certificate whose
 * status can't be had either way is refused.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ClientRevocation implements TomcatConnectorCustomizer,
        AutoCloseable
{

    /** Where the reloads are logged. */
    private static final Logger LOG = LoggerFactory.getLogger(
            ClientRevocation.class);

    /** What the log events start with: {@code control}, for one. */
    private final String events;

    /** The lists' file; null when lists aren't checked. */
    private final Path file;

    /** Whether certificates are checked with OCSP. */
    private final boolean ocsp;

    /** How often the file is looked at. */
    private final Duration reload;

    /** Looks at the file; null until the connector is customized. */
    private ScheduledExecutorService looks;

    /** The SHA-256 of the contents in force. */
    private byte[] digest;

    /**
     * Creates it.
     *
     * @param events what its log events start with, such as
     *               {@code control} for {@code control.crl_reloaded}
     * @param file   the lists' file; null when lists aren't checked
     * @param reload how often the file is looked at
     * @param ocsp   whether certificates are checked with OCSP
     */
    public ClientRevocation(String events, Path file, Duration reload,
            boolean ocsp)
    {
        this.events = events;
        this.file = file;
        this.reload = reload;
        this.ocsp = ocsp;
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
     * Sets the lists and OCSP on the connector's TLS hosts, and starts
     * looking at the lists' file.
     *
     * @param connector the API's connector
     */
    @Override
    public synchronized void customize(Connector connector)
    {
        if (file == null && !ocsp
                || connector.findSslHostConfigs().length == 0)
        {
            return;
        }
        for (SSLHostConfig host : connector.findSslHostConfigs())
        {
            if (ocsp)
            {
                // Hard fail: a status that can't be had refuses the
                // certificate, unless a list says it isn't revoked.
                host.setOcspEnabled(true);
                host.setOcspSoftFail(false);
            }
            if (file != null)
            {
                host.setCertificateRevocationListFile(file.toString());
            }
        }
        if (file == null)
        {
            return;
        }
        digest = sha256(file);
        if (looks == null
                && connector.getProtocolHandler()
                        instanceof AbstractHttp11Protocol<?> protocol)
        {
            looks = Executors.newSingleThreadScheduledExecutor(runnable ->
            {
                Thread thread = new Thread(runnable, events + "-crl");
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
                LOG.warn("{}.crl_unreadable", events);
                return;
            }
            protocol.reloadSslHostConfigs();
            digest = now;
            LOG.info("{}.crl_reloaded", events);
        }
        catch (IOException | NoSuchAlgorithmException
                | RuntimeException failure)
        {
            // The class alone is logged: a message could name a path.
            LOG.warn("{}.crl_reload_failed {}", events,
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
