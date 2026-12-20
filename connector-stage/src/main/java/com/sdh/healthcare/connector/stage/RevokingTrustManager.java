/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.cert.CertPath;
import java.security.cert.CertPathValidator;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.PKIXCertPathValidatorResult;
import java.security.cert.PKIXParameters;
import java.security.cert.TrustAnchor;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.net.ssl.X509TrustManager;

/**
 * A client certificate's checks on a Tomcat connector with mTLS (DESIGN.md
 * (jm)): its chain to one of the trusted CAs, then each certificate of the
 * chain but the anchor asked of the listener's {@link RevocationChecker}.
 * Tomcat makes a trust manager from its class name, with no arguments, so
 * each listener has a subclass that finds its anchors and checker in a
 * registry, put there by {@link ClientRevocation} before the connector
 * starts: {@link Control} for the control API, {@link Push} for an HTTP
 * push intake. A certificate a check finds revoked is refused, and one
 * whose status can't be had unless the checker's {@code soft-fail} is set.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public class RevokingTrustManager implements X509TrustManager
{

    /** The client authentication purpose. */
    private static final String CLIENT_AUTH = "1.3.6.1.5.5.7.3.2";

    /** Any purpose. */
    private static final String ANY_PURPOSE = "2.5.29.37.0";

    /**
     * A listener's trust anchors and checker.
     *
     * @param anchors the CAs a client's certificate must chain to
     * @param checker its revocation checks
     */
    record Registered(Set<TrustAnchor> anchors, RevocationChecker checker)
    {
    }

    /** What each listener checks with, by its name. */
    private static final Map<String, Registered> REGISTRY =
            new ConcurrentHashMap<>();

    /** The listener's name. */
    private final String listener;

    /**
     * Creates the listener's trust manager.
     *
     * @param listener the listener's name, as registered
     */
    protected RevokingTrustManager(String listener)
    {
        this.listener = listener;
    }

    /**
     * Registers what a listener checks with, replacing what it had.
     *
     * @param truststore the trusted CAs' certificates
     * @param checker    its revocation checks, named for the listener
     * @throws KeyStoreException if the store can't be read or holds no CA
     */
    static void register(KeyStore truststore, RevocationChecker checker)
            throws KeyStoreException
    {
        Set<TrustAnchor> anchors = new HashSet<>();
        for (String alias : Collections.list(truststore.aliases()))
        {
            if (truststore.isCertificateEntry(alias)
                    && truststore.getCertificate(alias)
                            instanceof X509Certificate ca)
            {
                anchors.add(new TrustAnchor(ca, null));
            }
        }
        if (anchors.isEmpty())
        {
            throw new KeyStoreException("No trusted CA");
        }
        REGISTRY.put(checker.listener(),
                new Registered(Set.copyOf(anchors), checker));
    }

    /**
     * Removes a listener's registration.
     *
     * @param listener the listener
     */
    static void unregister(String listener)
    {
        REGISTRY.remove(listener);
    }

    /**
     * The listener's registration.
     *
     * @return it
     * @throws CertificateException if there is none
     */
    private Registered registered() throws CertificateException
    {
        Registered found = REGISTRY.get(listener);
        if (found == null)
        {
            throw new CertificateException("No trust set up");
        }
        return found;
    }

    /**
     * Checks a client's chain, then each certificate's revocation.
     *
     * @param chain    the chain, the client's certificate first
     * @param authType the key exchange
     * @throws CertificateException if it isn't trusted or is revoked
     */
    @Override
    public void checkClientTrusted(X509Certificate[] chain, String authType)
            throws CertificateException
    {
        if (chain == null || chain.length == 0)
        {
            throw new CertificateException("No client certificate");
        }
        Registered registered = registered();
        List<X509Certificate> path = new ArrayList<>();
        for (X509Certificate each : chain)
        {
            // A client may send its anchor too: the path stops before it.
            if (registered.anchors().stream().anyMatch(anchor ->
                    anchor.getTrustedCert().equals(each)))
            {
                break;
            }
            path.add(each);
        }
        if (path.isEmpty())
        {
            throw new CertificateException("A CA's own certificate");
        }
        clientPurpose(path.get(0));
        PKIXCertPathValidatorResult valid = validate(path,
                registered.anchors());
        X509Certificate anchor = valid.getTrustAnchor().getTrustedCert();
        RevocationChecker checker = registered.checker();
        for (int index = 0; index < path.size(); index++)
        {
            X509Certificate issuer = index + 1 < path.size()
                    ? path.get(index + 1) : anchor;
            RevocationChecker.Status status = checker.check(path.get(index),
                    issuer);
            if (status.result() == RevocationChecker.Result.REVOKED)
            {
                throw new CertificateException("Revoked");
            }
            if (status.result() == RevocationChecker.Result.UNAVAILABLE
                    && !checker.settings().softFail())
            {
                throw new CertificateException("Revocation status unknown");
            }
        }
    }

    /**
     * Refuses a certificate whose extended key usage leaves out client
     * authentication.
     *
     * @param certificate the client's certificate
     * @throws CertificateException if it does
     */
    private static void clientPurpose(X509Certificate certificate)
            throws CertificateException
    {
        List<String> purposes = certificate.getExtendedKeyUsage();
        if (purposes != null && !purposes.contains(CLIENT_AUTH)
                && !purposes.contains(ANY_PURPOSE))
        {
            throw new CertificateException("Not for client authentication");
        }
    }

    /**
     * Validates a path to the anchors, without revocation, which is
     * checked after.
     *
     * @param path    the path, the client's certificate first
     * @param anchors the anchors
     * @return the result
     * @throws CertificateException if it doesn't validate
     */
    private static PKIXCertPathValidatorResult validate(
            List<X509Certificate> path, Set<TrustAnchor> anchors)
            throws CertificateException
    {
        try
        {
            CertPath certPath = CertificateFactory.getInstance("X.509")
                    .generateCertPath(path);
            PKIXParameters parameters = new PKIXParameters(anchors);
            parameters.setRevocationEnabled(false);
            return (PKIXCertPathValidatorResult) CertPathValidator
                    .getInstance("PKIX").validate(certPath, parameters);
        }
        catch (GeneralSecurityException invalid)
        {
            throw new CertificateException("Not trusted", invalid);
        }
    }

    /**
     * Never used: the connector checks clients only.
     *
     * @param chain    the chain
     * @param authType the key exchange
     * @throws CertificateException always
     */
    @Override
    public void checkServerTrusted(X509Certificate[] chain, String authType)
            throws CertificateException
    {
        throw new CertificateException("Clients only");
    }

    /**
     * The trusted CAs, which the server names to clients.
     *
     * @return their certificates
     */
    @Override
    public X509Certificate[] getAcceptedIssuers()
    {
        Registered found = REGISTRY.get(listener);
        return found == null ? new X509Certificate[0]
                : found.anchors().stream().map(TrustAnchor::getTrustedCert)
                        .toArray(X509Certificate[]::new);
    }

    /** The control API's. */
    public static final class Control extends RevokingTrustManager
    {

        /** The listener's name. */
        public static final String LISTENER = "control";

        /** Creates it, as Tomcat does. */
        public Control()
        {
            super(LISTENER);
        }
    }

    /** An HTTP push intake's. */
    public static final class Push extends RevokingTrustManager
    {

        /** The listener's name. */
        public static final String LISTENER = "landing.push";

        /** Creates it, as Tomcat does. */
        public Push()
        {
            super(LISTENER);
        }
    }
}
