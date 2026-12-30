/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.bouncycastle.asn1.x509.CRLDistPoint;
import org.bouncycastle.asn1.x509.DistributionPoint;
import org.bouncycastle.asn1.x509.DistributionPointName;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests {@link RevocationChecker} and {@link RevokingTrustManager}
 * (DESIGN.md (jm)): lists fetched from their addresses and distribution
 * points, and again on the schedule; a list past its next update unused;
 * OCSP from the responder set, its answer cached until its next update;
 * and a status that can't be had refused, or let in with soft fail.
 */
class RevocationCheckerTest
{

    /** The test CA. */
    private ControlServerTest.Pki pki;

    /** Serves lists. */
    private HttpServer lists;

    /** What the list server answers, PEM. */
    private final AtomicReference<String> served = new AtomicReference<>();

    /** How many lists it served. */
    private final AtomicInteger fetches = new AtomicInteger();

    /** The time the checker sees. */
    private final MovingClock clock = new MovingClock();

    /**
     * Makes the CA and starts the list server.
     *
     * @param directory where the CA's files go
     * @throws Exception if they can't be made
     */
    @BeforeEach
    void start(@TempDir Path directory) throws Exception
    {
        pki = new ControlServerTest.Pki(directory);
        lists = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        lists.createContext("/ca.crl", exchange ->
        {
            try (exchange)
            {
                byte[] body = served.get().getBytes(UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
                fetches.incrementAndGet();
            }
        });
        lists.start();
    }

    /** Stops the list server. */
    @AfterEach
    void stop()
    {
        lists.stop(0);
        RevokingTrustManager.unregister(RevokingTrustManager.Control.LISTENER);
    }

    /**
     * A list from an address set is fetched at the first check and used;
     * once {@code crl-refresh} has passed, the schedule fetches it again,
     * and a certificate it now revokes is found revoked.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void usesAListFetchedFromItsAddressAndFetchesItAgain() throws Exception
    {
        ControlServerTest.Pki.Issued current = pki.issue("CN=a", false);
        ControlServerTest.Pki.Issued revoked = pki.issue("CN=b", false);
        served.set(pki.crl(pki.root(), revoked.certificate()));
        RevocationChecker checker = checker(settings(List.of(listUri()),
                false, false, null, false));
        checker.refresh();

        assertThat(checker.check(current.certificate(), pki.ca))
                .isEqualTo(status(RevocationChecker.Result.GOOD, "crl"));
        assertThat(checker.check(revoked.certificate(), pki.ca).result())
                .isEqualTo(RevocationChecker.Result.REVOKED);
        assertThat(fetches).hasValue(1);

        served.set(pki.crl(pki.root(), revoked.certificate(),
                current.certificate()));
        checker.refresh();
        assertThat(fetches).as("not yet due").hasValue(1);
        clock.move(Duration.ofHours(1).plusSeconds(1));
        checker.refresh();
        assertThat(fetches).hasValue(2);
        assertThat(checker.check(current.certificate(), pki.ca).result())
                .isEqualTo(RevocationChecker.Result.REVOKED);
    }

    /**
     * With {@code crl-fetch}, the list a certificate's distribution point
     * names is fetched once and kept for the next checks.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void fetchesTheListACertificateNames() throws Exception
    {
        X509Certificate named = withDistributionPoint(listUri());
        served.set(pki.crl(pki.root()));
        RevocationChecker checker = checker(settings(List.of(), true, false,
                null, false));

        assertThat(RevocationChecker.distributionPoints(named))
                .containsExactly(listUri());
        assertThat(checker.check(named, pki.ca))
                .isEqualTo(status(RevocationChecker.Result.GOOD, "crl"));
        assertThat(checker.check(named, pki.ca).result())
                .isEqualTo(RevocationChecker.Result.GOOD);
        assertThat(fetches).hasValue(1);
    }

    /**
     * A list past its next update isn't used: without OCSP the status
     * can't be had. The trust manager then refuses the certificate, unless
     * soft fail is set.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void failsClosedOnceTheListLapsesUnlessSoftFail() throws Exception
    {
        ControlServerTest.Pki.Issued client = pki.issue("CN=a", false);
        served.set(pki.crl(pki.root()));
        RevocationChecker checker = checker(settings(List.of(listUri()),
                false, false, null, false));
        assertThat(checker.listsLapse()).as("none held").isNull();
        checker.refresh();
        assertThat(checker.listsLapse()).as("a day's list")
                .isBetween(clock.instant().plus(Duration.ofHours(23)),
                        clock.instant().plus(Duration.ofHours(25)));
        trust(checker);
        RevokingTrustManager manager = new RevokingTrustManager.Control();
        manager.checkClientTrusted(new X509Certificate[] {
            client.certificate()}, "ECDHE_ECDSA");

        lists.stop(0);
        clock.move(Duration.ofDays(1).plusMinutes(1));
        checker.refresh();
        assertThat(checker.check(client.certificate(), pki.ca)).isEqualTo(
                status(RevocationChecker.Result.UNAVAILABLE, "none"));
        assertThatThrownBy(() -> manager.checkClientTrusted(
                new X509Certificate[] {client.certificate()}, "ECDHE_ECDSA"))
                .isInstanceOf(CertificateException.class)
                .hasMessageContaining("unknown");

        RevocationChecker soft = checker(settings(List.of(), false, false,
                null, true));
        trust(soft);
        manager.checkClientTrusted(new X509Certificate[] {
            client.certificate()}, "ECDHE_ECDSA");
    }

    /**
     * The responder set is asked for a certificate that names none; its
     * answer is cached until its next update, an hour on, but here no
     * longer than {@code ocsp-cache-max}, 10 minutes, and then asked
     * again.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void asksTheResponderSetAndCachesItsAnswer() throws Exception
    {
        ControlServerTest.Pki.Issued client = pki.issue("CN=a", false);
        try (ControlServerTest.OcspResponder responder =
                new ControlServerTest.OcspResponder(pki.root()))
        {
            RevocationChecker checker = checker(
                    new RevocationChecker.Settings(null,
                            Duration.ofMinutes(1), List.of(), false,
                            Duration.ofHours(1), true, responder.uri(),
                            Duration.ofMinutes(10), Duration.ofSeconds(5),
                            false));
            assertThat(checker.check(client.certificate(), pki.ca))
                    .isEqualTo(status(RevocationChecker.Result.GOOD,
                            "ocsp"));
            assertThat(checker.check(client.certificate(), pki.ca))
                    .isEqualTo(status(RevocationChecker.Result.GOOD,
                            "ocsp_cache"));
            assertThat(responder.asked()).isOne();

            clock.move(Duration.ofMinutes(9));
            assertThat(checker.check(client.certificate(), pki.ca)
                    .source()).isEqualTo("ocsp_cache");
            clock.move(Duration.ofMinutes(2));
            responder.revoke(client.certificate());
            assertThat(checker.check(client.certificate(), pki.ca))
                    .isEqualTo(status(RevocationChecker.Result.REVOKED,
                            "ocsp"));
            assertThat(responder.asked()).isEqualTo(2);
        }
    }

    /**
     * Settings with only an address or a responder an HTTP one, and
     * positive times.
     */
    @Test
    void refusesSettingsThatCantBeUsed()
    {
        assertThatThrownBy(() -> settings(List.of(URI.create(
                "ldap://ca/crl")), false, false, null, false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RevocationChecker.Settings(null,
                Duration.ZERO, List.of(), false, Duration.ofHours(1), false,
                null, Duration.ofHours(1), Duration.ofSeconds(5), false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(RevocationChecker.Settings.none().checks()).isFalse();
    }

    /**
     * Registers the CA and a checker for the control API's trust manager.
     *
     * @param checker the checker
     * @throws Exception if it can't
     */
    private void trust(RevocationChecker checker) throws Exception
    {
        KeyStore store = KeyStore.getInstance("PKCS12");
        store.load(null, null);
        store.setCertificateEntry("ca", pki.ca);
        RevokingTrustManager.register(store, checker);
    }

    /**
     * A checker for the control API, on the test's clock.
     *
     * @param settings its settings
     * @return it
     */
    private RevocationChecker checker(RevocationChecker.Settings settings)
    {
        return new RevocationChecker(RevokingTrustManager.Control.LISTENER,
                settings, clock);
    }

    /**
     * Settings with no file.
     *
     * @param urls      the lists' addresses
     * @param fetch     whether distribution points are fetched
     * @param ocsp      whether OCSP is asked
     * @param responder the responder set; null for none
     * @param softFail  whether soft fail is set
     * @return them
     */
    private static RevocationChecker.Settings settings(List<URI> urls,
            boolean fetch, boolean ocsp, URI responder, boolean softFail)
    {
        return new RevocationChecker.Settings(null, Duration.ofMinutes(1),
                urls, fetch, Duration.ofHours(1), ocsp, responder,
                Duration.ofHours(24), Duration.ofSeconds(5), softFail);
    }

    /**
     * A status.
     *
     * @param result the result
     * @param source where it came from
     * @return it
     */
    private static RevocationChecker.Status status(
            RevocationChecker.Result result, String source)
    {
        return new RevocationChecker.Status(result, source);
    }

    /**
     * The list server's address.
     *
     * @return it
     */
    private URI listUri()
    {
        return URI.create("http://127.0.0.1:" + lists.getAddress().getPort()
                + "/ca.crl");
    }

    /**
     * A certificate from the CA naming a distribution point.
     *
     * @param point the point's address
     * @return the certificate
     * @throws Exception if it can't be made
     */
    private X509Certificate withDistributionPoint(URI point) throws Exception
    {
        KeyPair keys = ControlServerTest.Pki.ec();
        Instant now = Instant.now();
        JcaX509v3CertificateBuilder builder = new JcaX509v3CertificateBuilder(
                pki.root().name(), new BigInteger(64, new SecureRandom()),
                Date.from(now.minusSeconds(60)),
                Date.from(now.plus(Duration.ofDays(1))),
                ControlServerTest.Pki.name("CN=named"), keys.getPublic());
        builder.addExtension(Extension.cRLDistributionPoints, false,
                new CRLDistPoint(new DistributionPoint[] {
                    new DistributionPoint(new DistributionPointName(
                            new GeneralNames(new GeneralName(
                                    GeneralName.uniformResourceIdentifier,
                                    point.toString()))), null, null)}));
        return new JcaX509CertificateConverter().getCertificate(
                builder.build(new JcaContentSignerBuilder("SHA256withECDSA")
                        .build(pki.root().key())));
    }

    /** A clock the test moves on. */
    private static final class MovingClock extends Clock
    {

        /** How far it has moved from the real time. */
        private volatile Duration moved = Duration.ZERO;

        /**
         * Moves it on.
         *
         * @param by how far
         */
        void move(Duration by)
        {
            moved = moved.plus(by);
        }

        @Override
        public java.time.ZoneId getZone()
        {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone)
        {
            return this;
        }

        @Override
        public Instant instant()
        {
            return Instant.now().plus(moved);
        }
    }
}
