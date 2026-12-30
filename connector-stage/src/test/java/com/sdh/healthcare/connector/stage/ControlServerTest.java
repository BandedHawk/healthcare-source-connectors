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

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.ECDSASigner;
import com.nimbusds.jose.jwk.Curve;
import com.nimbusds.jose.jwk.ECKey;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.gen.ECKeyGenerator;
import com.nimbusds.jose.util.JSONObjectUtils;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.core.checkpoint.JdbcLeaseStore;
import com.sdh.healthcare.connector.core.failure.FailureReason;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.stage.admin.AdminCli;
import com.sdh.healthcare.connector.stage.admin.AuditRecord;
import com.sdh.healthcare.connector.stage.admin.DrainAdmin;
import com.sdh.healthcare.connector.stage.admin.StageAdmin;
import com.sdh.healthcare.connector.stage.admin.StageStatusCommand;
import com.sdh.healthcare.connector.stage.admin.StuckCommand;
import com.sdh.healthcare.connector.stage.admin.VersionCommand;
import com.sdh.healthcare.connector.stage.control.ControlServer;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import javax.security.auth.x500.X500Principal;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.AccessDescription;
import org.bouncycastle.asn1.x509.AuthorityInformationAccess;
import org.bouncycastle.asn1.x509.BasicConstraints;
import org.bouncycastle.asn1.x509.CRLReason;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.asn1.x509.KeyUsage;
import org.bouncycastle.cert.X509CRLHolder;
import org.bouncycastle.cert.X509v2CRLBuilder;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.cert.ocsp.BasicOCSPResp;
import org.bouncycastle.cert.ocsp.BasicOCSPRespBuilder;
import org.bouncycastle.cert.ocsp.CertificateID;
import org.bouncycastle.cert.ocsp.CertificateStatus;
import org.bouncycastle.cert.ocsp.OCSPReq;
import org.bouncycastle.cert.ocsp.OCSPRespBuilder;
import org.bouncycastle.cert.ocsp.Req;
import org.bouncycastle.cert.ocsp.RespID;
import org.bouncycastle.cert.ocsp.RevokedStatus;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * The control API (CONTROL-API-DESIGN.md, build step C2), served by a test
 * stage over TLS: a request without a valid token is refused and audited;
 * one without its operation's permission is refused and audited; one with
 * it is answered with the operation's result and audited with the token's
 * principal, the permission and the request's ID. The probe port serves
 * the probes alone, and the API's own events reach the stage's journal.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ControlServerTest
{

    /** The audience tokens must name. */
    static final String AUDIENCE = "sdh-control";

    /** The issuer, as in the tokens. */
    static final String ISSUER = "https://issuer.test/realm";

    /** The issuer's signing key. */
    static final ECKey ISSUER_KEY;

    /** Another key, not the issuer's. */
    static final ECKey OTHER_KEY;

    static
    {
        try
        {
            ISSUER_KEY = new ECKeyGenerator(Curve.P_256).keyID("issuer-1")
                    .generate();
            OTHER_KEY = new ECKeyGenerator(Curve.P_256).keyID("issuer-1")
                    .generate();
        }
        catch (Exception failure)
        {
            throw new ExceptionInInitializerError(failure);
        }
    }

    /** Captures each test's audit events. */
    @RegisterExtension
    final AuditCapture audit = new AuditCapture();

    /** Serves the issuer's key set. */
    static HttpServer keys;

    /** The test CA and the server's certificate. */
    static Pki pki;

    /** The registry's schema. */
    static String schema;

    /** An item that waits for records. */
    static final UUID WAITING = UUID.randomUUID();

    /** The control API, token mode. */
    static ConfigurableApplicationContext server;

    /** The API's port. */
    static int port;

    /** The probe port. */
    static int probePort;

    /** Creates the tests; JUnit runs each test on a new instance. */
    ControlServerTest()
    {
    }

    /**
     * Starts the key server and the control API, on a registry with one
     * item waiting.
     *
     * @param directory where the certificates go
     * @throws Exception if they can't be started
     */
    @BeforeAll
    static void start(@TempDir Path directory) throws Exception
    {
        keys = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        byte[] jwks = new JWKSet(ISSUER_KEY.toPublicJWK()).toString()
                .getBytes(UTF_8);
        keys.createContext("/jwks", exchange ->
        {
            exchange.getResponseHeaders().add("Content-Type",
                    "application/json");
            exchange.sendResponseHeaders(200, jwks.length);
            exchange.getResponseBody().write(jwks);
            exchange.close();
        });
        keys.start();
        pki = new Pki(directory);
        schema = StageTestSupport.freshSchema();
        StageRegistry registry = StageTestSupport.registry(schema, "pod-a");
        registry.expect(WAITING, 3);
        port = freePort();
        probePort = freePort();
        List<String> args = settings(port, probePort);
        args.add("--sdh.control.auth.jwt.jwk-set-uri=http://127.0.0.1:"
                + keys.getAddress().getPort() + "/jwks");
        args.add("--sdh.control.auth.jwt.issuer-uri=" + ISSUER);
        args.add("--sdh.control.auth.jwt.audience=" + AUDIENCE);
        server = ControlServer.start(cli(), args);
    }

    /** Stops the control API and the key server. */
    @AfterAll
    static void stop()
    {
        if (server != null)
        {
            server.close();
        }
        keys.stop(0);
    }

    /**
     * A control pod whose release its workers haven't let in is held: its
     * readiness answers 503, and so does its API, to all but the release
     * listing, though it is reached directly. Once an operator accepts its
     * release, as after a restore to a time before it was let in
     * (HIPAA-OPERATIONS.md §7 step 4), it serves.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void holdsAPodOfAReleaseNotLetInUntilItIsAccepted() throws Exception
    {
        StageReleases releases = new StageReleases(StageTestSupport.database(),
                schema, "convert", Duration.ofSeconds(10));
        releases.createTablesIfMissing();
        releases.letIn(StageReleases.Release.of(List.of("v1")), "drained");
        String viewer = token("alice", "viewers");
        int heldPort = freePort();
        int heldProbe = freePort();
        try (ConfigurableApplicationContext held = ControlServer.start(
                heldCli(), jwt(settings(heldPort, heldProbe))))
        {
            HttpClient plain = HttpClient.newHttpClient();
            assertThat(plain.send(HttpRequest.newBuilder(URI.create(
                    "http://127.0.0.1:" + heldProbe + "/readyz")).build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode())
                    .isEqualTo(503);
            HttpResponse<String> stuck = get(heldPort, "/api/v1/stuck",
                    viewer);
            assertThat(stuck.statusCode()).isEqualTo(503);
            assertThat(stuck.body()).contains("urn:sdh:control:held");
            assertThat(audit.attributes("control.stuck"))
                    .containsEntry("sdh.decision", "held")
                    .containsEntry("sdh.result", "refused");
            assertThat(get(heldPort, "/api/v1/operations", viewer)
                    .statusCode()).isEqualTo(503);
            HttpResponse<String> version = get(heldPort, "/api/v1/version",
                    viewer);
            assertThat(version.statusCode()).as(version.body())
                    .isEqualTo(200);
        }

        releases.accept(StageReleases.Release.of(List.of("v2")), "ops",
                id -> FailureReason.seal(StageTestSupport.CORRECTION_KEYS,
                        StageTestSupport.CORRECTION_KEK, id, 0, 1,
                        "INC-1 restore to T"));
        int acceptedPort = freePort();
        int acceptedProbe = freePort();
        try (ConfigurableApplicationContext accepted = ControlServer.start(
                heldCli(), jwt(settings(acceptedPort, acceptedProbe))))
        {
            assertThat(HttpClient.newHttpClient().send(HttpRequest
                    .newBuilder(URI.create("http://127.0.0.1:"
                            + acceptedProbe + "/readyz")).build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode())
                    .isEqualTo(200);
            HttpResponse<String> stuck = get(acceptedPort, "/api/v1/stuck",
                    viewer);
            assertThat(stuck.statusCode()).as(stuck.body()).isEqualTo(200);
        }
    }

    /**
     * A caller can't say where it comes from: its {@code X-Forwarded-For}
     * is ignored, though the pod is on Kubernetes, where Spring Boot would
     * believe it by itself. The connection's own address is audited, on an
     * answered call and on an unauthenticated one, and decides whether the
     * network is allowed. The probes answer whatever the networks.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void believesNoCallersHeaderAboutWhereItComesFrom() throws Exception
    {
        int api = freePort();
        int probe = freePort();
        List<String> args = jwt(settings(api, probe));
        args.add("--spring.main.cloud-platform=kubernetes");
        args.add("--server.forward-headers-strategy=native");
        try (ConfigurableApplicationContext open = ControlServer.start(cli(),
                args))
        {
            assertThat(from(api, token("alice", "viewers"), "203.0.113.9")
                    .statusCode()).isEqualTo(200);
            assertThat(audit.attributes("control.stuck"))
                    .containsEntry("client.address", "127.0.0.1")
                    .doesNotContainKey("network.peer.address");
            assertThat(from(api, "none", "203.0.113.9").statusCode())
                    .isEqualTo(401);
            assertThat(audit.attributes("control.unauthenticated"))
                    .containsEntry("client.address", "127.0.0.1");
        }
        args.add("--sdh.control.allowed-networks=203.0.113.0/24");
        try (ConfigurableApplicationContext closed = ControlServer.start(
                cli(), args))
        {
            HttpResponse<String> refused = from(api, token("alice",
                    "viewers"), "203.0.113.9");
            assertThat(refused.statusCode()).isEqualTo(403);
            assertThat(refused.body())
                    .contains("urn:sdh:control:network-not-allowed")
                    .doesNotContain("203.0.113");
            assertThat(audit.attributes("control.network_refused"))
                    .containsEntry("client.address", "127.0.0.1")
                    .containsEntry("sdh.decision", "network-not-allowed")
                    .containsEntry("sdh.result", "refused");
            assertThat(HttpClient.newHttpClient().send(HttpRequest
                    .newBuilder(URI.create("http://127.0.0.1:" + probe
                            + "/readyz")).build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode())
                    .isEqualTo(200);
        }
    }

    /**
     * Behind a proxy the operator names, the call's origin is the address
     * the proxy saw, and what the caller wrote before it isn't read.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void takesTheOriginFromANamedProxy() throws Exception
    {
        int api = freePort();
        List<String> args = jwt(settings(api, freePort()));
        args.add("--sdh.control.trusted-proxies=127.0.0.1");
        args.add("--sdh.control.allowed-networks=203.0.113.0/24");
        try (ConfigurableApplicationContext proxied = ControlServer.start(
                cli(), args))
        {
            String viewer = token("alice", "viewers");
            assertThat(from(api, viewer, "198.51.100.1, 203.0.113.9")
                    .statusCode()).isEqualTo(200);
            assertThat(audit.attributes("control.stuck"))
                    .containsEntry("client.address", "203.0.113.9")
                    .containsEntry("network.peer.address", "127.0.0.1");
            assertThat(from(api, viewer, "203.0.113.9, 198.51.100.1")
                    .statusCode()).isEqualTo(403);
            assertThat(from(api, viewer, "unknown").statusCode())
                    .isEqualTo(403);
        }
        args.add("--sdh.control.trusted-proxies=0.0.0.0/0");
        args.removeIf(each -> each.endsWith("trusted-proxies=127.0.0.1"));
        assertThatThrownBy(() -> ControlServer.start(cli(), args).close())
                .hasStackTraceContaining("sdh.control.trusted-proxies");
    }

    /**
     * Asks for the stuck items over IPv4, with a header saying where from.
     *
     * @param api   the API's port
     * @param token the bearer token
     * @param said  the {@code X-Forwarded-For} header
     * @return the answer
     * @throws Exception if it can't be sent
     */
    static HttpResponse<String> from(int api, String token, String said)
            throws Exception
    {
        return client(pki.clientContext(null)).send(HttpRequest.newBuilder(
                URI.create("https://localhost:" + api + "/api/v1/stuck"))
                .header("Authorization", "Bearer " + token)
                .header("X-Forwarded-For", said).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    /**
     * The token settings, added to a server's.
     *
     * @param args the server's settings
     * @return them, with the issuer's
     */
    static List<String> jwt(List<String> args)
    {
        args.add("--sdh.control.auth.jwt.jwk-set-uri=http://127.0.0.1:"
                + keys.getAddress().getPort() + "/jwks");
        args.add("--sdh.control.auth.jwt.issuer-uri=" + ISSUER);
        args.add("--sdh.control.auth.jwt.audience=" + AUDIENCE);
        return args;
    }

    /**
     * The commands of a test stage that keeps releases, with the release
     * listing; its pods run release v2.
     *
     * @return them
     */
    static AdminCli<StageAdminTest.TestSettings, ReleasedContext> heldCli()
    {
        return new AdminCli<>(new AdminCli.Stage<>("test-stage.jar",
                "test-stage", StageAdminTest.Configuration.class,
                StageAdminTest.TestSettings.class,
                StageAdminTest.TestSettings::telemetry,
                ReleasedContext::new, StageAdminTest::audit),
                List.of(new StuckCommand<ReleasedContext>(),
                        new VersionCommand<ReleasedContext>()));
    }

    /**
     * A test stage's context that keeps releases (its pods' is v2); what
     * the release check and the listing don't use isn't there.
     */
    static final class ReleasedContext
            implements StageAdmin, DrainAdmin, AutoCloseable
    {

        /** The plain stage's context. */
        private final StageAdminTest.Context plain;

        /** The stage's releases. */
        private final StageReleases releases;

        /**
         * Creates the context.
         *
         * @param settings the settings
         */
        ReleasedContext(StageAdminTest.TestSettings settings)
        {
            plain = new StageAdminTest.Context(settings);
            releases = new StageReleases(StageTestSupport.database(),
                    settings.registrySchema(), "convert",
                    Duration.ofSeconds(10));
        }

        @Override
        public String stage()
        {
            return plain.stage();
        }

        @Override
        public String connectorId()
        {
            return plain.connectorId();
        }

        @Override
        public JdbcLeaseStore leases()
        {
            return plain.leases();
        }

        @Override
        public RegistryReport registry()
        {
            return plain.registry();
        }

        @Override
        public Collection<String> releaseVersions()
        {
            return List.of("v2");
        }

        @Override
        public StageReleases stageReleases()
        {
            return releases;
        }

        @Override
        public StageReleases stageReleasesToChange()
        {
            return releases;
        }

        @Override
        public PartWay partWay()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ControlState controlState(boolean change)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public long liveClaims()
        {
            return 0;
        }

        @Override
        public ReprocessStore reprocessRuns()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ReprocessStore reprocessRunsToChange()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ReprocessInputs reprocessInputs()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String version()
        {
            return "v2";
        }

        @Override
        public FailureStore failures()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public FailureStore failuresToChange()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public KeyProvider reasonKeys()
        {
            return StageTestSupport.CORRECTION_KEYS;
        }

        @Override
        public String reasonKek()
        {
            return StageTestSupport.CORRECTION_KEK;
        }

        @Override
        public String changed(UUID itemId, AuditRecord record)
        {
            return null;
        }

        @Override
        public void close()
        {
            plain.close();
        }
    }

    /**
     * A GET of the API on a port.
     *
     * @param apiPort the API's port
     * @param path    the path
     * @param token   the bearer token
     * @return the answer
     * @throws Exception if it can't be sent
     */
    static HttpResponse<String> get(int apiPort, String path, String token)
            throws Exception
    {
        return client().send(HttpRequest.newBuilder(URI.create(
                "https://localhost:" + apiPort + path))
                .header("Authorization", "Bearer " + token).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    /**
     * The settings every server here is started with: the test's database
     * and registry, its certificates, and its permissions.
     *
     * @param port      the API's port
     * @param probePort the probe port
     * @return the arguments
     */
    static List<String> settings(int port, int probePort)
    {
        List<String> args = new ArrayList<>();
        args.add("--sdh.lease.jdbc.url="
                + StageTestSupport.POSTGRES.getJdbcUrl("postgres", "postgres"));
        args.add("--sdh.lease.jdbc.username=postgres");
        args.add("--sdh.lease.jdbc.password=postgres");
        args.add("--sdh.lease.jdbc.table=" + schema + "_lease");
        args.add("--sdh.registry-schema=" + schema);
        args.add("--sdh.control.port=" + port);
        args.add("--sdh.control.probe-port=" + probePort);
        args.add("--sdh.control.tls.certificate=" + pki.serverCertificate);
        args.add("--sdh.control.tls.key=" + pki.serverKey);
        args.add("--sdh.control.permissions[pipeline.view]=viewers,auditors");
        args.add("--sdh.control.permissions[audit.read]=auditors");
        return args;
    }

    /**
     * The test stage's commands: status and stuck, with the audit
     * journal's.
     *
     * @return them
     */
    static AdminCli<StageAdminTest.TestSettings, StageAdminTest.Context>
            cli()
    {
        return new AdminCli<>(new AdminCli.Stage<>("test-stage.jar",
                "test-stage", StageAdminTest.Configuration.class,
                StageAdminTest.TestSettings.class,
                StageAdminTest.TestSettings::telemetry,
                StageAdminTest.Context::new, StageAdminTest::audit),
                List.of(new StageStatusCommand<StageAdminTest.Context>(),
                        new StuckCommand<StageAdminTest.Context>()));
    }

    /**
     * A request with no token, a token for another audience, an expired
     * one, one issued for longer than an hour, or one signed by another
     * key is refused as unauthenticated, names no detail, and is audited
     * by its reason's class with the request ID the answer carries.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void refusesARequestWithoutAValidToken() throws Exception
    {
        Instant now = Instant.now();
        List<String> bad = List.of(
                token(ISSUER_KEY, AUDIENCE, "alice", List.of("viewers"),
                        now.minusSeconds(600), now.minusSeconds(300)),
                token(ISSUER_KEY, "someone-else", "alice",
                        List.of("viewers"), now, now.plusSeconds(300)),
                token(ISSUER_KEY, AUDIENCE, "alice", List.of("viewers"),
                        now, now.plus(Duration.ofHours(2))),
                token(OTHER_KEY, AUDIENCE, "alice", List.of("viewers"), now,
                        now.plusSeconds(300)));
        HttpResponse<String> none = get("/api/v1/stuck", null);
        assertThat(none.statusCode()).isEqualTo(401);
        assertThat(none.headers().firstValue("WWW-Authenticate"))
                .hasValue("Bearer");
        assertThat(field(none.body(), "title")).isEqualTo("unauthenticated");
        String first = none.headers().firstValue("X-Request-Id")
                .orElseThrow();
        for (String token : bad)
        {
            HttpResponse<String> refused = get("/api/v1/stuck", token);
            assertThat(refused.statusCode()).as(refused.body())
                    .isEqualTo(401);
            assertThat(refused.body()).doesNotContain("alice")
                    .doesNotContain("audience").doesNotContain("expired");
            assertThat(refused.headers().firstValue("X-Request-Id"))
                    .isPresent();
        }
        assertThat(audit.names()).hasSize(5)
                .containsOnly("control.unauthenticated");
        assertThat(audit.attributes("control.unauthenticated"))
                .containsEntry("sdh.auth", "jwt")
                .containsEntry("sdh.decision", "unauthenticated")
                .containsEntry("sdh.result", "refused")
                .containsEntry("sdh.request_id", first);
        assertThat(audit.all("control.unauthenticated"))
                .extracting(event -> event.get("sdh.reason"))
                .containsExactly("no-credential", "expired", "audience",
                        "lifetime", "signature");
    }

    /**
     * A query with its permission is answered with the operation's own
     * answer, and audited with the token's principal, its permission, the
     * decision and the request's ID, which the answer carries.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void answersAQueryWithItsPermissionAndAuditsIt() throws Exception
    {
        HttpResponse<String> stuck = get("/api/v1/stuck?idle=0",
                token("alice", "viewers"));

        assertThat(stuck.statusCode()).as(stuck.body()).isEqualTo(200);
        assertThat(stuck.headers().firstValue("Content-Type"))
                .hasValueSatisfying(type ->
                        assertThat(type).startsWith("application/json"));
        assertThat(stuck.headers().firstValue("Cache-Control"))
                .hasValue("no-store");
        Map<String, Object> answer = JSONObjectUtils.parse(stuck.body());
        assertThat(answer).containsEntry("idle", "PT0S");
        assertThat(answer.get("items").toString())
                .contains(WAITING.toString());
        String requestId = stuck.headers().firstValue("X-Request-Id")
                .orElseThrow();
        assertThat(audit.attributes("control.stuck"))
                .containsEntry("sdh.operator", "alice")
                .containsEntry("sdh.auth", "jwt")
                .containsEntry("sdh.permission", "pipeline.view")
                .containsEntry("sdh.decision", "allowed")
                .containsEntry("sdh.request_id", requestId)
                .containsEntry("sdh.result", "ok");

        HttpResponse<String> status = get("/api/v1/items/" + WAITING
                + "/status", token("alice", "viewers"));
        assertThat(status.statusCode()).as(status.body()).isEqualTo(200);
        assertThat(status.body()).contains(WAITING.toString());
    }

    /**
     * Health, settings, compliance and the support bundle answer with
     * {@code pipeline.view}; the bundle holds the API's recent operations
     * and no secret.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void answersTheSupportQueries() throws Exception
    {
        for (String path : List.of("/health", "/settings", "/compliance",
                "/locations"))
        {
            HttpResponse<String> answer = get("/api/v1" + path,
                    token("alice", "viewers"));
            assertThat(answer.statusCode()).as(path + answer.body())
                    .isEqualTo(200);
            assertThat(answer.body()).doesNotContain("password\":\"postgres");
        }
        HttpResponse<String> bundle = get("/api/v1/support-bundle",
                token("alice", "viewers"));
        assertThat(bundle.statusCode()).as(bundle.body()).isEqualTo(200);
        Map<String, Object> answer = JSONObjectUtils.parse(bundle.body());
        assertThat(answer).containsEntry("generatedBy", "alice")
                .containsKeys("health", "settings", "compliance", "locations",
                        "control", "status");
        assertThat(answer.get("operations")).isInstanceOf(List.class);
        assertThat(bundle.body()).doesNotContain("password\":\"postgres");
        assertThat(audit.attributes("control.support_bundle"))
                .containsEntry("sdh.permission", "pipeline.view")
                .containsEntry("sdh.result", "ok");
        assertThat(get("/api/v1/support-bundle", token("bob", "nobody"))
                .statusCode()).isEqualTo(403);
    }

    /**
     * A query without its permission is refused and audited as denied;
     * so is a caller with no roles. The audit journal's checks need
     * {@code audit.read}, and with it find the API's own chain.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void refusesAQueryWithoutItsPermission() throws Exception
    {
        HttpResponse<String> denied = get("/api/v1/audit/verify",
                token("alice", "viewers"));
        assertThat(denied.statusCode()).isEqualTo(403);
        assertThat(field(denied.body(), "title"))
                .isEqualTo("permission-required");
        assertThat(field(denied.body(), "detail")).contains("audit.read");
        assertThat(audit.attributes("control.audit_verify"))
                .containsEntry("sdh.operator", "alice")
                .containsEntry("sdh.permission", "audit.read")
                .containsEntry("sdh.decision", "denied")
                .containsEntry("sdh.result", "refused");

        HttpResponse<String> nobody = get("/api/v1/stuck",
                token("mallory"));
        assertThat(nobody.statusCode()).isEqualTo(403);

        HttpResponse<String> verified = get("/api/v1/audit/verify",
                token("carol", "auditors"));
        assertThat(verified.statusCode()).as(verified.body()).isEqualTo(200);
        assertThat(verified.body()).contains("test/test-stage/control");
    }

    /**
     * A parameter the route doesn't take, a malformed value, an operation
     * the stage doesn't have, or a method a query's path doesn't take is
     * refused, and nothing runs.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void refusesWhatTheRouteDoesNotTake() throws Exception
    {
        String token = token("alice", "viewers");
        HttpResponse<String> unknown = get("/api/v1/stuck?accept=true",
                token);
        assertThat(unknown.statusCode()).isEqualTo(400);
        assertThat(field(unknown.body(), "title")).isEqualTo("bad-request");

        HttpResponse<String> malformed = get("/api/v1/items/not-a-uuid"
                + "/status", token);
        assertThat(malformed.statusCode()).isEqualTo(400);

        HttpResponse<String> absent = get("/api/v1/version", token);
        assertThat(absent.statusCode()).isEqualTo(404);
        assertThat(field(absent.body(), "title"))
                .isEqualTo("not-on-this-stage");

        HttpResponse<String> post = client().send(HttpRequest.newBuilder(
                URI.create("https://localhost:" + port + "/api/v1/stuck"))
                .header("Authorization", "Bearer " + token)
                .POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(post.statusCode()).isEqualTo(404);
    }

    /**
     * The probe port serves liveness and readiness without a token, and
     * nothing else; the API's port doesn't serve the probes. The OpenAPI
     * description is served to any authenticated caller.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void servesTheProbesOnTheProbePortOnly() throws Exception
    {
        HttpClient plain = HttpClient.newHttpClient();
        for (String probe : List.of("/livez", "/readyz"))
        {
            assertThat(plain.send(HttpRequest.newBuilder(URI.create(
                    "http://127.0.0.1:" + probePort + probe)).build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode())
                    .isEqualTo(200);
            assertThat(get(probe, null).statusCode()).isEqualTo(401);
        }
        assertThat(plain.send(HttpRequest.newBuilder(URI.create(
                "http://127.0.0.1:" + probePort + "/api/v1/stuck"))
                .header("Authorization", "Bearer " + token("alice",
                        "viewers")).build(),
                HttpResponse.BodyHandlers.ofString()).statusCode())
                .isIn(401, 403);

        HttpResponse<String> openapi = get("/api/v1/openapi.yaml",
                token("mallory"));
        assertThat(openapi.statusCode()).isEqualTo(200);
        assertThat(openapi.body()).startsWith("openapi: 3.1.0");
    }

    /**
     * With client certificates, a listed subject is let in with its
     * roles; an unlisted one, even from the trusted CA, is refused.
     *
     * @param directory where the client's certificates go
     * @throws Exception if the test fails to run
     */
    @Test
    void letsInAListedClientCertificate(@TempDir Path directory)
            throws Exception
    {
        int mtlsPort = freePort();
        List<String> args = settings(mtlsPort, freePort());
        args.add("--sdh.control.auth.mode=mtls");
        args.add("--sdh.control.auth.mtls.trusted-ca=" + pki.caCertificate);
        // A subject's name holds commas and equals signs, so its roles are
        // given in YAML, its name in brackets, as a deployment gives them.
        Path roles = Files.writeString(directory.resolve("roles.yml"), """
                sdh.control.auth.mtls.roles:
                  "[CN=ops-tool,O=SDH Test]": [viewers]
                """);
        args.add("--spring.config.additional-location=file:" + roles);
        try (ConfigurableApplicationContext mtls =
                ControlServer.start(cli(), args))
        {
            HttpClient listed = client(pki.clientContext(
                    pki.issue("CN=ops-tool,O=SDH Test", false)));
            HttpResponse<String> answered = listed.send(HttpRequest
                    .newBuilder(URI.create("https://localhost:" + mtlsPort
                            + "/api/v1/stuck")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(answered.statusCode()).as(answered.body())
                    .isEqualTo(200);
            assertThat(audit.attributes("control.stuck"))
                    .containsEntry("sdh.operator", "cn=ops-tool,o=sdh test")
                    .containsEntry("sdh.auth", "mtls");

            HttpClient unlisted = client(pki.clientContext(
                    pki.issue("CN=intruder,O=SDH Test", false)));
            assertThat(unlisted.send(HttpRequest.newBuilder(URI.create(
                    "https://localhost:" + mtlsPort + "/api/v1/stuck"))
                    .build(), HttpResponse.BodyHandlers.ofString())
                    .statusCode()).isEqualTo(401);
        }
    }

    /**
     * With a revocation list, a revoked client certificate is refused in
     * the handshake though its subject is listed, and another of the same
     * subject is let in; a new list is taken up without a restart; and a
     * list that can't be read keeps the API from starting.
     *
     * @param directory where the client's certificates and list go
     * @throws Exception if the test fails to run
     */
    @Test
    void refusesARevokedClientCertificate(@TempDir Path directory)
            throws Exception
    {
        Pki.Issued revoked = pki.issue("CN=ops-tool,O=SDH Test", false);
        Pki.Issued current = pki.issue("CN=ops-tool,O=SDH Test", false);
        Path crl = directory.resolve("ca.crl");
        pki.crl(crl, revoked.certificate());
        int mtlsPort = freePort();
        List<String> args = settings(mtlsPort, freePort());
        args.add("--sdh.control.auth.mode=mtls");
        args.add("--sdh.control.auth.mtls.trusted-ca=" + pki.caCertificate);
        args.add("--sdh.control.auth.mtls.crl=" + crl);
        args.add("--sdh.control.auth.mtls.crl-reload=200ms");
        Path roles = Files.writeString(directory.resolve("roles.yml"), """
                sdh.control.auth.mtls.roles:
                  "[CN=ops-tool,O=SDH Test]": [viewers]
                """);
        args.add("--spring.config.additional-location=file:" + roles);
        URI stuck = URI.create("https://localhost:" + mtlsPort
                + "/api/v1/stuck");
        try (ConfigurableApplicationContext mtls =
                ControlServer.start(cli(), args))
        {
            assertThat(status(current, stuck)).isEqualTo(200);
            assertThatThrownBy(() -> status(revoked, stuck))
                    .isInstanceOf(IOException.class);

            pki.crl(crl, revoked.certificate(), current.certificate());
            Instant deadline = Instant.now().plusSeconds(20);
            boolean refused = false;
            while (!refused && Instant.now().isBefore(deadline))
            {
                try
                {
                    status(current, stuck);
                    Thread.sleep(100);
                }
                catch (IOException handshake)
                {
                    refused = true;
                }
            }
            assertThat(refused).as("the new list taken up").isTrue();
        }

        Files.writeString(crl, "not a list");
        assertThatThrownBy(() -> ControlServer.start(cli(), args).close())
                .rootCause().hasMessageContaining(
                        "sdh.control.auth.mtls.crl holds no certificate"
                                + " revocation list");
    }

    /**
     * With OCSP, a client certificate its CA's responder says is revoked
     * is refused in the handshake and one it says is good is let in; the
     * good answer is cached until its next update, so the responder isn't
     * asked again, and the certificate is let in after it goes; once it
     * can't be reached, a certificate with no answer cached, and no list
     * to fall back on, is refused (DESIGN.md (jm)).
     *
     * @param directory where the client's certificates go
     * @throws Exception if the test fails to run
     */
    @Test
    void asksTheResponderAboutAClientCertificate(@TempDir Path directory)
            throws Exception
    {
        try (OcspResponder responder = new OcspResponder(pki.root()))
        {
            Pki.Issued revoked = pki.issue(pki.root(),
                    "CN=ops-tool,O=SDH Test", responder.uri());
            Pki.Issued current = pki.issue(pki.root(),
                    "CN=ops-tool,O=SDH Test", responder.uri());
            Pki.Issued unasked = pki.issue(pki.root(),
                    "CN=ops-tool,O=SDH Test", responder.uri());
            responder.revoke(revoked.certificate());
            int mtlsPort = freePort();
            List<String> args = settings(mtlsPort, freePort());
            args.add("--sdh.control.auth.mode=mtls");
            args.add("--sdh.control.auth.mtls.trusted-ca="
                    + pki.caCertificate);
            args.add("--sdh.control.auth.mtls.ocsp=true");
            Path roles = Files.writeString(directory.resolve("roles.yml"),
                    """
                    sdh.control.auth.mtls.roles:
                      "[CN=ops-tool,O=SDH Test]": [viewers]
                    """);
            args.add("--spring.config.additional-location=file:" + roles);
            URI stuck = URI.create("https://localhost:" + mtlsPort
                    + "/api/v1/stuck");
            try (ConfigurableApplicationContext mtls =
                    ControlServer.start(cli(), args))
            {
                assertThat(status(current, stuck)).isEqualTo(200);
                int asked = responder.asked();
                assertThat(asked).isPositive();
                assertThat(status(current, stuck)).isEqualTo(200);
                assertThat(responder.asked()).as("cached").isEqualTo(asked);
                assertThatThrownBy(() -> status(revoked, stuck))
                        .isInstanceOf(IOException.class);

                responder.close();
                assertThat(status(current, stuck))
                        .as("its answer still current").isEqualTo(200);
                assertThatThrownBy(() -> status(unasked, stuck))
                        .as("no status, no list: refused")
                        .isInstanceOf(IOException.class);
            }
        }
    }

    /**
     * A client certificate from an intermediate CA is checked against
     * that CA's list, and the intermediate against the root's: with both
     * lists in the file, one the intermediate revoked is refused and
     * another let in; without the root's list, the intermediate's status
     * can't be had, and every such certificate is refused.
     *
     * @param directory where the client's certificates and lists go
     * @throws Exception if the test fails to run
     */
    @Test
    void checksEachCaOfAChain(@TempDir Path directory) throws Exception
    {
        Pki.Ca intermediate = pki.intermediate("CN=Control Test Issuing CA,"
                + "O=SDH Test");
        Pki.Issued revoked = pki.issue(intermediate,
                "CN=ops-tool,O=SDH Test", null);
        Pki.Issued current = pki.issue(intermediate,
                "CN=ops-tool,O=SDH Test", null);
        Path crl = directory.resolve("cas.crl");
        pki.write(crl, pki.crl(pki.root()),
                pki.crl(intermediate, revoked.certificate()));
        int mtlsPort = freePort();
        List<String> args = settings(mtlsPort, freePort());
        args.add("--sdh.control.auth.mode=mtls");
        args.add("--sdh.control.auth.mtls.trusted-ca=" + pki.caCertificate);
        args.add("--sdh.control.auth.mtls.crl=" + crl);
        Path roles = Files.writeString(directory.resolve("roles.yml"), """
                sdh.control.auth.mtls.roles:
                  "[CN=ops-tool,O=SDH Test]": [viewers]
                """);
        args.add("--spring.config.additional-location=file:" + roles);
        URI stuck = URI.create("https://localhost:" + mtlsPort
                + "/api/v1/stuck");
        X509Certificate chain = intermediate.certificate();
        try (ConfigurableApplicationContext mtls =
                ControlServer.start(cli(), args))
        {
            assertThat(status(current, stuck, chain)).isEqualTo(200);
            assertThatThrownBy(() -> status(revoked, stuck, chain))
                    .isInstanceOf(IOException.class);
        }

        pki.write(crl, pki.crl(intermediate, revoked.certificate()));
        try (ConfigurableApplicationContext mtls =
                ControlServer.start(cli(), args))
        {
            assertThatThrownBy(() -> status(current, stuck, chain))
                    .as("no list for the intermediate itself")
                    .isInstanceOf(IOException.class);
        }
    }

    /**
     * The status of a {@code GET} sent with a client certificate, on a
     * new connection.
     *
     * @param client the client certificate
     * @param uri    where to
     * @return the status
     * @throws Exception if it can't be sent, as when the handshake is
     *                   refused
     */
    private static int status(Pki.Issued client, URI uri) throws Exception
    {
        return status(client, uri, pki.ca);
    }

    /**
     * The status of a {@code GET} sent with a client certificate and the
     * chain it presents, on a new connection.
     *
     * @param client the client certificate
     * @param uri    where to
     * @param chain  the CA certificates the client presents with it
     * @return the status
     * @throws Exception if it can't be sent, as when the handshake is
     *                   refused
     */
    private static int status(Pki.Issued client, URI uri,
            X509Certificate... chain) throws Exception
    {
        try (HttpClient http = client(pki.clientContext(client, chain)))
        {
            return http.send(HttpRequest.newBuilder(uri).build(),
                    HttpResponse.BodyHandlers.discarding()).statusCode();
        }
    }

    /**
     * The API doesn't start without the settings to authenticate its
     * callers, with a permission it doesn't know, with a public base path
     * that isn't a plain path, or with an address that names none.
     */
    @Test
    void doesNotStartWithoutAWayToAuthenticate()
    {
        List<String> noAudience = settings(freePort(), freePort());
        noAudience.add("--sdh.control.auth.jwt.issuer-uri=" + ISSUER);
        assertThatThrownBy(() -> ControlServer.start(cli(), noAudience)
                .close())
                .rootCause().hasMessageContaining(
                        "sdh.control.auth.jwt.audience is required");

        List<String> unknown = settings(freePort(), freePort());
        unknown.add("--sdh.control.auth.jwt.issuer-uri=" + ISSUER);
        unknown.add("--sdh.control.auth.jwt.audience=" + AUDIENCE);
        unknown.add("--sdh.control.permissions[pipeline.everything]=all");
        assertThatThrownBy(() -> ControlServer.start(cli(), unknown)
                .close())
                .rootCause().hasMessageContaining("pipeline.everything");

        for (String wrong : List.of("pipelines/claims", "/pipelines/claims/",
                "/pipelines/../claims", "/a b", "/a?b"))
        {
            List<String> path = settings(freePort(), freePort());
            path.add("--sdh.control.auth.jwt.issuer-uri=" + ISSUER);
            path.add("--sdh.control.auth.jwt.audience=" + AUDIENCE);
            path.add("--sdh.control.public-base-path=" + wrong);
            assertThatThrownBy(() -> ControlServer.start(cli(), path)
                    .close()).as(wrong)
                    .rootCause().hasMessageContaining(
                            "sdh.control.public-base-path must be a path");
        }

        List<String> nowhere = settings(freePort(), freePort());
        nowhere.add("--sdh.control.auth.jwt.issuer-uri=" + ISSUER);
        nowhere.add("--sdh.control.auth.jwt.audience=" + AUDIENCE);
        nowhere.add("--sdh.control.address=no-such-host.invalid");
        assertThatThrownBy(() -> ControlServer.start(cli(), nowhere)
                .close())
                .rootCause().hasMessageContaining(
                        "sdh.control.address names no address");
    }

    /**
     * Sends a {@code GET} to the API.
     *
     * @param path  the path
     * @param token the bearer token; null for none
     * @return the response
     * @throws Exception if it can't be sent
     */
    static HttpResponse<String> get(String path, String token)
            throws Exception
    {
        HttpRequest.Builder request = HttpRequest.newBuilder(
                URI.create("https://localhost:" + port + path));
        if (token != null)
        {
            request.header("Authorization", "Bearer " + token);
        }
        return client().send(request.build(),
                HttpResponse.BodyHandlers.ofString());
    }

    /**
     * A good token for five minutes.
     *
     * @param subject the caller
     * @param roles   its roles
     * @return the token
     * @throws Exception if it can't be signed
     */
    static String token(String subject, String... roles) throws Exception
    {
        Instant now = Instant.now();
        return token(ISSUER_KEY, AUDIENCE, subject, List.of(roles), now,
                now.plusSeconds(300));
    }

    /**
     * A token.
     *
     * @param key      the key it is signed with
     * @param audience its audience
     * @param subject  its subject
     * @param roles    its groups
     * @param issued   when it was issued
     * @param expires  when it expires
     * @return the token
     * @throws Exception if it can't be signed
     */
    static String token(ECKey key, String audience, String subject,
            List<String> roles, Instant issued, Instant expires)
            throws Exception
    {
        SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.ES256)
                .keyID(key.getKeyID()).build(),
                new JWTClaimsSet.Builder().issuer(ISSUER).subject(subject)
                        .audience(audience).claim("groups", roles)
                        .issueTime(Date.from(issued))
                        .expirationTime(Date.from(expires)).build());
        jwt.sign(new ECDSASigner(key));
        return jwt.serialize();
    }

    /**
     * A field of a JSON answer, as text.
     *
     * @param json  the answer
     * @param field the field
     * @return its value
     * @throws Exception if the answer isn't JSON
     */
    static String field(String json, String field) throws Exception
    {
        return String.valueOf(JSONObjectUtils.parse(json).get(field));
    }

    /**
     * A client trusting the test CA.
     *
     * @return the client
     * @throws Exception if its context can't be made
     */
    static HttpClient client() throws Exception
    {
        return client(pki.clientContext(null));
    }

    /**
     * A client with a TLS context.
     *
     * @param context the context
     * @return the client
     */
    static HttpClient client(SSLContext context)
    {
        return HttpClient.newBuilder().sslContext(context)
                .connectTimeout(Duration.ofSeconds(10)).build();
    }

    /**
     * A port nothing listens on.
     *
     * @return the port
     */
    static int freePort()
    {
        try (ServerSocket socket = new ServerSocket(0))
        {
            return socket.getLocalPort();
        }
        catch (IOException failure)
        {
            throw new IllegalStateException(failure);
        }
    }

    /**
     * A CA, the server's certificate for {@code localhost}, and client
     * certificates, written as PEM files where the server needs them.
     */
    static final class Pki
    {

        /** The CA's name. */
        private final X500Name caName;

        /** The CA's certificate. */
        final X509Certificate ca;

        /** The CA's key. */
        private final PrivateKey caKey;

        /** The server's certificate chain, a PEM file. */
        final Path serverCertificate;

        /** The server's key, a PEM file. */
        final Path serverKey;

        /** The CA's certificate, a PEM file. */
        final Path caCertificate;

        /**
         * Makes the CA and the server's certificate, and writes them.
         *
         * @param directory where the files go
         * @throws Exception if they can't be made or written
         */
        Pki(Path directory) throws Exception
        {
            caName = name("CN=Control Test CA,O=SDH Test");
            KeyPair caKeys = ec();
            caKey = caKeys.getPrivate();
            JcaX509v3CertificateBuilder builder = builder(caName, caKeys);
            builder.addExtension(Extension.basicConstraints, true,
                    new BasicConstraints(true));
            builder.addExtension(Extension.keyUsage, true, new KeyUsage(
                    KeyUsage.keyCertSign | KeyUsage.cRLSign));
            ca = sign(builder);
            Issued server = issue("CN=localhost,O=SDH Test", true);
            serverCertificate = Files.writeString(
                    directory.resolve("server.crt"),
                    pem("CERTIFICATE", server.certificate().getEncoded())
                            + pem("CERTIFICATE", ca.getEncoded()));
            serverKey = Files.writeString(directory.resolve("server.key"),
                    pem("PRIVATE KEY", server.key().getEncoded()));
            caCertificate = Files.writeString(directory.resolve("ca.crt"),
                    pem("CERTIFICATE", ca.getEncoded()));
        }

        /**
         * A certificate and its key.
         *
         * @param certificate the certificate
         * @param key         its private key
         */
        record Issued(X509Certificate certificate, PrivateKey key)
        {
        }

        /**
         * A CA: its name, certificate and key.
         *
         * @param name        its name
         * @param certificate its certificate
         * @param key         its key
         */
        record Ca(X500Name name, X509Certificate certificate, PrivateKey key)
        {
        }

        /**
         * The root CA, the one the server trusts.
         *
         * @return it
         */
        Ca root()
        {
            return new Ca(caName, ca, caKey);
        }

        /**
         * An intermediate CA, issued by the root.
         *
         * @param subject its name
         * @return it
         * @throws Exception if it can't be made
         */
        Ca intermediate(String subject) throws Exception
        {
            KeyPair keys = ec();
            X500Name name = name(subject);
            JcaX509v3CertificateBuilder builder = builder(caName, name,
                    keys);
            builder.addExtension(Extension.basicConstraints, true,
                    new BasicConstraints(0));
            builder.addExtension(Extension.keyUsage, true, new KeyUsage(
                    KeyUsage.keyCertSign | KeyUsage.cRLSign));
            return new Ca(name, sign(builder, caKey), keys.getPrivate());
        }

        /**
         * Issues a client certificate from a CA, naming an OCSP
         * responder if given.
         *
         * @param issuer  the CA
         * @param subject its subject
         * @param ocsp    the responder, in its authority information
         *                access; null for none
         * @return the certificate and its key
         * @throws Exception if it can't be made
         */
        Issued issue(Ca issuer, String subject, URI ocsp) throws Exception
        {
            KeyPair keys = ec();
            JcaX509v3CertificateBuilder builder = builder(issuer.name(),
                    name(subject), keys);
            if (ocsp != null)
            {
                builder.addExtension(Extension.authorityInfoAccess, false,
                        new AuthorityInformationAccess(
                                AccessDescription.id_ad_ocsp,
                                new GeneralName(
                                        GeneralName.uniformResourceIdentifier,
                                        ocsp.toString())));
            }
            return new Issued(sign(builder, issuer.key()),
                    keys.getPrivate());
        }

        /**
         * A CA's revocation list, PEM, current for a day.
         *
         * @param issuer  the CA
         * @param revoked the certificates it revokes
         * @return the list
         * @throws Exception if it can't be made
         */
        String crl(Ca issuer, X509Certificate... revoked) throws Exception
        {
            Instant now = Instant.now();
            X509v2CRLBuilder builder = new X509v2CRLBuilder(issuer.name(),
                    Date.from(now.minusSeconds(60)));
            builder.setNextUpdate(Date.from(now.plus(Duration.ofDays(1))));
            for (X509Certificate each : revoked)
            {
                builder.addCRLEntry(each.getSerialNumber(),
                        Date.from(now.minusSeconds(60)),
                        CRLReason.keyCompromise);
            }
            X509CRLHolder signed = builder.build(new JcaContentSignerBuilder(
                    "SHA256withECDSA").build(issuer.key()));
            return pem("X509 CRL", signed.getEncoded());
        }

        /**
         * Writes lists to one file, replacing it at once.
         *
         * @param file  where they go
         * @param lists the lists, PEM
         * @throws Exception if they can't be written
         */
        void write(Path file, String... lists) throws Exception
        {
            Path written = Files.writeString(file.resolveSibling(
                    file.getFileName() + ".new"), String.join("", lists));
            Files.move(written, file, StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE);
        }

        /**
         * Issues a certificate from the CA.
         *
         * @param subject its subject
         * @param server  whether it is the server's, for localhost
         * @return the certificate and its key
         * @throws Exception if it can't be made
         */
        Issued issue(String subject, boolean server) throws Exception
        {
            KeyPair keys = ec();
            JcaX509v3CertificateBuilder builder = builder(name(subject),
                    keys);
            if (server)
            {
                builder.addExtension(Extension.subjectAlternativeName, false,
                        new GeneralNames(new GeneralName[] {
                            new GeneralName(GeneralName.dNSName,
                                    "localhost"),
                            new GeneralName(GeneralName.iPAddress,
                                    "127.0.0.1")}));
            }
            return new Issued(sign(builder), keys.getPrivate());
        }

        /**
         * Writes the CA's revocation list, PEM, current for a day.
         *
         * @param file    where it goes
         * @param revoked the certificates it revokes
         * @throws Exception if it can't be made or written
         */
        void crl(Path file, X509Certificate... revoked) throws Exception
        {
            write(file, crl(root(), revoked));
        }

        /**
         * A client's TLS context that trusts the CA's servers and, if
         * given, presents a client certificate with the root's.
         *
         * @param client the client certificate; null for none
         * @return the context
         * @throws Exception if it can't be made
         */
        SSLContext clientContext(Issued client) throws Exception
        {
            return clientContext(client, ca);
        }

        /**
         * A client's TLS context that trusts the CA's servers and, if
         * given, presents a client certificate with a chain.
         *
         * @param client the client certificate; null for none
         * @param chain  the CA certificates presented with it
         * @return the context
         * @throws Exception if it can't be made
         */
        SSLContext clientContext(Issued client, X509Certificate... chain)
                throws Exception
        {
            KeyStore trust = KeyStore.getInstance("PKCS12");
            trust.load(null, null);
            trust.setCertificateEntry("ca", ca);
            TrustManagerFactory trusted = TrustManagerFactory.getInstance(
                    TrustManagerFactory.getDefaultAlgorithm());
            trusted.init(trust);
            KeyManagerFactory keys = null;
            if (client != null)
            {
                KeyStore store = KeyStore.getInstance("PKCS12");
                store.load(null, null);
                Certificate[] presented = new Certificate[chain.length + 1];
                presented[0] = client.certificate();
                System.arraycopy(chain, 0, presented, 1, chain.length);
                store.setKeyEntry("client", client.key(), new char[0],
                        presented);
                keys = KeyManagerFactory.getInstance(
                        KeyManagerFactory.getDefaultAlgorithm());
                keys.init(store, new char[0]);
            }
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(keys == null ? null : keys.getKeyManagers(),
                    trusted.getTrustManagers(), new SecureRandom());
            return context;
        }

        /**
         * A certificate builder from the CA, valid from a minute ago for a
         * day.
         *
         * @param subject its subject
         * @param keys    its keys
         * @return the builder
         */
        private JcaX509v3CertificateBuilder builder(X500Name subject,
                KeyPair keys)
        {
            return builder(caName, subject, keys);
        }

        /**
         * A certificate builder from an issuer, valid from a minute ago
         * for a day.
         *
         * @param issuer  its issuer's name
         * @param subject its subject
         * @param keys    its keys
         * @return the builder
         */
        private static JcaX509v3CertificateBuilder builder(X500Name issuer,
                X500Name subject, KeyPair keys)
        {
            Instant now = Instant.now();
            return new JcaX509v3CertificateBuilder(issuer,
                    new BigInteger(64, new SecureRandom()),
                    Date.from(now.minusSeconds(60)),
                    Date.from(now.plus(Duration.ofDays(1))), subject,
                    keys.getPublic());
        }

        /**
         * Signs a certificate with the CA's key.
         *
         * @param builder the certificate
         * @return it, signed
         * @throws Exception if it can't be signed
         */
        private X509Certificate sign(JcaX509v3CertificateBuilder builder)
                throws Exception
        {
            return sign(builder, caKey);
        }

        /**
         * Signs a certificate with an issuer's key.
         *
         * @param builder the certificate
         * @param key     the issuer's key
         * @return it, signed
         * @throws Exception if it can't be signed
         */
        private static X509Certificate sign(
                JcaX509v3CertificateBuilder builder, PrivateKey key)
                throws Exception
        {
            return new JcaX509CertificateConverter().getCertificate(
                    builder.build(new JcaContentSignerBuilder(
                            "SHA256withECDSA").build(key)));
        }

        /**
         * A name as RFC 2253 reads it, as the JDK does.
         *
         * @param name the name
         * @return the name
         */
        static X500Name name(String name)
        {
            return X500Name.getInstance(
                    new X500Principal(name).getEncoded());
        }

        /**
         * A new P-256 key pair.
         *
         * @return the keys
         * @throws Exception if they can't be made
         */
        static KeyPair ec() throws Exception
        {
            KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
            generator.initialize(new ECGenParameterSpec("secp256r1"));
            return generator.generateKeyPair();
        }

        /**
         * PEM text.
         *
         * @param type the PEM type
         * @param der  the encoded object
         * @return the text
         */
        static String pem(String type, byte[] der)
        {
            return "-----BEGIN " + type + "-----\n"
                    + Base64.getMimeEncoder(64, "\n".getBytes(UTF_8))
                            .encodeToString(der)
                    + "\n-----END " + type + "-----\n";
        }
    }

    /**
     * An OCSP responder for a CA, signing with the CA's own key: good for
     * every certificate but those revoked. It answers GET and POST, as
     * the JDK sends either.
     */
    static final class OcspResponder implements AutoCloseable
    {

        /** The CA it answers for. */
        private final Pki.Ca ca;

        /** The serial numbers revoked. */
        private final Set<BigInteger> revoked =
                ConcurrentHashMap.newKeySet();

        /** How many requests it answered. */
        private final AtomicInteger asked = new AtomicInteger();

        /** Its server. */
        private final HttpServer server;

        /**
         * Starts it on a free port.
         *
         * @param ca the CA it answers for
         * @throws IOException if it can't listen
         */
        OcspResponder(Pki.Ca ca) throws IOException
        {
            this.ca = ca;
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0),
                    0);
            server.createContext("/", exchange ->
            {
                try (exchange)
                {
                    byte[] request;
                    if ("POST".equals(exchange.getRequestMethod()))
                    {
                        request = exchange.getRequestBody().readAllBytes();
                    }
                    else
                    {
                        String path = exchange.getRequestURI().getRawPath();
                        request = Base64.getDecoder().decode(
                                URLDecoder.decode(path.substring(
                                        path.lastIndexOf('/') + 1), UTF_8));
                    }
                    byte[] response = answer(request);
                    exchange.getResponseHeaders().add("Content-Type",
                            "application/ocsp-response");
                    exchange.sendResponseHeaders(200, response.length);
                    exchange.getResponseBody().write(response);
                    asked.incrementAndGet();
                }
                catch (Exception failure)
                {
                    exchange.sendResponseHeaders(500, -1);
                }
            });
            server.start();
        }

        /**
         * Where it answers.
         *
         * @return its URI
         */
        URI uri()
        {
            return URI.create("http://127.0.0.1:"
                    + server.getAddress().getPort() + "/");
        }

        /**
         * Revokes a certificate.
         *
         * @param certificate the certificate
         */
        void revoke(X509Certificate certificate)
        {
            revoked.add(certificate.getSerialNumber());
        }

        /**
         * How many requests it answered.
         *
         * @return the count
         */
        int asked()
        {
            return asked.get();
        }

        /**
         * Answers a request.
         *
         * @param encoded the request, DER
         * @return the response, DER
         * @throws Exception if it can't be answered
         */
        private byte[] answer(byte[] encoded) throws Exception
        {
            OCSPReq request = new OCSPReq(encoded);
            BasicOCSPRespBuilder builder = new BasicOCSPRespBuilder(
                    new RespID(ca.name()));
            Instant now = Instant.now();
            for (Req each : request.getRequestList())
            {
                CertificateID id = each.getCertID();
                CertificateStatus status = revoked.contains(
                        id.getSerialNumber())
                                ? new RevokedStatus(Date.from(
                                        now.minusSeconds(60)),
                                        CRLReason.keyCompromise)
                                : CertificateStatus.GOOD;
                builder.addResponse(id, status,
                        Date.from(now.minusSeconds(60)),
                        Date.from(now.plus(Duration.ofHours(1))), null);
            }
            BasicOCSPResp signed = builder.build(
                    new JcaContentSignerBuilder("SHA256withECDSA")
                            .build(ca.key()),
                    null, Date.from(now));
            return new OCSPRespBuilder().build(OCSPRespBuilder.SUCCESSFUL,
                    signed).getEncoded();
        }

        /** Stops it. */
        @Override
        public void close()
        {
            server.stop(0);
        }
    }
}
