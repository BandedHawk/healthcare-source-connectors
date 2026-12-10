/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.nimbusds.jose.JWEObject;
import com.nimbusds.jose.crypto.ECDHDecrypter;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.util.JSONObjectUtils;
import com.sdh.healthcare.connector.stage.admin.AdminCli;
import com.sdh.healthcare.connector.stage.admin.AdminCommand;
import com.sdh.healthcare.connector.stage.admin.FailureCommands;
import com.sdh.healthcare.connector.stage.admin.LineageCommand;
import com.sdh.healthcare.connector.stage.admin.ReplayCommand;
import com.sdh.healthcare.connector.stage.control.ControlServer;
import com.sdh.healthcare.connector.stage.shape.TierOneViewTest;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.MessageDigest;
import java.security.interfaces.ECPrivateKey;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * The lineage bundle's slice and the replay under a debug grant
 * (DEBUG-ACCESS.md §8.1, §8.2, build steps DA6 and DA7), through the
 * control API of a test stage: nothing is read without an active grant of
 * the tier asked, in an open case naming the stage and covering the item;
 * at tier 1 only codes show, at tier 2 the forms as stored; the replay
 * needs tier 2, and an unsigned set a fix check's grant; each read is
 * recorded under the grant, and the call is audited with the case and
 * grant, never a value.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ControlLineageTest
{

    /** Each item's forms, as the test stage holds them. */
    static final Map<UUID, List<byte[]>> FORMS = new ConcurrentHashMap<>();

    /** An unsigned set the test stage's replay won't load. */
    static final byte[] BROKEN = "broken".getBytes(UTF_8);

    /** A reason, synthetic, within the reason's characters. */
    static final String REASON = "Ticket OPS-93: mapping fault";

    /** Captures each test's audit events. */
    @RegisterExtension
    final AuditCapture audit = new AuditCapture();

    /** Serves the issuer's key set. */
    static HttpServer keys;

    /** The test CA and the server's certificate. */
    static ControlServerTest.Pki pki;

    /** The control API. */
    static ConfigurableApplicationContext server;

    /** The API's port. */
    static int port;

    /** Creates the tests; JUnit runs each test on a new instance. */
    ControlLineageTest()
    {
    }

    /**
     * Starts the control API of a stage with the fail store's commands
     * and the lineage.
     *
     * @param directory where the certificates go
     * @throws Exception if it can't be started
     */
    @BeforeAll
    static void start(@TempDir Path directory) throws Exception
    {
        keys = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        byte[] jwks = new JWKSet(ControlServerTest.ISSUER_KEY.toPublicJWK())
                .toString().getBytes(UTF_8);
        keys.createContext("/jwks", exchange ->
        {
            exchange.getResponseHeaders().add("Content-Type",
                    "application/json");
            exchange.sendResponseHeaders(200, jwks.length);
            exchange.getResponseBody().write(jwks);
            exchange.close();
        });
        keys.start();
        pki = new ControlServerTest.Pki(directory);
        String schema = StageTestSupport.freshSchema();
        StageTestSupport.registry(schema, "pod-a");
        port = ControlServerTest.freePort();
        List<String> args = new ArrayList<>();
        args.add("--sdh.lease.jdbc.url="
                + StageTestSupport.POSTGRES.getJdbcUrl("postgres", "postgres"));
        args.add("--sdh.lease.jdbc.username=postgres");
        args.add("--sdh.lease.jdbc.password=postgres");
        args.add("--sdh.lease.jdbc.table=" + schema + "_lease");
        args.add("--sdh.registry-schema=" + schema);
        args.add("--sdh.control.port=" + port);
        args.add("--sdh.control.probe-port=" + ControlServerTest.freePort());
        args.add("--sdh.control.tls.certificate=" + pki.serverCertificate);
        args.add("--sdh.control.tls.key=" + pki.serverKey);
        args.add("--sdh.control.permissions[pipeline.view]=viewers");
        args.add("--sdh.control.permissions[keys.admin]=keyadmins");
        args.add("--sdh.control.permissions[debug.request]=debuggers");
        args.add("--sdh.control.permissions[phi.debug]=debuggers");
        args.add("--sdh.control.permissions[debug.approve]=officials");
        args.add("--sdh.control.auth.jwt.jwk-set-uri=http://127.0.0.1:"
                + keys.getAddress().getPort() + "/jwks");
        args.add("--sdh.control.auth.jwt.issuer-uri="
                + ControlServerTest.ISSUER);
        args.add("--sdh.control.auth.jwt.audience="
                + ControlServerTest.AUDIENCE);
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
     * The test stage's commands: the fail store's and the lineage.
     *
     * @return them
     */
    static AdminCli<FailureCommandsTest.TestSettings,
            FailureCommandsTest.Context> cli()
    {
        List<AdminCommand<FailureCommandsTest.Context>> commands =
                new ArrayList<>(FailureCommands.all());
        commands.add(new LineageCommand<>());
        commands.add(new ReplayCommand<>());
        return new AdminCli<>(new AdminCli.Stage<>("test-stage.jar",
                "test-stage", FailureCommandsTest.Configuration.class,
                FailureCommandsTest.TestSettings.class,
                FailureCommandsTest.TestSettings::telemetry,
                FailureCommandsTest.Context::new, StageAdminTest::audit),
                commands);
    }

    /**
     * A debugger reads an item's forms under a tier 1 grant: refused
     * before the case is approved and the grant active, then each form
     * sealed with only its codes, and an index; refused at tier 2, for an
     * item or a stage the case doesn't cover, without {@code phi.debug},
     * and once the grant is revoked. Each form's read is in the grant's
     * count, and the call is audited.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void givesTheFormsUnderAGrantOnly() throws Exception
    {
        UUID item = UUID.randomUUID();
        UUID other = UUID.randomUUID();
        FORMS.put(item, List.of(TierOneViewTest.CDA.getBytes(UTF_8),
                TierOneViewTest.FHIR.getBytes(UTF_8)));
        FORMS.put(other, List.of(TierOneViewTest.CDA.getBytes(UTF_8)));
        String dana = "dana-" + UUID.randomUUID();
        KeyPair pair = ControlSealedTest.ec();
        String fingerprint = String.valueOf(JSONObjectUtils.parse(
                register(ControlServerTest.token("alice",
                        "keyadmins"), dana, ControlSealedTest.pem(pair),
                        Instant.now().plus(Duration.ofDays(1))).body())
                .get("fingerprint"));
        String debugger = ControlServerTest.token(dana, "debuggers");
        String sam = ControlServerTest.token("sam", "officials");

        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("reason", REASON);
        fields.put("ticket", "OPS-93");
        fields.put("stages", List.of("convert"));
        fields.put("items", List.of(item.toString()));
        HttpResponse<String> opened = send("POST",
                "/api/v1/debug-cases", ControlSealedTest.key(), debugger,
                JSONObjectUtils.toJSONString(fields));
        assertThat(opened.statusCode()).as(opened.body()).isEqualTo(200);
        String caseId = ControlServerTest.field(opened.body(), "id");
        String path = "/api/v1/items/" + item + "/lineage";

        HttpResponse<String> early = lineage(path, debugger, caseId, 1,
                fingerprint, null);
        assertThat(early.statusCode()).isEqualTo(403);
        assertThat(ControlServerTest.field(early.body(), "title"))
                .isEqualTo("no-active-grant");

        assertThat(send("POST", "/api/v1/debug-cases/"
                + caseId + "/approve", ControlSealedTest.key(), sam,
                ControlSealedTest.body("reason", REASON)).statusCode())
                .isEqualTo(200);
        HttpResponse<String> asked = send("POST",
                "/api/v1/debug-cases/" + caseId + "/grants",
                ControlSealedTest.key(), debugger, ControlSealedTest.body(
                        "reason", REASON, "tier", "1", "phase", "diagnose",
                        "hours", "1"));
        assertThat(asked.statusCode()).as(asked.body()).isEqualTo(200);
        String grantId = ControlServerTest.field(asked.body(), "id");
        assertThat(lineage(path, debugger, caseId, 1, fingerprint, null)
                .statusCode()).isEqualTo(403);
        assertThat(send("POST", "/api/v1/debug-cases/"
                + caseId + "/grants/" + grantId + "/approve",
                ControlSealedTest.key(), sam, ControlSealedTest.body(
                        "reason", REASON)).statusCode()).isEqualTo(200);

        HttpResponse<String> given = lineage(path, debugger, caseId, 1,
                fingerprint, null);
        assertThat(given.statusCode()).as(given.body()).isEqualTo(200);
        // Text of the record as it is, never a bare "Zed": three letters a
        // sealed answer's base64 holds by chance about once in a hundred.
        assertThat(given.body()).doesNotContain("<given>Zed", "Zed Example",
                "8480-6");
        List<Map<String, Object>> parts = opened(given.body(), pair);
        assertThat(parts).hasSize(3);
        assertThat(parts.get(0)).containsEntry("kind", "output")
                .containsEntry("seq", 1L).containsEntry("view", "xml");
        assertThat((String) parts.get(0).get("content"))
                .contains("code=\"8480-6\"").doesNotContain("Zed", "998877");
        assertThat(parts.get(1)).containsEntry("kind", "failed-input")
                .containsEntry("restricted", true);
        assertThat((String) parts.get(1).get("content"))
                .contains("http://loinc.org").doesNotContain("Zed");
        assertThat(parts.get(2)).containsEntry("stage", "convert")
                .containsEntry("caseId", caseId)
                .containsEntry("grantId", grantId)
                .containsEntry("tier", 1L);
        assertThat((List<?>) parts.get(2).get("forms")).hasSize(2);
        assertThat(audit.attributes("control.lineage"))
                .containsEntry("sdh.decision", "no-active-grant")
                .containsEntry("sdh.result", "refused");
        assertThat(audit.all("control.lineage").stream().filter(each ->
                "ok".equals(each.get("sdh.result"))).findFirst())
                .get().asInstanceOf(InstanceOfAssertFactories.MAP)
                .containsEntry("sdh.case_id", caseId)
                .containsEntry("sdh.grant_id", grantId)
                .containsEntry("sdh.tier", 1L)
                .containsEntry("sdh.stage", "convert")
                .containsEntry("sdh.count", 2L)
                .containsEntry("sdh.permission", "phi.debug")
                .containsEntry("sdh.result", "ok");
        StringBuilder events = new StringBuilder();
        for (String name : audit.names())
        {
            events.append(audit.all(name));
        }
        assertThat(events.toString()).doesNotContain("Zed", "998877",
                "8480-6");

        HttpResponse<String> one = lineage(path, debugger, caseId, 1,
                fingerprint, 2L);
        assertThat(one.statusCode()).isEqualTo(200);
        assertThat(opened(one.body(), pair)).hasSize(2);

        HttpResponse<String> tierTwo = lineage(path, debugger, caseId, 2,
                fingerprint, null);
        assertThat(tierTwo.statusCode()).isEqualTo(403);
        assertThat(ControlServerTest.field(tierTwo.body(), "title"))
                .isEqualTo("no-active-grant");
        assertThat(lineage("/api/v1/items/" + other + "/lineage", debugger,
                caseId, 1, fingerprint, null).statusCode()).isEqualTo(403);
        HttpResponse<String> noDebug = lineage(path, ControlServerTest.token(
                dana, "viewers"), caseId, 1, fingerprint, null);
        assertThat(noDebug.statusCode()).isEqualTo(403);
        assertThat(ControlServerTest.field(noDebug.body(), "title"))
                .isEqualTo("permission-required");

        HttpResponse<String> shown = get(
                "/api/v1/debug-cases/" + caseId, ControlServerTest.token(
                        "vic", "viewers"));
        Map<String, Object> grant = (Map<String, Object>) ((List<?>)
                JSONObjectUtils.parse(shown.body()).get("grants")).get(0);
        assertThat(grant).containsEntry("reads", 3L);

        assertThat(send("POST", "/api/v1/debug-cases/"
                + caseId + "/grants/" + grantId + "/revoke",
                ControlSealedTest.key(), sam, ControlSealedTest.body(
                        "reason", REASON)).statusCode()).isEqualTo(200);
        assertThat(lineage(path, debugger, caseId, 1, fingerprint, null)
                .statusCode()).isEqualTo(403);
    }

    /**
     * At tier 1 a form that isn't well-formed, as a landed item with an
     * undeclared entity isn't, is withheld, naming no value, and the
     * other forms are still given (DEBUG-ACCESS.md §13.11).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void withholdsAFormThatDoesNotParseAtTierOne() throws Exception
    {
        UUID item = UUID.randomUUID();
        FORMS.put(item, List.of(TierOneViewTest.CDA.getBytes(UTF_8),
                "<a><title>Zed&nbsp;(amended)</title></a>".getBytes(UTF_8)));
        String dana = "dana-" + UUID.randomUUID();
        KeyPair pair = ControlSealedTest.ec();
        String fingerprint = String.valueOf(JSONObjectUtils.parse(
                register(ControlServerTest.token("alice",
                        "keyadmins"), dana, ControlSealedTest.pem(pair),
                        Instant.now().plus(Duration.ofDays(1))).body())
                .get("fingerprint"));
        String debugger = ControlServerTest.token(dana, "debuggers");
        String caseId = grant(debugger, "convert", item, 1);
        HttpResponse<String> given = lineage("/api/v1/items/" + item
                + "/lineage", debugger, caseId, 1, fingerprint, null);
        assertThat(given.statusCode()).as(given.body()).isEqualTo(200);
        List<Map<String, Object>> parts = opened(given.body(), pair);
        assertThat(parts).hasSize(3);
        assertThat(parts.get(0)).containsEntry("view", "xml");
        assertThat(parts.get(1)).containsEntry("view", "withheld")
                .doesNotContainKey("content");
        assertThat(String.valueOf(parts.get(1).get("withheld")))
                .contains("well-formed").doesNotContain("Zed");
    }

    /**
     * At tier 2 each form comes as stored, base64, in a case naming the
     * stage; a case naming only another stage gives nothing here.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void givesTheFormsAsStoredAtTierTwo() throws Exception
    {
        UUID item = UUID.randomUUID();
        FORMS.put(item, List.of(TierOneViewTest.CDA.getBytes(UTF_8)));
        String dana = "dana-" + UUID.randomUUID();
        KeyPair pair = ControlSealedTest.ec();
        String fingerprint = String.valueOf(JSONObjectUtils.parse(
                register(ControlServerTest.token("alice",
                        "keyadmins"), dana, ControlSealedTest.pem(pair),
                        Instant.now().plus(Duration.ofDays(1))).body())
                .get("fingerprint"));
        String debugger = ControlServerTest.token(dana, "debuggers");
        String path = "/api/v1/items/" + item + "/lineage";

        String elsewhere = grant(debugger, "transform", item, 2);
        assertThat(lineage(path, debugger, elsewhere, 2, fingerprint, null)
                .statusCode()).isEqualTo(403);

        String caseId = grant(debugger, "convert", item, 2);
        HttpResponse<String> given = lineage(path, debugger, caseId, 2,
                fingerprint, null);
        assertThat(given.statusCode()).as(given.body()).isEqualTo(200);
        List<Map<String, Object>> parts = opened(given.body(), pair);
        assertThat(parts).hasSize(2);
        assertThat(parts.get(0)).containsEntry("encoding", "base64");
        assertThat(new String(Base64.getDecoder().decode(
                (String) parts.get(0).get("content")), UTF_8))
                .isEqualTo(TierOneViewTest.CDA);
        assertThat(lineage(path, debugger, caseId, 1, fingerprint, null)
                .statusCode()).as("a tier 2 grant lets tier 1")
                .isEqualTo(200);
    }

    /**
     * The replay under a tier 2 grant: each record's trace sealed to the
     * caller, then the index naming the stage's own set by its digest;
     * refused under tier 1, for an item the case doesn't cover, and with
     * an unsigned set under a grant that isn't a fix check's. Each record's
     * read is in the grant's count, and the call is audited with the set's
     * digest, never a value.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void replaysUnderATierTwoGrantOnly() throws Exception
    {
        UUID item = UUID.randomUUID();
        FORMS.put(item, List.of(TierOneViewTest.CDA.getBytes(UTF_8),
                TierOneViewTest.FHIR.getBytes(UTF_8)));
        String dana = "dana-" + UUID.randomUUID();
        KeyPair pair = ControlSealedTest.ec();
        String fingerprint = String.valueOf(JSONObjectUtils.parse(
                register(ControlServerTest.token("alice",
                        "keyadmins"), dana, ControlSealedTest.pem(pair),
                        Instant.now().plus(Duration.ofDays(1))).body())
                .get("fingerprint"));
        String debugger = ControlServerTest.token(dana, "debuggers");
        String path = "/api/v1/items/" + item + "/replay";

        String tierOne = grant(debugger, "convert", item, 1);
        HttpResponse<String> low = replay(path, debugger, tierOne,
                fingerprint, null, null);
        assertThat(low.statusCode()).isEqualTo(403);
        assertThat(ControlServerTest.field(low.body(), "title"))
                .isEqualTo("no-active-grant");

        String caseId = grant(debugger, "convert", item, 2);
        HttpResponse<String> given = replay(path, debugger, caseId,
                fingerprint, null, null);
        assertThat(given.statusCode()).as(given.body()).isEqualTo(200);
        // Text of the record as it is, never a bare "Zed": three letters a
        // sealed answer's base64 holds by chance about once in a hundred.
        assertThat(given.body()).doesNotContain("<given>Zed", "Zed Example",
                "8480-6");
        List<Map<String, Object>> parts = opened(given.body(), pair);
        assertThat(parts).hasSize(3);
        assertThat(parts.get(0)).containsEntry("seq", 1L)
                .containsEntry("own", true)
                .containsEntry("record", TierOneViewTest.CDA);
        String own = HexFormat.of().formatHex(MessageDigest
                .getInstance("SHA-256").digest("own".getBytes(UTF_8)));
        assertThat(parts.get(2)).containsEntry("stage", "convert")
                .containsEntry("caseId", caseId)
                .containsEntry("phase", "diagnose")
                .containsEntry("set", "test@1")
                .containsEntry("setDigest", own)
                .containsEntry("own", true);
        assertThat((List<?>) parts.get(2).get("records")).hasSize(2);
        assertThat(audit.all("control.replay").stream().filter(each ->
                "ok".equals(each.get("sdh.result"))).findFirst())
                .get().asInstanceOf(InstanceOfAssertFactories.MAP)
                .containsEntry("sdh.case_id", caseId)
                .containsEntry("sdh.tier", 2L)
                .containsEntry("sdh.grant_phase", "diagnose")
                .containsEntry("sdh.kind", "own")
                .containsEntry("sdh.set_digest", own)
                .containsEntry("sdh.count", 2L)
                .containsEntry("sdh.permission", "phi.debug");
        StringBuilder events = new StringBuilder();
        for (String name : audit.names())
        {
            events.append(audit.all(name));
        }
        assertThat(events.toString()).doesNotContain("Zed", "998877",
                "8480-6");
        Map<String, Object> grant = (Map<String, Object>) ((List<?>)
                JSONObjectUtils.parse(get("/api/v1/debug-cases/" + caseId,
                        ControlServerTest.token("vic", "viewers")).body())
                .get("grants")).get(0);
        assertThat(grant).containsEntry("reads", 2L);

        assertThat(opened(replay(path, debugger, caseId, fingerprint, 2L,
                null).body(), pair)).hasSize(2);
        assertThat(replay("/api/v1/items/" + UUID.randomUUID() + "/replay",
                debugger, caseId, fingerprint, null, null).statusCode())
                .isEqualTo(403);

        byte[] fix = "a fixed set".getBytes(UTF_8);
        HttpResponse<String> unsigned = replay(path, debugger, caseId,
                fingerprint, null, fix);
        assertThat(unsigned.statusCode()).isEqualTo(403);
        assertThat(ControlServerTest.field(unsigned.body(), "detail"))
                .contains("fix check");
    }

    /**
     * An unsigned set is replayed under a fix check's grant: each trace
     * says the set isn't the stage's, the index gives its digest, and the
     * audit event too; a set that won't load is refused with what is
     * wrong, and a set that isn't base64 is refused.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void replaysAnUnsignedSetUnderAFixCheck() throws Exception
    {
        UUID item = UUID.randomUUID();
        FORMS.put(item, List.of(TierOneViewTest.FHIR.getBytes(UTF_8)));
        String dana = "dana-" + UUID.randomUUID();
        KeyPair pair = ControlSealedTest.ec();
        String fingerprint = String.valueOf(JSONObjectUtils.parse(
                register(ControlServerTest.token("alice",
                        "keyadmins"), dana, ControlSealedTest.pem(pair),
                        Instant.now().plus(Duration.ofDays(1))).body())
                .get("fingerprint"));
        String debugger = ControlServerTest.token(dana, "debuggers");
        String path = "/api/v1/items/" + item + "/replay";
        String caseId = grant(debugger, "convert", item, 2, "fix-check");

        byte[] fix = "a fixed set".getBytes(UTF_8);
        String digest = HexFormat.of().formatHex(MessageDigest
                .getInstance("SHA-256").digest(fix));
        HttpResponse<String> given = replay(path, debugger, caseId,
                fingerprint, null, fix);
        assertThat(given.statusCode()).as(given.body()).isEqualTo(200);
        List<Map<String, Object>> parts = opened(given.body(), pair);
        assertThat(parts).hasSize(2);
        assertThat(parts.get(0)).containsEntry("own", false);
        assertThat(parts.get(1)).containsEntry("phase", "fix-check")
                .containsEntry("set", "fix@2")
                .containsEntry("setDigest", digest)
                .containsEntry("own", false);
        assertThat(audit.all("control.replay").stream().filter(each ->
                "ok".equals(each.get("sdh.result"))).findFirst())
                .get().asInstanceOf(InstanceOfAssertFactories.MAP)
                .containsEntry("sdh.kind", "unsigned")
                .containsEntry("sdh.grant_phase", "fix-check")
                .containsEntry("sdh.set_digest", digest);

        HttpResponse<String> broken = replay(path, debugger, caseId,
                fingerprint, null, BROKEN);
        assertThat(broken.statusCode()).isEqualTo(422);
        assertThat(ControlServerTest.field(broken.body(), "detail"))
                .contains("doesn't load");

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("reason", REASON);
        body.put("sealTo", fingerprint);
        body.put("caseId", caseId);
        body.put("set", "not base64!");
        assertThat(send("POST", path, null, debugger,
                JSONObjectUtils.toJSONString(body)).statusCode())
                .isEqualTo(400);
    }

    /**
     * Asks for an item's replay.
     *
     * @param path        the item's replay path
     * @param token       the caller's token
     * @param caseId      the case
     * @param fingerprint the key to seal to
     * @param seq         one record; null for all
     * @param set         an unsigned set; null for the stage's own
     * @return the answer
     * @throws Exception if it can't be sent
     */
    private static HttpResponse<String> replay(String path, String token,
            String caseId, String fingerprint, Long seq, byte[] set)
            throws Exception
    {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("reason", REASON);
        body.put("sealTo", fingerprint);
        body.put("caseId", caseId);
        if (seq != null)
        {
            body.put("seq", seq);
        }
        if (set != null)
        {
            body.put("set", Base64.getEncoder().encodeToString(set));
        }
        return send("POST", path, null, token,
                JSONObjectUtils.toJSONString(body));
    }

    /**
     * Opens a case over an item at a stage, approved, with an active
     * grant for the debugger, tier 2 approved by a second official.
     *
     * @param debugger the debugger's token
     * @param stage    the stage the case names
     * @param item     the item
     * @param tier     the grant's tier
     * @return the case's ID
     * @throws Exception if a call fails
     */
    private static String grant(String debugger, String stage, UUID item,
            int tier) throws Exception
    {
        return grant(debugger, stage, item, tier, "diagnose");
    }

    /**
     * Opens a case over an item at a stage, approved, with an active
     * grant of a phase for the debugger, approved by a second official.
     *
     * @param debugger the debugger's token
     * @param stage    the stage the case names
     * @param item     the item
     * @param tier     the grant's tier
     * @param phase    the grant's phase
     * @return the case's ID
     * @throws Exception if a call fails
     */
    private static String grant(String debugger, String stage, UUID item,
            int tier, String phase) throws Exception
    {
        String sam = ControlServerTest.token("sam", "officials");
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("reason", REASON);
        fields.put("ticket", "OPS-94");
        fields.put("stages", List.of(stage));
        fields.put("items", List.of(item.toString()));
        String caseId = ControlServerTest.field(send(
                "POST", "/api/v1/debug-cases", ControlSealedTest.key(),
                debugger, JSONObjectUtils.toJSONString(fields)).body(), "id");
        send("POST", "/api/v1/debug-cases/" + caseId
                + "/approve", ControlSealedTest.key(), sam,
                ControlSealedTest.body("reason", REASON));
        String grantId = ControlServerTest.field(send(
                "POST", "/api/v1/debug-cases/" + caseId + "/grants",
                ControlSealedTest.key(), debugger, ControlSealedTest.body(
                        "reason", REASON, "tier", String.valueOf(tier),
                        "phase", phase)).body(), "id");
        HttpResponse<String> approved = send("POST",
                "/api/v1/debug-cases/" + caseId + "/grants/" + grantId
                        + "/approve", ControlSealedTest.key(), sam,
                ControlSealedTest.body("reason", REASON));
        assertThat(approved.statusCode()).as(approved.body()).isEqualTo(200);
        return caseId;
    }

    /**
     * Asks for an item's lineage.
     *
     * @param path        the item's lineage path
     * @param token       the caller's token
     * @param caseId      the case
     * @param tier        the tier
     * @param fingerprint the key to seal to
     * @param seq         one record; null for all
     * @return the answer
     * @throws Exception if it can't be sent
     */
    private static HttpResponse<String> lineage(String path, String token,
            String caseId, int tier, String fingerprint, Long seq)
            throws Exception
    {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("reason", REASON);
        body.put("sealTo", fingerprint);
        body.put("caseId", caseId);
        body.put("tier", tier);
        if (seq != null)
        {
            body.put("seq", seq);
        }
        return send("POST", path, null, token,
                JSONObjectUtils.toJSONString(body));
    }

    /**
     * A sealed answer's parts, opened and parsed.
     *
     * @param body the answer
     * @param pair the keys it was sealed to
     * @return each part, in order
     * @throws Exception if one doesn't open
     */
    private static List<Map<String, Object>> opened(String body,
            KeyPair pair) throws Exception
    {
        List<Map<String, Object>> parts = new ArrayList<>();
        for (String line : body.split("\n"))
        {
            Map<String, Object> each = JSONObjectUtils.parse(line);
            if (each.containsKey("jwe"))
            {
                JWEObject jwe = JWEObject.parse((String) each.get("jwe"));
                jwe.decrypt(new ECDHDecrypter(
                        (ECPrivateKey) pair.getPrivate()));
                parts.add(JSONObjectUtils.parse(
                        jwe.getPayload().toString()));
            }
        }
        return parts;
    }

    /**
     * Registers a sealing key for a principal, by a key admin.
     *
     * @param token     the key admin's token
     * @param principal whose key it is
     * @param pem       the key
     * @param expires   when it expires
     * @return the answer
     * @throws Exception if it can't be sent
     */
    private static HttpResponse<String> register(String token,
            String principal, String pem, Instant expires) throws Exception
    {
        return send("POST", "/api/v1/operator-keys", ControlSealedTest.key(),
                token, ControlSealedTest.body("reason", REASON, "principal",
                        principal, "publicKey", pem, "expiresAt",
                        expires.toString()));
    }

    /**
     * Sends a {@code GET} to the API.
     *
     * @param path  the path
     * @param token the bearer token
     * @return the response
     * @throws Exception if it can't be sent
     */
    private static HttpResponse<String> get(String path, String token)
            throws Exception
    {
        return ControlServerTest.client(pki.clientContext(null)).send(
                HttpRequest.newBuilder(URI.create("https://localhost:"
                        + port + path))
                        .header("Authorization", "Bearer " + token).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    /**
     * Sends a request with a body to the API.
     *
     * @param method the method
     * @param path   the path
     * @param key    the idempotency key; null for none
     * @param token  the bearer token
     * @param body   the JSON body
     * @return the response
     * @throws Exception if it can't be sent
     */
    private static HttpResponse<String> send(String method, String path,
            String key, String token, String body) throws Exception
    {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(
                "https://localhost:" + port + path))
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .method(method, HttpRequest.BodyPublishers.ofString(body));
        if (key != null)
        {
            request.header("Idempotency-Key", key);
        }
        return ControlServerTest.client(pki.clientContext(null))
                .send(request.build(), HttpResponse.BodyHandlers.ofString());
    }
}
