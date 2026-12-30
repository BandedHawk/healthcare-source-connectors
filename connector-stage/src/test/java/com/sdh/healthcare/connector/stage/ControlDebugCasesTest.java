/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.util.JSONObjectUtils;
import com.sdh.healthcare.connector.stage.control.ControlServer;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * Debug cases through the control API (DEBUG-ACCESS.md §6, §7; build step
 * DA5), served by a test stage over TLS: each operation needs its own
 * permission, a case's refusals keep their codes, and each step is
 * audited as {@code control.<operation>} with the case and grant, never a
 * value.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ControlDebugCasesTest
{

    /** A reason, synthetic, within the reason's characters. */
    static final String REASON = "Ticket OPS-91: mapping fault";

    /** Captures each test's audit events. */
    @RegisterExtension
    final AuditCapture audit = new AuditCapture();

    /** Serves the issuer's key set. */
    static HttpServer keys;

    /** The test CA and the server's certificate. */
    static ControlServerTest.Pki pki;

    /** The registry's schema. */
    static String schema;

    /** The control API. */
    static ConfigurableApplicationContext server;

    /** The API's port. */
    static int port;

    /** Creates the tests; JUnit runs each test on a new instance. */
    ControlDebugCasesTest()
    {
    }

    /**
     * Starts the control API of a stage with the fail store's commands.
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
        schema = StageTestSupport.freshSchema();
        StageTestSupport.registry(schema, "pod-a");
        port = ControlServerTest.freePort();
        List<String> args = new ArrayList<>();
        args.add("--sdh.lease.jdbc.url="
                + StageTestSupport.POSTGRES.getJdbcUrl("postgres", "postgres"));
        args.add("--sdh.lease.jdbc.username=postgres");
        args.add("--sdh.lease.jdbc.password=postgres");
        args.add("--sdh.lease.jdbc.table=" + schema + "_lease");
        args.add("--sdh.registry-schema=" + schema);
        args.add("--sdh.compliance.boundary=CA");
        args.add("--sdh.compliance.locations=cluster=CA,issuer.test=CA");
        args.add("--sdh.control.port=" + port);
        args.add("--sdh.control.probe-port=" + ControlServerTest.freePort());
        args.add("--sdh.control.tls.certificate=" + pki.serverCertificate);
        args.add("--sdh.control.tls.key=" + pki.serverKey);
        args.add("--sdh.control.permissions[pipeline.view]=viewers");
        args.add("--sdh.control.permissions[debug.request]=debuggers");
        args.add("--sdh.control.permissions[debug.approve]=officials");
        args.add("--sdh.control.auth.jwt.jwk-set-uri=http://127.0.0.1:"
                + keys.getAddress().getPort() + "/jwks");
        args.add("--sdh.control.auth.jwt.issuer-uri="
                + ControlServerTest.ISSUER);
        args.add("--sdh.control.auth.jwt.audience="
                + ControlServerTest.AUDIENCE);
        server = ControlServer.start(ControlSealedTest.cli(), args);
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
     * A debugger opens a case and asks for a grant; the security official
     * approves both; a viewer reads the case and its grants. Nobody does
     * what their permission doesn't give, nor what the case's rules keep
     * from them.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void opensACaseAndGrantsThroughTheApi() throws Exception
    {
        String dana = ControlServerTest.token("dana", "debuggers");
        String sam = ControlServerTest.token("sam", "officials", "debuggers");
        String viewer = ControlServerTest.token("vic", "viewers");
        UUID item = UUID.randomUUID();
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("reason", REASON);
        fields.put("ticket", "OPS-91");
        fields.put("stages", List.of("convert", "transform"));
        fields.put("items", List.of(item.toString(), item + "/3"));
        HttpResponse<String> opened = send("POST", "/api/v1/debug-cases",
                key(), dana, JSONObjectUtils.toJSONString(fields));
        assertThat(opened.statusCode()).as(opened.body()).isEqualTo(200);
        Map<String, Object> found = JSONObjectUtils.parse(opened.body());
        assertThat(found).containsEntry("state", "awaiting-approval")
                .containsEntry("openedBy", "dana")
                .containsEntry("ticket", "OPS-91");
        String caseId = (String) found.get("id");
        assertThat(audit.attributes("control.debug_case_open"))
                .containsEntry("sdh.case_id", caseId)
                .containsEntry("sdh.ticket", "OPS-91")
                .containsEntry("sdh.permission", "debug.request")
                .containsEntry("sdh.result", "ok");

        HttpResponse<String> notOfficial = send("POST", "/api/v1/debug-cases/"
                + caseId + "/approve", key(), dana, body("reason", REASON));
        assertThat(notOfficial.statusCode()).isEqualTo(403);
        assertThat(send("POST", "/api/v1/debug-cases", key(), viewer,
                JSONObjectUtils.toJSONString(fields)).statusCode())
                .isEqualTo(403);
        fields.put("items", List.of("not-an-item"));
        assertThat(send("POST", "/api/v1/debug-cases", key(), dana,
                JSONObjectUtils.toJSONString(fields)).statusCode())
                .isEqualTo(400);

        HttpResponse<String> approved = send("POST", "/api/v1/debug-cases/"
                + caseId + "/approve", key(), sam, body("reason", REASON));
        assertThat(approved.statusCode()).as(approved.body()).isEqualTo(200);
        assertThat(ControlServerTest.field(approved.body(), "state"))
                .isEqualTo("open");
        HttpResponse<String> again = send("POST", "/api/v1/debug-cases/"
                + caseId + "/approve", key(), sam, body("reason", REASON));
        assertThat(again.statusCode()).isEqualTo(409);
        assertThat(ControlServerTest.field(again.body(), "title"))
                .isEqualTo("not-awaiting-approval");

        // The pipeline has a data boundary: where the grantee will be is
        // stated, with what allows it if that is outside.
        assertThat(send("POST", "/api/v1/debug-cases/" + caseId + "/grants",
                key(), dana, body("reason", REASON, "tier", "1", "phase",
                        "diagnose")).statusCode()).isEqualTo(400);
        HttpResponse<String> noBasis = send("POST", "/api/v1/debug-cases/"
                + caseId + "/grants", key(), dana, body("reason", REASON,
                        "tier", "1", "phase", "diagnose", "granteeLocation",
                        "US"));
        assertThat(noBasis.statusCode()).isEqualTo(400);
        assertThat(noBasis.body()).contains("location-basis");

        HttpResponse<String> asked = send("POST", "/api/v1/debug-cases/"
                + caseId + "/grants", key(), dana, body("reason", REASON,
                        "tier", "2", "phase", "diagnose", "hours", "4",
                        "granteeLocation", "US", "locationBasis",
                        "TIA-2026-7"));
        assertThat(asked.statusCode()).as(asked.body()).isEqualTo(200);
        String grantId = ControlServerTest.field(asked.body(), "id");
        HttpResponse<String> official = send("POST", "/api/v1/debug-cases/"
                + caseId + "/grants", key(), sam, body("reason", REASON,
                        "tier", "1", "phase", "diagnose", "granteeLocation",
                        "CA"));
        assertThat(official.statusCode()).isEqualTo(403);
        assertThat(ControlServerTest.field(official.body(), "title"))
                .isEqualTo("separation-of-duties");
        HttpResponse<String> active = send("POST", "/api/v1/debug-cases/"
                + caseId + "/grants/" + grantId + "/approve", key(), sam,
                body("reason", REASON));
        assertThat(active.statusCode()).as(active.body()).isEqualTo(200);
        assertThat(JSONObjectUtils.parse(active.body()))
                .containsEntry("state", "active")
                .containsEntry("hours", 4L)
                .containsEntry("granteeLocation", "US")
                .containsEntry("locationStanding", "outside")
                .containsEntry("locationBasis", "TIA-2026-7");
        assertThat(audit.attributes("control.debug_grant_approve"))
                .containsEntry("sdh.grant_id", grantId)
                .containsEntry("sdh.grantee", "dana")
                .containsEntry("sdh.tier", 2L)
                .containsEntry("sdh.viewer_location", "US")
                .containsEntry("sdh.location_standing", "outside")
                .containsEntry("sdh.crossing_basis", "TIA-2026-7")
                .containsEntry("sdh.grant_phase", "diagnose");

        HttpResponse<String> shown = get("/api/v1/debug-cases/" + caseId,
                viewer);
        assertThat(shown.statusCode()).as(shown.body()).isEqualTo(200);
        Map<String, Object> view = JSONObjectUtils.parse(shown.body());
        assertThat((List<?>) view.get("grants")).hasSize(1);
        assertThat((List<?>) view.get("items")).hasSize(2);
        HttpResponse<String> listed = get("/api/v1/debug-cases?state=open",
                viewer);
        assertThat(listed.statusCode()).isEqualTo(200);
        assertThat(listed.body()).contains(caseId);
        assertThat(get("/api/v1/debug-cases", dana).statusCode())
                .isEqualTo(403);
    }

    /**
     * A new idempotency key.
     *
     * @return it
     */
    static String key()
    {
        return "test-" + UUID.randomUUID();
    }

    /**
     * A JSON body.
     *
     * @param fields its fields, name then value
     * @return it
     */
    static String body(String... fields)
    {
        Map<String, Object> body = new LinkedHashMap<>();
        for (int i = 0; i < fields.length; i += 2)
        {
            body.put(fields[i], fields[i + 1]);
        }
        return JSONObjectUtils.toJSONString(body);
    }

    /**
     * Sends a {@code GET} to the API.
     *
     * @param path  the path
     * @param token the bearer token
     * @return the response
     * @throws Exception if it can't be sent
     */
    static HttpResponse<String> get(String path, String token)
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
    static HttpResponse<String> send(String method, String path, String key,
            String token, String body) throws Exception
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
