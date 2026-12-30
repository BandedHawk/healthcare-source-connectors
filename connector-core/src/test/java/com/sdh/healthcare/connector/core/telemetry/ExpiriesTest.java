/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.telemetry;

import static org.assertj.core.api.Assertions.assertThat;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests {@link Expiries}: what a process has loaded and when it runs out,
 * as the gauge four alerts watch.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ExpiriesTest
{

    /** Where the certificates are made. */
    @TempDir
    Path dir;

    /** Creates the tests; JUnit runs each test on a new instance. */
    ExpiriesTest()
    {
    }

    /** Forgets what other tests watched. */
    @BeforeEach
    @AfterEach
    void forget()
    {
        Expiries.clear();
    }

    /**
     * The first of a file's certificates to run out is reported, whatever
     * else the file holds, though it was watched before the telemetry was
     * installed; a time given by its owner is asked for each time, and
     * isn't reported while there is none; one past is negative.
     *
     * @throws Exception if keytool fails
     */
    @Test
    void reportsWhatIsLeft() throws Exception
    {
        Path both = Files.writeString(dir.resolve("both.pem"),
                "-----BEGIN PRIVATE KEY-----\nbm90IGEga2V5\n"
                + "-----END PRIVATE KEY-----\n"
                + certificate("long", 60) + certificate("short", 10));
        Expiries.watchCertificates(Expiries.CERTIFICATE, "control", both);
        List<Instant> overlap = new ArrayList<>();
        Expiries.watch(Expiries.KEY_OVERLAP, "messages",
                () -> overlap.isEmpty() ? null : overlap.get(0));
        Expiries.watch(Expiries.REVOCATION_LIST, "control",
                () -> Instant.now().minusSeconds(3600));

        InMemoryMetricReader reader = InMemoryMetricReader.create();
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setMeterProvider(SdkMeterProvider.builder()
                        .registerMetricReader(reader).build()).build())
        {
            Telemetry.install(sdk);
            Map<String, Long> left = left(reader);
            assertThat(left).containsOnlyKeys("certificate@control",
                    "revocation_list@control");
            assertThat(left.get("certificate@control")).isBetween(
                    Duration.ofDays(9).toSeconds(),
                    Duration.ofDays(10).toSeconds());
            assertThat(left.get("revocation_list@control"))
                    .isBetween(-3700L, -3500L);

            overlap.add(Instant.now().plusSeconds(600));
            assertThat(left(reader).get("key_overlap@messages"))
                    .isBetween(500L, 600L);
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }
    }

    /**
     * No file, one that isn't there and one with no certificate report
     * nothing, and stop nothing.
     *
     * @throws Exception if the file can't be written
     */
    @Test
    void passesOverWhatCantBeRead() throws Exception
    {
        Expiries.watchCertificates(Expiries.TRUSTED_CA, "control", null);
        Expiries.watchCertificates(Expiries.TRUSTED_CA, "control",
                dir.resolve("none"));
        Expiries.watchCertificates(Expiries.TRUSTED_CA, "control",
                Files.writeString(dir.resolve("empty.pem"), "nothing"));
        List<Long> reported = new ArrayList<>();
        Expiries.report(Instant.now(), (fields, left) -> reported.add(left));
        assertThat(reported).isEmpty();
    }

    /**
     * What the gauge says.
     *
     * @param reader the metrics
     * @return the seconds left, by kind and where
     */
    private static Map<String, Long> left(InMemoryMetricReader reader)
    {
        Map<String, Long> left = new HashMap<>();
        reader.collectAllMetrics().stream()
                .filter(metric -> "sdh.expiry.remaining".equals(
                        metric.getName()))
                .flatMap(metric -> metric.getLongGaugeData().getPoints()
                        .stream())
                .forEach(point -> left.put(point.getAttributes().get(
                        AttributeKey.stringKey("sdh.kind")) + "@"
                        + point.getAttributes().get(
                                AttributeKey.stringKey("sdh.listener")),
                        point.getValue()));
        return left;
    }

    /**
     * A certificate in PEM, made with the JDK's keytool.
     *
     * @param name a name for its files
     * @param days how long it is valid
     * @return the PEM
     * @throws Exception if keytool fails
     */
    private String certificate(String name, int days) throws Exception
    {
        String keytool = Path.of(System.getProperty("java.home"), "bin",
                "keytool").toString();
        Path store = dir.resolve(name + ".p12");
        Path pem = dir.resolve(name + ".pem");
        run(List.of(keytool, "-genkeypair", "-alias", name, "-keyalg", "EC",
                "-dname", "CN=" + name, "-validity", Integer.toString(days),
                "-storetype", "PKCS12", "-keystore", store.toString(),
                "-storepass", "changeit"));
        run(List.of(keytool, "-exportcert", "-rfc", "-alias", name,
                "-keystore", store.toString(), "-storepass", "changeit",
                "-file", pem.toString()));
        return Files.readString(pem);
    }

    /**
     * Runs a command.
     *
     * @param command the command
     * @throws Exception if it fails
     */
    private static void run(List<String> command) throws Exception
    {
        Process process = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
        assertThat(process.waitFor()).isZero();
    }
}
