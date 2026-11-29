/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.telemetry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import io.micrometer.core.ipc.http.HttpUrlConnectionSender;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import javax.net.ssl.SSLContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The collector's CAs, from {@code sdh.telemetry.otlp.trusted-cas}
 * (OBSERVABILITY.md §2.1).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class OtlpTrustTest
{

    /** Where the test's files are made. */
    @TempDir
    Path dir;

    /** Creates the tests; JUnit runs each test on a new instance. */
    OtlpTrustTest()
    {
    }

    /**
     * Unset, the exporters keep the JVM's trust store and Micrometer's own
     * sender; set, the CAs are read, and the JVM's metrics go through a
     * sender trusting them.
     *
     * @throws Exception if the test fails
     */
    @Test
    void aCaFileIsReadAndUsed() throws Exception
    {
        assertThat(OtlpTrust.pem(otlp(null))).isNull();
        assertThat(OtlpTrust.sender(otlp(null)))
                .isInstanceOf(HttpUrlConnectionSender.class);

        Path ca = ca();
        assertThat(OtlpTrust.pem(otlp(ca))).isEqualTo(Files.readAllBytes(ca));
        SSLContext context = OtlpTrust.context(Files.readAllBytes(ca));
        assertThat(context.getProtocol()).isEqualTo("TLS");
        assertThat(OtlpTrust.sender(otlp(ca)))
                .isNotInstanceOf(HttpUrlConnectionSender.class);
    }

    /**
     * A file that is missing, or holds no certificate, stops the start,
     * naming the setting.
     *
     * @throws Exception if the test fails
     */
    @Test
    void aBadCaFileIsRefused() throws Exception
    {
        assertThatThrownBy(() -> OtlpTrust.pem(otlp(dir.resolve("none"))))
                .hasMessage("sdh.telemetry.otlp.trusted-cas can't be read");
        Path empty = Files.writeString(dir.resolve("empty.pem"), "nothing");
        assertThatThrownBy(() -> OtlpTrust.pem(otlp(empty)))
                .hasMessage("sdh.telemetry.otlp.trusted-cas holds no"
                        + " certificate");
    }

    /**
     * Export settings naming a CA file.
     *
     * @param ca the file; null for none
     * @return the settings
     */
    private static CommonSettings.Otlp otlp(Path ca)
    {
        return new CommonSettings.Otlp("https://collector.example:4318",
                null, Duration.ofSeconds(5), ca);
    }

    /**
     * A CA certificate in PEM, made with the JDK's keytool.
     *
     * @return the file
     * @throws Exception if keytool fails
     */
    private Path ca() throws Exception
    {
        String keytool = Path.of(System.getProperty("java.home"), "bin",
                "keytool").toString();
        Path store = dir.resolve("ca.p12");
        Path pem = dir.resolve("ca.pem");
        run(List.of(keytool, "-genkeypair", "-alias", "ca", "-keyalg", "EC",
                "-dname", "CN=Test CA", "-ext", "bc:c", "-validity", "2",
                "-storetype", "PKCS12", "-keystore", store.toString(),
                "-storepass", "changeit"));
        run(List.of(keytool, "-exportcert", "-rfc", "-alias", "ca",
                "-keystore", store.toString(), "-storepass", "changeit",
                "-file", pem.toString()));
        return pem;
    }

    /**
     * Runs a command and waits for it.
     *
     * @param command the command
     * @throws Exception if it fails
     */
    private static void run(List<String> command) throws Exception
    {
        Process process = new ProcessBuilder(command).redirectErrorStream(true)
                .start();
        process.getInputStream().readAllBytes();
        assertThat(process.waitFor()).isZero();
    }
}
