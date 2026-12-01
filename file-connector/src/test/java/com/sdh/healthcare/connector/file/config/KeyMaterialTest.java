/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.file.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.crypto.KeyServiceUnavailableException;
import com.sdh.healthcare.connector.contract.crypto.WrappedKey;
import com.sdh.healthcare.connector.file.TestKeys;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import com.sdh.healthcare.connector.runtime.config.KeyMaterial;
import com.sdh.healthcare.connector.runtime.config.Pem;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.security.interfaces.ECPrivateKey;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.crypto.KeyGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests for {@link KeyMaterial}.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class KeyMaterialTest
{

    /** Where the key files are written. */
    @TempDir
    Path dir;

    /** Creates the tests; JUnit runs each test on a new instance. */
    KeyMaterialTest()
    {
    }

    /**
     * Local key settings.
     *
     * @param keys         the key files
     * @param recipientPin the recipient key's pinned fingerprint
     * @param signingPem   the signing key
     * @return the settings
     * @throws Exception if the settings can't be made
     */
    static CommonSettings.Crypto crypto(TestKeys keys, String recipientPin,
            Path signingPem) throws Exception
    {
        return crypto(keys, recipientPin, signingPem, "local", "local", null);
    }

    /**
     * Key settings with chosen providers.
     *
     * @param keys          the key files
     * @param recipientPin  the recipient key's pinned fingerprint
     * @param signingPem    the signing key
     * @param wrap          the KEK provider
     * @param sign          the signing provider
     * @param signingKeyRef the KMS signing key, or null for the local one
     * @return the settings
     */
    static CommonSettings.Crypto crypto(TestKeys keys, String recipientPin,
            Path signingPem, String wrap, String sign, String signingKeyRef)
    {
        return new CommonSettings.Crypto(wrap, sign,
                new CommonSettings.Keystore(keys.keystore,
                        TestKeys.KS_PASSWORD),
                keys.splitterKeys(recipientPin, signingPem, signingKeyRef),
                new CommonSettings.Aws(null, null),
                new CommonSettings.Gcp(null),
                new CommonSettings.Vault(null, null, null, "transit", null),
                null, null);
    }

    /**
     * Every key loads, and the KEK wraps and unwraps.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void loadsAllKeys() throws Exception
    {
        TestKeys keys = new TestKeys(dir);
        KeyMaterial material = KeyMaterial.load(crypto(keys,
                KeyMaterial.fingerprint(keys.recipient.getPublic()),
                keys.signingPem));
        assertThat(material.signerKid()).isEqualTo("connector-2026");
        assertThat(material.recipient()).isEqualTo(keys.recipient.getPublic());
        assertThat(material.inbox()).isNotNull();
        byte[] dek = new byte[32];
        assertThat(material.wrap().unwrap(
                material.wrap().wrap(TestKeys.RECORDS, dek))).isEqualTo(dek);
    }

    /**
     * A keystore or signing key readable by others or writable by the
     * group is refused.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void refusesWorldReadableOrGroupWritableKeystoreAndSigningKey()
            throws Exception
    {
        TestKeys keys = new TestKeys(dir);
        String pin = KeyMaterial.fingerprint(keys.recipient.getPublic());
        Files.setPosixFilePermissions(keys.keystore,
                PosixFilePermissions.fromString("rw-rw----"));
        assertThatThrownBy(() -> KeyMaterial.load(
                crypto(keys, pin, keys.signingPem)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("others or writable by group");
        Files.setPosixFilePermissions(keys.keystore,
                PosixFilePermissions.fromString("rw-------"));
        Files.setPosixFilePermissions(keys.signingPem,
                PosixFilePermissions.fromString("rw----r--"));
        assertThatThrownBy(() -> KeyMaterial.load(
                crypto(keys, pin, keys.signingPem)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("others or writable by group");
    }

    /**
     * Kubernetes secret volumes with an fsGroup: read-only for owner and
     * group (0440).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void acceptsGroupReadOnlyKeyFiles() throws Exception
    {
        TestKeys keys = new TestKeys(dir);
        String pin = KeyMaterial.fingerprint(keys.recipient.getPublic());
        Files.setPosixFilePermissions(keys.keystore,
                PosixFilePermissions.fromString("r--r-----"));
        Files.setPosixFilePermissions(keys.signingPem,
                PosixFilePermissions.fromString("r--r-----"));
        try (KeyMaterial material =
                KeyMaterial.load(crypto(keys, pin, keys.signingPem)))
        {
            assertThat(material.signerKid()).isNotBlank();
        }
    }

    /**
     * A wrong recipient pin, an unencrypted signing key and an unknown
     * provider are refused.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void refusesWrongPinUnencryptedSigningKeyAndOtherProviders()
            throws Exception
    {
        TestKeys keys = new TestKeys(dir);
        assertThatThrownBy(() -> KeyMaterial.load(
                crypto(keys, "00".repeat(32), keys.signingPem)))
                .isInstanceOf(GeneralSecurityException.class)
                .hasMessageContaining("pinned");

        Path plain = dir.resolve("plain.pem");
        Files.createFile(plain, PosixFilePermissions.asFileAttribute(
                PosixFilePermissions.fromString("rw-------")));
        Files.writeString(plain, "-----BEGIN PRIVATE KEY-----\nAAAA\n"
                + "-----END PRIVATE KEY-----\n");
        String pin = KeyMaterial.fingerprint(keys.recipient.getPublic());
        assertThatThrownBy(() -> KeyMaterial.load(crypto(keys, pin, plain)))
                .isInstanceOf(GeneralSecurityException.class)
                .hasMessageContaining("encrypted");

        CommonSettings.Crypto crypto = crypto(keys, pin, keys.signingPem);
        assertThatThrownBy(() -> KeyMaterial.load(new CommonSettings.Crypto(
                "hsm-x", "local", crypto.keystore(), crypto.keys(),
                crypto.aws(), crypto.gcp(), crypto.vault(), null, null)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown key provider");
    }

    /**
     * A key encrypted by {@code openssl pkcs8 -topk8} reads with the right
     * passphrase only. Skipped without openssl.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void readsAnOpensslEncryptedKey() throws Exception
    {
        Path key = dir.resolve("ossl.pem");
        Process process;
        try
        {
            process = new ProcessBuilder("sh", "-c", "openssl genpkey"
                    + " -algorithm EC -pkeyopt ec_paramgen_curve:P-256 "
                    + "| openssl pkcs8 -topk8 -v2 aes-256-cbc -passout pass:pw"
                    + " -out '" + key + "'")
                    .redirectErrorStream(true).start();
        }
        catch (IOException failure)
        {
            assumeTrue(false, "openssl not available");
            return;
        }
        assumeTrue(process.waitFor() == 0, "openssl failed");
        assertThat(Pem.encryptedPrivateKey(key, "pw".toCharArray()))
                .isInstanceOf(ECPrivateKey.class);
        assertThatThrownBy(() -> Pem.encryptedPrivateKey(key,
                "wrong".toCharArray()))
                .isInstanceOf(GeneralSecurityException.class);
    }

    /**
     * A KMS down at startup is waited for, with a growing pause, and the
     * keys load once it is back (design revision (ca)); one that refuses
     * the key fails startup at once, without waiting.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void waitsForAKmsThatIsDownButNotOneThatRefuses() throws Exception
    {
        TestKeys keys = new TestKeys(dir);
        String pin = KeyMaterial.fingerprint(keys.recipient.getPublic());
        CommonSettings.Crypto crypto = crypto(keys, pin, keys.signingPem,
                "fake-kms", "local", null);
        KeyGenerator aes = KeyGenerator.getInstance("AES");
        aes.init(256);
        AesKeyWrapProvider kek = new AesKeyWrapProvider(Map.of(
                TestKeys.RECORDS, aes.generateKey(),
                TestKeys.LANDED, aes.generateKey()));
        AtomicInteger down = new AtomicInteger(2);
        List<Long> pauses = new ArrayList<>();
        KeyMaterial material = KeyMaterial.load(crypto,
                (name, settings) -> failing(kek, () ->
                {
                    if (down.getAndDecrement() > 0)
                    {
                        throw new KeyServiceUnavailableException(
                                "KMS wrap unavailable",
                                new IOException("HTTP 503"));
                    }
                }), pauses::add);
        assertThat(pauses).containsExactly(1000L, 2000L);
        byte[] dek = new byte[32];
        assertThat(material.wrap().unwrap(
                material.wrap().wrap(TestKeys.RECORDS, dek))).isEqualTo(dek);

        pauses.clear();
        assertThatThrownBy(() -> KeyMaterial.load(crypto,
                (name, settings) -> failing(kek, () ->
                {
                    throw new IllegalStateException("KMS wrap refused: 403");
                }), pauses::add))
                .isInstanceOf(GeneralSecurityException.class)
                .hasMessageContaining("403");
        assertThat(pauses).isEmpty();
    }

    /**
     * A stage whose own KEK is its sink's, as the transform stage's FHIR KEK
     * (KEYS.md §1), has that one probed and starts when its key policy lets
     * it only unwrap with the records KEK; without its own KEK named, the
     * records KEK is probed and the same policy stops it.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void probesTheStagesOwnKekNotTheRecordsKekItOnlyReads() throws Exception
    {
        TestKeys keys = new TestKeys(dir);
        String pin = KeyMaterial.fingerprint(keys.recipient.getPublic());
        CommonSettings.Crypto crypto = crypto(keys, pin, keys.signingPem,
                "fake-kms", "local", null);
        String fhir = "fhir-kek/1";
        KeyGenerator aes = KeyGenerator.getInstance("AES");
        aes.init(256);
        AesKeyWrapProvider kek = new AesKeyWrapProvider(Map.of(
                TestKeys.RECORDS, aes.generateKey(), fhir,
                aes.generateKey()));
        // The transform stage's policy: Decrypt only on the records KEK.
        KeyProvider decryptOnly = new KeyProvider()
        {
            @Override
            public WrappedKey wrap(String keyRef, byte[] dataKey)
            {
                if (TestKeys.RECORDS.equals(keyRef))
                {
                    throw new IllegalStateException("KMS Encrypt refused:"
                            + " 403");
                }
                return kek.wrap(keyRef, dataKey);
            }

            @Override
            public byte[] unwrap(WrappedKey wrapped)
            {
                return kek.unwrap(wrapped);
            }
        };

        byte[] dek = new byte[32];
        new SecureRandom().nextBytes(dek);
        try (KeyMaterial material = KeyMaterial.forStage(crypto,
                (name, settings) -> decryptOnly, fhir))
        {
            assertThat(material.wrap().unwrap(
                    material.wrap().wrap(fhir, dek))).isEqualTo(dek);
            // The source's data keys, wrapped by the stage before it.
            assertThat(material.wrap().unwrap(
                    kek.wrap(TestKeys.RECORDS, dek))).isEqualTo(dek);
        }

        assertThatThrownBy(() -> KeyMaterial.forStage(crypto,
                (name, settings) -> decryptOnly))
                .isInstanceOf(GeneralSecurityException.class)
                .hasMessageContaining(TestKeys.RECORDS + " is not usable");
    }

    /**
     * A KMS whose calls first run a check, which may throw.
     *
     * @param kek   does the wrapping
     * @param check runs before each call
     * @return the provider
     */
    static KeyProvider failing(KeyProvider kek, Runnable check)
    {
        return new KeyProvider()
        {
            @Override
            public WrappedKey wrap(String keyRef, byte[] dataKey)
            {
                check.run();
                return kek.wrap(keyRef, dataKey);
            }

            @Override
            public byte[] unwrap(WrappedKey wrapped)
            {
                check.run();
                return kek.unwrap(wrapped);
            }
        };
    }
}
