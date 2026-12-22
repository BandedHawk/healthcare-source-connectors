/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.crypto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PublicKey;
import java.security.Signature;
import java.util.Base64;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests {@link DetachedSignature}: the consent feed's signatures
 * (LOCKBOX.md §6.2, LB6).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class DetachedSignatureTest
{

    /** What is signed. */
    private static final byte[] FILE = "{\"resourceType\":\"Bundle\"}"
            .getBytes(StandardCharsets.UTF_8);

    /** Creates the tests. */
    DetachedSignatureTest()
    {
    }

    /**
     * A key pair.
     *
     * @param algorithm {@code EC} or {@code Ed25519}
     * @return it
     * @throws Exception if it can't be made
     */
    static KeyPair pair(String algorithm) throws Exception
    {
        return KeyPairGenerator.getInstance(algorithm).generateKeyPair();
    }

    /**
     * Signs bytes as {@code openssl dgst -sha256 -sign} does (DER).
     *
     * @param pair  the key
     * @param bytes what is signed
     * @return the signature
     * @throws Exception if it can't be made
     */
    static byte[] sign(KeyPair pair, byte[] bytes) throws Exception
    {
        Signature signer = Signature.getInstance("EC".equals(pair
                .getPublic().getAlgorithm()) ? "SHA256withECDSA"
                        : "Ed25519");
        signer.initSign(pair.getPrivate());
        signer.update(bytes);
        return signer.sign();
    }

    /**
     * Writes public keys as a PEM file.
     *
     * @param dir  where
     * @param keys the keys
     * @return the file
     * @throws Exception if it can't be written
     */
    static Path pem(Path dir, PublicKey... keys) throws Exception
    {
        StringBuilder pem = new StringBuilder();
        for (PublicKey key : keys)
        {
            pem.append("-----BEGIN PUBLIC KEY-----\n")
                    .append(Base64.getMimeEncoder().encodeToString(
                            key.getEncoded()))
                    .append("\n-----END PUBLIC KEY-----\n");
        }
        return Files.writeString(dir.resolve("signers.pem"), pem);
    }

    /**
     * A signature, base64 or DER, by any of the trusted keys verifies and
     * names its key; one by another key, or over other bytes, doesn't.
     *
     * @param dir a directory for the keys
     * @throws Exception if the test fails to run
     */
    @Test
    void findsTheTrustedKeyThatSigned(@TempDir Path dir) throws Exception
    {
        KeyPair ec = pair("EC");
        KeyPair ed = pair("Ed25519");
        KeyPair other = pair("EC");
        List<PublicKey> signers = DetachedSignature.signers(pem(dir,
                ec.getPublic(), ed.getPublic()));

        assertThat(signers).hasSize(2);
        byte[] der = sign(ec, FILE);
        assertThat(DetachedSignature.signer(FILE, DetachedSignature.decode(
                der).orElseThrow(), signers)).contains(ec.getPublic());
        byte[] base64 = Base64.getEncoder().encode(sign(ed, FILE));
        assertThat(DetachedSignature.signer(FILE, DetachedSignature.decode(
                base64).orElseThrow(), signers)).contains(ed.getPublic());
        assertThat(DetachedSignature.signer(FILE, sign(other, FILE),
                signers)).isEmpty();
        assertThat(DetachedSignature.signer("x".getBytes(
                StandardCharsets.UTF_8), der, signers)).isEmpty();
        assertThat(DetachedSignature.fingerprint(ec.getPublic()))
                .matches("sha256:[0-9a-f]{16}");
    }

    /** No signature, or one too large, decodes to none. */
    @Test
    void decodesNoEmptyOrOversizedSignature()
    {
        assertThat(DetachedSignature.decode(new byte[0])).isEmpty();
        assertThat(DetachedSignature.decode(
                new byte[DetachedSignature.MOST_BYTES + 1])).isEmpty();
    }

    /**
     * A signers' file with no key is refused.
     *
     * @param dir a directory for the file
     * @throws Exception if the test fails to run
     */
    @Test
    void refusesSignersWithNoKey(@TempDir Path dir) throws Exception
    {
        Path empty = Files.writeString(dir.resolve("none.pem"), "nothing");
        assertThatThrownBy(() -> DetachedSignature.signers(empty))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
