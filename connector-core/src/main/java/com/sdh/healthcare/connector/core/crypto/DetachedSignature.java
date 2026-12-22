/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.crypto;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A detached signature over a file's bytes, as the custodian's consent
 * feed carries one (LOCKBOX.md §6.2, LB6), made the way a WSTL set's is
 * (the transformer's {@code SetSignature}, UPGRADES.md §3.4): with any
 * tool that signs a file with SHA-256, {@code cosign sign-blob} (base64)
 * or {@code openssl dgst -sha256 -sign} (DER), with an ECDSA, RSA (PKCS #1
 * v1.5) or Ed25519 key. The signers' public keys are PEM {@code PUBLIC
 * KEY} blocks, one file holding one or more, so that a new signing key
 * can be added before the old one is retired.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class DetachedSignature
{

    /** The most a signature may be: far more than any signature. */
    public static final int MOST_BYTES = 64 * 1024;

    /** A PEM public key block. */
    private static final Pattern PEM = Pattern.compile(
            "-----BEGIN PUBLIC KEY-----([A-Za-z0-9+/=\\s]+)"
                    + "-----END PUBLIC KEY-----");

    /** The characters of a base64 signature, with line breaks. */
    private static final Pattern BASE64 =
            Pattern.compile("[A-Za-z0-9+/=\\s]+");

    /** The key algorithms tried on a public key, in order. */
    private static final String[] KEY_ALGORITHMS = {"EC", "RSA", "Ed25519"};

    /** Not instantiated. */
    private DetachedSignature()
    {
    }

    /**
     * Reads the signers' public keys.
     *
     * @param file a PEM file of one or more {@code PUBLIC KEY} blocks
     * @return the keys, at least one
     * @throws IllegalArgumentException if the file can't be read, holds no
     *                                  key, or a key that isn't EC, RSA or
     *                                  Ed25519
     */
    public static List<PublicKey> signers(Path file)
    {
        String pem;
        try
        {
            pem = Files.readString(file, StandardCharsets.US_ASCII);
        }
        catch (IOException | RuntimeException failure)
        {
            throw new IllegalArgumentException("The signers' keys can't be"
                    + " read: " + file, failure);
        }
        List<PublicKey> keys = new ArrayList<>();
        Matcher block = PEM.matcher(pem);
        while (block.find())
        {
            byte[] der;
            try
            {
                der = Base64.getMimeDecoder().decode(block.group(1));
            }
            catch (IllegalArgumentException failure)
            {
                throw new IllegalArgumentException("The signers' keys hold"
                        + " one that isn't base64: " + file, failure);
            }
            keys.add(key(der, file));
        }
        if (keys.isEmpty())
        {
            throw new IllegalArgumentException("The signers' keys hold no"
                    + " PEM public key: " + file);
        }
        return List.copyOf(keys);
    }

    /**
     * Decodes a signature, base64 (as {@code cosign sign-blob} writes it)
     * or DER (as {@code openssl dgst -sign} does).
     *
     * @param bytes the signature as sent
     * @return its bytes; empty if it is empty or too large to be one
     */
    public static Optional<byte[]> decode(byte[] bytes)
    {
        if (bytes.length == 0 || bytes.length > MOST_BYTES)
        {
            return Optional.empty();
        }
        String text = new String(bytes, StandardCharsets.ISO_8859_1);
        if (!text.isBlank() && BASE64.matcher(text).matches())
        {
            try
            {
                return Optional.of(Base64.getMimeDecoder()
                        .decode(text.strip()));
            }
            catch (IllegalArgumentException notBase64)
            {
                return Optional.of(bytes);
            }
        }
        return Optional.of(bytes);
    }

    /**
     * The key that signed some bytes.
     *
     * @param signed    the bytes signed
     * @param signature the signature, decoded
     * @param signers   the keys that may have signed them
     * @return the first key the signature verifies with; empty if none
     */
    public static Optional<PublicKey> signer(byte[] signed, byte[] signature,
            List<PublicKey> signers)
    {
        for (PublicKey key : signers)
        {
            if (verifies(signed, signature, key))
            {
                return Optional.of(key);
            }
        }
        return Optional.empty();
    }

    /**
     * A key's fingerprint, for the log: the first 16 hex digits of the
     * SHA-256 of its encoding, as {@code openssl pkey -pubin -outform DER
     * | sha256sum} gives it.
     *
     * @param key the key
     * @return {@code sha256:} and 16 hex digits
     */
    public static String fingerprint(PublicKey key)
    {
        try
        {
            byte[] sha = MessageDigest.getInstance("SHA-256")
                    .digest(key.getEncoded());
            return "sha256:" + HexFormat.of().formatHex(sha, 0, 8);
        }
        catch (GeneralSecurityException failure)
        {
            throw new IllegalStateException("No SHA-256", failure);
        }
    }

    /**
     * Whether a signature verifies with a key: SHA-256 with ECDSA or RSA,
     * or Ed25519.
     *
     * @param signed    the bytes signed
     * @param signature the signature
     * @param key       the key
     * @return true if it verifies; false if not, or malformed
     */
    private static boolean verifies(byte[] signed, byte[] signature,
            PublicKey key)
    {
        String algorithm = switch (key.getAlgorithm())
        {
            case "EC" -> "SHA256withECDSA";
            case "RSA" -> "SHA256withRSA";
            default -> "Ed25519";
        };
        try
        {
            Signature verifier = Signature.getInstance(algorithm);
            verifier.initVerify(key);
            verifier.update(signed);
            return verifier.verify(signature);
        }
        catch (GeneralSecurityException | RuntimeException malformed)
        {
            return false;
        }
    }

    /**
     * Decodes a public key as the first algorithm that takes it.
     *
     * @param der  the key's X.509 SubjectPublicKeyInfo
     * @param file the file it came from, for the message
     * @return the key
     * @throws IllegalArgumentException if no algorithm takes it
     */
    private static PublicKey key(byte[] der, Path file)
    {
        for (String algorithm : KEY_ALGORITHMS)
        {
            try
            {
                return KeyFactory.getInstance(algorithm)
                        .generatePublic(new X509EncodedKeySpec(der));
            }
            catch (GeneralSecurityException notThisOne)
            {
                // the next algorithm may take it
            }
        }
        throw new IllegalArgumentException("The signers' keys hold one"
                + " that isn't EC, RSA or Ed25519: " + file);
    }
}
