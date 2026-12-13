/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.nimbusds.jose.JWSSigner;
import com.sdh.healthcare.connector.contract.jose.MessageSealer;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import com.sdh.healthcare.connector.runtime.config.KeyMaterial;
import java.security.PublicKey;

/**
 * How a stage seals the producer's failure report (STAGES.md §15.9, 4e):
 * signed with the stage's key, as results for producers are, and sealed
 * to the producer's own public key, as the stage's settings pin it
 * ({@code sdh.results.recipient}).
 *
 * @param producer    the producer's public key
 * @param producerKid its key ID, put in the report's header
 * @param signer      signs with the stage's key
 * @param signerKid   the stage's signing key's ID
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record ProducerSeal(PublicKey producer, String producerKid,
        JWSSigner signer, String signerKid)
{

    /** The settings that pin the producer's key. */
    public static final String SETTING = "sdh.results.recipient";

    /**
     * The seal a stage's settings and keys give.
     *
     * @param pinned the producer's key, as {@value #SETTING} sets it; null
     *               if not set
     * @param keys   the stage's keys, whose signer signs
     * @return the seal; null if no producer's key is set
     * @throws Exception if the key can't be read, or isn't the one pinned
     */
    public static ProducerSeal of(CommonSettings.Recipient pinned,
            KeyMaterial keys) throws Exception
    {
        if (pinned == null || pinned.pem() == null)
        {
            return null;
        }
        PublicKey producer = KeyMaterial.pinnedKey(pinned, SETTING);
        String kid = pinned.kid() == null || pinned.kid().isBlank()
                ? KeyMaterial.fingerprint(producer) : pinned.kid();
        return new ProducerSeal(producer, kid, keys.signer(),
                keys.signerKid());
    }

    /**
     * The SHA-256 of the producer's key, as the audit and the operator see
     * it.
     *
     * @return it, in hex
     */
    public String fingerprint()
    {
        try
        {
            return KeyMaterial.fingerprint(producer);
        }
        catch (java.security.GeneralSecurityException missing)
        {
            throw new IllegalStateException("No SHA-256", missing);
        }
    }

    /**
     * Seals a report.
     *
     * @param payload the report
     * @return it, signed and sealed: a compact JWE
     */
    public String seal(java.util.Map<String, Object> payload)
    {
        return new String(new MessageSealer(signer, signerKid, producer,
                producerKid).seal(payload),
                java.nio.charset.StandardCharsets.US_ASCII);
    }
}
