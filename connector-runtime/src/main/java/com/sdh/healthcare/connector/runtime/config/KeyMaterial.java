/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.config;

import com.nimbusds.jose.EncryptionMethod;
import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWEAlgorithm;
import com.nimbusds.jose.JWEHeader;
import com.nimbusds.jose.JWEObject;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.JWSObject;
import com.nimbusds.jose.JWSSigner;
import com.nimbusds.jose.Payload;
import com.nimbusds.jose.crypto.ECDHDecrypter;
import com.nimbusds.jose.crypto.ECDHEncrypter;
import com.nimbusds.jose.crypto.ECDSASigner;
import com.nimbusds.jose.crypto.ECDSAVerifier;
import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.crypto.WrappedKey;
import com.sdh.healthcare.connector.contract.jose.JoseCrypto;
import com.sdh.healthcare.connector.contract.jose.MessageOpener;
import com.sdh.healthcare.connector.contract.jose.PodSigner;
import com.sdh.healthcare.connector.core.pipeline.Outage;
import com.sdh.healthcare.connector.core.telemetry.Expiries;
import com.sdh.healthcare.connector.kms.AwsKmsKeyProvider;
import com.sdh.healthcare.connector.kms.AzureKeyVaultKeyProvider;
import com.sdh.healthcare.connector.kms.GcpKmsKeyProvider;
import com.sdh.healthcare.connector.kms.KmsJwsSigner;
import com.sdh.healthcare.connector.kms.VaultTransitKeyProvider;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECParameterSpec;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.crypto.SecretKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A node's keys (design §7.4): the AES-256 KEKs, the ES256 signing key, the
 * recipient's public key (fingerprint pinned), and for the splitter the
 * opener of {@code item.landed} messages (its own inbox key and the landing
 * node's signing key, design §5.3.6).
 * <p>
 * Wrapping and signing can each use {@code local} (a PKCS#12 keystore, and
 * an encrypted PKCS#8 PEM) or a KMS ({@code aws-kms}, {@code gcp-kms},
 * {@code azure-keyvault}, {@code vault-transit}). Every KEK is probed with
 * a wrap and unwrap at startup, and a KMS signing key with a sign and
 * verify. Locally, startup is refused if the keystore or signing key is
 * accessible by others, writable or executable by group, or the signing
 * key isn't encrypted. Group read is allowed: Kubernetes secret volumes
 * with an {@code fsGroup} are always at least 0440. The recipient key must
 * match its pinned fingerprint. Public key files are not checked for
 * permissions.
 * <p>
 * While a stage's inbox key or the stage before's signing key is replaced
 * ({@code sdh.crypto.keys.overlap}, KEYS.md §5), the old key still opens
 * messages until the overlap ends, and every read with it is audited
 * ({@link KeyOverlapAudit}); everything the stage seals or signs is under
 * the new keys. The old key must have its own ID and be another key, and
 * the new one must be configured.
 * <p>
 * A KMS that is down or not answering at startup ({@link Outage}) is
 * waited for, trying again with a growing pause, rather than startup
 * failing: a node started during an outage is then ready as soon as the KMS
 * is back, not after its orchestrator's restart delays (design revision
 * (ca)). Any other failure, a missing key or permission among them, still
 * refuses startup at once.
 *
 * @param wrap         wraps and unwraps data keys with the KEKs
 * @param signer       signs with the stage's key: results for producers,
 *                     who verify them with it
 * @param messages     signs the pipeline's messages: with a pod key that
 *                     the stage's key vouches for (docs/PERFORMANCE.md
 *                     §3.5), or the stage's key if pod keys are off
 * @param signerKid    the signing key's ID
 * @param recipient    the public key messages are sealed to
 * @param recipientKid the recipient key's ID
 * @param inbox        opens {@code item.landed} messages; null for a
 *                     landing node
 * @param self         the stage's own public keys, to seal and sign
 *                     messages to itself (a reprocess, STAGES.md §15.8.4);
 *                     null if they aren't configured
 * @param resources    closed with the key material
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record KeyMaterial(KeyProvider wrap, JWSSigner signer,
        JWSSigner messages, String signerKid, PublicKey recipient,
        String recipientKid, MessageOpener inbox, Self self,
        List<AutoCloseable> resources)
        implements AutoCloseable
{

    /**
     * A stage's own public keys (STAGES.md §15.8.4): its inbox key's, which
     * it seals messages to itself with, and its signing key's, which its
     * opener trusts so that it can verify them.
     *
     * @param inbox     the inbox key's public half
     * @param inboxKid  the inbox key's ID
     * @param signing   the signing key's public half
     * @param signerKid the signing key's ID
     */
    public record Self(PublicKey inbox, String inboxKid, ECPublicKey signing,
            String signerKid)
    {
    }

    /** Logs the KMS signing key's fingerprint, for readers. */
    private static final Logger LOG =
            LoggerFactory.getLogger(KeyMaterial.class);

    /**
     * Permissions a private key file must not have. Group read is allowed:
     * Kubernetes adds it (mode | 0440) to secret files when the pod sets an
     * {@code fsGroup}.
     */
    private static final Set<PosixFilePermission> GROUP_OR_OTHER = EnumSet.of(
            PosixFilePermission.GROUP_WRITE, PosixFilePermission.GROUP_EXECUTE,
            PosixFilePermission.OTHERS_READ, PosixFilePermission.OTHERS_WRITE,
            PosixFilePermission.OTHERS_EXECUTE);

    /** Builds a KMS provider by name. Replaceable in tests, for emulators. */
    @FunctionalInterface
    public interface Providers
    {

        /** The real providers. */
        Providers DEFAULT = (name, crypto) -> switch (name)
        {
            case "aws-kms" -> AwsKmsKeyProvider.create(
                    Optional.ofNullable(crypto.aws().region()),
                    Optional.ofNullable(crypto.aws().endpoint()));
            case "gcp-kms" -> GcpKmsKeyProvider.create(
                    Optional.ofNullable(crypto.gcp().endpoint()));
            case "azure-keyvault" -> AzureKeyVaultKeyProvider.create();
            case "vault-transit" -> VaultTransitKeyProvider.create(
                    require(crypto.vault().address(),
                            "sdh.crypto.vault.address"),
                    crypto.vault().mount(), vaultToken(crypto.vault()),
                    Optional.ofNullable(crypto.vault().namespace()));
            default -> throw new IllegalArgumentException("Unknown key"
                    + " provider '" + name + "'; one of local, aws-kms,"
                    + " gcp-kms, azure-keyvault, vault-transit");
        };

        /**
         * Builds a provider.
         *
         * @param name   its name, such as {@code aws-kms}
         * @param crypto the key settings
         * @return the provider
         * @throws IllegalArgumentException if the name is unknown
         */
        KeyProvider create(String name, CommonSettings.Crypto crypto);
    }

    /** Pauses before the keys are tried again. Replaceable in tests. */
    @FunctionalInterface
    public interface Pause
    {

        /** Sleeps. */
        Pause SLEEP = Thread::sleep;

        /**
         * Pauses.
         *
         * @param millis how long
         * @throws InterruptedException if interrupted meanwhile
         */
        void pause(long millis) throws InterruptedException;
    }

    /** The first pause while a KMS is down at startup. */
    static final Duration FIRST_WAIT = Duration.ofSeconds(1);

    /** The longest pause while a KMS is down at startup. */
    static final Duration LONGEST_WAIT = Duration.ofSeconds(30);

    /**
     * Where the Vault token comes from: read from its file at each use, so
     * a renewed token is picked up, or the token set directly.
     *
     * @param vault the Vault settings
     * @return the token's supplier
     * @throws IllegalArgumentException if neither is set
     */
    static Supplier<String> vaultToken(CommonSettings.Vault vault)
    {
        if (vault.tokenFile() != null)
        {
            return () ->
            {
                try
                {
                    return Files.readString(vault.tokenFile()).trim();
                }
                catch (IOException unreadable)
                {
                    throw new UncheckedIOException(
                            "Vault token file unreadable", unreadable);
                }
            };
        }
        String token = require(vault.token(),
                "sdh.crypto.vault.token or sdh.crypto.vault.token-file");
        return () -> token;
    }

    /**
     * The splitter's keys: the records KEK, the landing KEK (unwrap only),
     * and the signing, recipient and inbox keys.
     *
     * @param crypto the key settings
     * @return the keys
     * @throws IOException              if a key file can't be read
     * @throws GeneralSecurityException if a key is wrong or unusable
     * @throws JOSEException            if the KMS signing probe fails
     */
    public static KeyMaterial load(CommonSettings.Crypto crypto)
            throws IOException, GeneralSecurityException, JOSEException
    {
        return load(crypto, Providers.DEFAULT);
    }

    /**
     * The splitter's keys, with KMS providers from {@code providers}. The
     * records KEK is probed with a wrap and unwrap. The landing KEK is only
     * ever unwrapped with, so it isn't probed: reading the landing ID key
     * at startup checks it.
     *
     * @param crypto    the key settings
     * @param providers builds KMS providers
     * @return the keys
     * @throws IOException              if a key file can't be read
     * @throws GeneralSecurityException if a key is wrong or unusable
     * @throws JOSEException            if the KMS signing probe fails
     */
    public static KeyMaterial load(CommonSettings.Crypto crypto,
            Providers providers)
            throws IOException, GeneralSecurityException, JOSEException
    {
        return load(crypto, providers, Pause.SLEEP);
    }

    /**
     * The splitter's keys, with KMS providers from {@code providers}, and
     * {@code pause} between tries while a KMS is down.
     *
     * @param crypto    the key settings
     * @param providers builds KMS providers
     * @param pause     pauses before trying again
     * @return the keys
     * @throws IOException              if a key file can't be read, or the
     *                                  thread is interrupted while waiting
     * @throws GeneralSecurityException if a key is wrong or unusable
     * @throws JOSEException            if the KMS signing probe fails
     */
    public static KeyMaterial load(CommonSettings.Crypto crypto,
            Providers providers, Pause pause)
            throws IOException, GeneralSecurityException, JOSEException
    {
        CommonSettings.Keys keys = crypto.keys();
        String records = require(keys.recordsKek(),
                "sdh.crypto.keys.records-kek");
        String landed = require(keys.landedItemsKek(),
                "sdh.crypto.keys.landed-items-kek");
        if (records.equals(landed))
        {
            throw new IllegalArgumentException("The records KEK must differ"
                    + " from the landing KEK (design §7.1)");
        }
        List<String> unwrapOnly = new ArrayList<>(List.of(landed));
        unwrapOnly.addAll(others(keys, records, landed));
        unwrapOnly.remove(keys.accessSubjectsKek());
        unwrapOnly.remove(keys.restrictionsKek());
        return waitingFor(crypto, providers,
                withRegister(keys, List.of(records)), unwrapOnly, true,
                pause);
    }

    /**
     * The keys of a stage after the splitter, such as the convert stage
     * (STAGES.md §9): the records KEK, probed, and the signing, recipient
     * and inbox keys. It holds no landing KEK; the inbox key opens the
     * previous stage's messages.
     *
     * @param crypto    the key settings
     * @param providers builds KMS providers
     * @return the keys
     * @throws IOException              if a key file can't be read
     * @throws GeneralSecurityException if a key is wrong or unusable
     * @throws JOSEException            if the KMS signing probe fails
     */
    public static KeyMaterial forStage(CommonSettings.Crypto crypto,
            Providers providers)
            throws IOException, GeneralSecurityException, JOSEException
    {
        return forStage(crypto, providers, null);
    }

    /**
     * The keys of a stage after the splitter whose own KEK, the one it
     * wraps new data with, may be another than the records KEK: the
     * transform stage's is its sink's, the FHIR KEK (KEYS.md §1). That one
     * is probed with a wrap and unwrap; the records KEK, which such a stage
     * only reads its source with, is unwrapped with and not probed, so a
     * stage the key policy lets only decrypt with it starts.
     *
     * @param crypto    the key settings
     * @param providers builds KMS providers
     * @param own       the stage's own KEK; null or blank for the records
     *                  KEK
     * @return the keys
     * @throws IOException              if a key file can't be read
     * @throws GeneralSecurityException if a key is wrong or unusable
     * @throws JOSEException            if the KMS signing probe fails
     */
    public static KeyMaterial forStage(CommonSettings.Crypto crypto,
            Providers providers, String own)
            throws IOException, GeneralSecurityException, JOSEException
    {
        String records = require(crypto.keys().recordsKek(),
                "sdh.crypto.keys.records-kek");
        String wraps = own == null || own.isBlank() ? records : own;
        List<String> unwrapOnly = new ArrayList<>();
        if (wraps.equals(records))
        {
            unwrapOnly.addAll(others(crypto.keys(), records));
        }
        else
        {
            unwrapOnly.add(records);
            unwrapOnly.addAll(others(crypto.keys(), wraps, records));
        }
        unwrapOnly.remove(crypto.keys().accessSubjectsKek());
        unwrapOnly.remove(crypto.keys().restrictionsKek());
        return waitingFor(crypto, providers,
                withRegister(crypto.keys(), List.of(wraps)), unwrapOnly,
                true, Pause.SLEEP);
    }

    /**
     * A landing node's keys (design §5.3): the {@code landed_items} KEK,
     * and the signing and recipient keys for {@code item.landed}. It opens
     * no messages, so {@link #inbox()} is null.
     *
     * @param crypto    the key settings
     * @param providers builds KMS providers
     * @return the keys
     * @throws IOException              if a key file can't be read
     * @throws GeneralSecurityException if a key is wrong or unusable
     * @throws JOSEException            if the KMS signing probe fails
     */
    public static KeyMaterial forLanding(CommonSettings.Crypto crypto,
            Providers providers)
            throws IOException, GeneralSecurityException, JOSEException
    {
        String landed = require(crypto.keys().landedItemsKek(),
                "sdh.crypto.keys.landed-items-kek");
        return waitingFor(crypto, providers, List.of(landed),
                others(crypto.keys(), landed), false, Pause.SLEEP);
    }

    /**
     * The KEKs a stage wraps with, and the registers' where they are set:
     * the access subject register's (ACCESS-LOG.md §5.1) and the
     * restrictions register's (LOCKBOX.md §6.1), probed like them.
     *
     * @param keys  the key settings
     * @param wraps the stage's own KEKs
     * @return them, with the registers'
     */
    private static List<String> withRegister(CommonSettings.Keys keys,
            List<String> wraps)
    {
        List<String> all = new ArrayList<>(wraps);
        for (String register : new String[] {keys.accessSubjectsKek(),
                keys.restrictionsKek()})
        {
            if (register != null && !register.isBlank()
                    && !all.contains(register))
            {
                all.add(register);
            }
        }
        return all;
    }

    /**
     * The other KEKs a stage holds (CONTROL-API-DESIGN.md §11), less its
     * own: unwrapped with, and wrapped with once rotated to. They aren't
     * probed at startup, as a KEK being retired may already be disabled;
     * a rotation probes the KEK it is to wrap with.
     *
     * @param keys the key settings
     * @param own  the stage's own KEKs, left out
     * @return the others, each once, in order
     */
    private static List<String> others(CommonSettings.Keys keys,
            String... own)
    {
        Set<String> skip = Set.of(own);
        return keys.others().stream().filter(ref -> ref != null
                && !ref.isBlank() && !skip.contains(ref)).distinct()
                .toList();
    }

    /**
     * Loads and checks the keys, trying again while a KMS is down
     * ({@link Outage}): the pause doubles from {@link #FIRST_WAIT} to
     * {@link #LONGEST_WAIT}, for as long as it takes. Each try is logged as
     * {@code crypto.kms_waiting}, and the keys loaded after waiting as
     * {@code crypto.kms_ready}. Any other failure is thrown at once.
     *
     * @param crypto     the key settings
     * @param providers  builds KMS providers
     * @param probed     KEKs wrapped and unwrapped with, probed at startup
     * @param unwrapOnly KEKs only unwrapped with, not probed
     * @param inbox      whether the inbox and landing signing keys are
     *                   required
     * @param pause      pauses before trying again
     * @return the keys
     * @throws IOException              if a key file can't be read, or the
     *                                  thread is interrupted while waiting
     * @throws GeneralSecurityException if a key is wrong or unusable
     * @throws JOSEException            if the KMS signing probe fails
     */
    private static KeyMaterial waitingFor(CommonSettings.Crypto crypto,
            Providers providers, List<String> probed, List<String> unwrapOnly,
            boolean inbox, Pause pause)
            throws IOException, GeneralSecurityException, JOSEException
    {
        long start = System.nanoTime();
        for (int attempt = 1;; attempt++)
        {
            try
            {
                KeyMaterial keys = load(crypto, providers, probed,
                        unwrapOnly, inbox);
                if (attempt > 1)
                {
                    LOG.info("crypto.kms_ready attempts={} waited_ms={}",
                            attempt, TimeUnit.NANOSECONDS.toMillis(
                                    System.nanoTime() - start));
                }
                return keys;
            }
            catch (IOException | GeneralSecurityException | JOSEException
                    | RuntimeException failure)
            {
                if (!Outage.caused(failure))
                {
                    throw failure;
                }
                long wait = Math.min(LONGEST_WAIT.toMillis(),
                        FIRST_WAIT.toMillis() << Math.min(attempt - 1, 20));
                LOG.warn("crypto.kms_waiting attempt={} wait_ms={} error={}",
                        attempt, wait, failure.getClass().getSimpleName());
                try
                {
                    pause.pause(wait);
                }
                catch (InterruptedException interrupted)
                {
                    Thread.currentThread().interrupt();
                    throw new InterruptedIOException(
                            "Interrupted waiting for the KMS");
                }
            }
        }
    }

    /**
     * Loads and checks the keys once. KMS clients opened along the way are
     * closed if anything fails.
     *
     * @param crypto     the key settings
     * @param providers  builds KMS providers
     * @param probed     KEKs wrapped and unwrapped with, probed at startup
     * @param unwrapOnly KEKs only unwrapped with, not probed
     * @param inbox      whether the splitter's inbox key and the landing
     *                   node's signing key are required
     * @return the keys
     * @throws IOException              if a key file can't be read
     * @throws GeneralSecurityException if a key is wrong or unusable
     * @throws JOSEException            if the KMS signing probe fails
     */
    private static KeyMaterial load(CommonSettings.Crypto crypto,
            Providers providers, List<String> probed, List<String> unwrapOnly,
            boolean inbox)
            throws IOException, GeneralSecurityException, JOSEException
    {
        configureJose(crypto);
        CommonSettings.Keys keys = crypto.keys();
        if (!inbox && keys.overlap() != null)
        {
            throw new IllegalArgumentException("sdh.crypto.keys.overlap is"
                    + " for a stage that opens messages; a landing node"
                    + " opens none");
        }
        List<String> all = new ArrayList<>(probed);
        all.addAll(unwrapOnly);
        String[] kekRefs = all.toArray(String[]::new);
        List<AutoCloseable> resources = new ArrayList<>();
        // One client per KMS, shared by wrapping and signing.
        Map<String, KeyProvider> byName = new LinkedHashMap<>();
        try
        {
            KeyProvider wrap = "local".equals(crypto.wrapProvider())
                    ? localKeks(crypto, kekRefs)
                    : byName.computeIfAbsent(crypto.wrapProvider(),
                            name -> track(providers.create(name, crypto),
                                    resources));
            for (String ref : probed)
            {
                probeKek(wrap, ref);
            }

            JWSSigner signer;
            // Its public half, for a stage that verifies its own messages.
            ECPublicKey ownSigning = null;
            if ("local".equals(crypto.signProvider()))
            {
                Path signingPem = require(keys.signing().pem(),
                        "sdh.crypto.keys.signing.pem");
                checkPrivate(signingPem);
                PrivateKey signing = Pem.encryptedPrivateKey(signingPem,
                        require(keys.signing().passphrase(),
                                "sdh.crypto.keys.signing.passphrase")
                                .toCharArray());
                if (!(signing instanceof ECPrivateKey ecSigning)
                        || !isP256(ecSigning.getParams()))
                {
                    throw new GeneralSecurityException(
                            "Signing key must be EC P-256 (ES256)");
                }
                signer = JoseCrypto.apply(new ECDSASigner(ecSigning));
                if (keys.signing().publicPem() != null)
                {
                    ownSigning = ecPublic(pinnedKey(
                            new CommonSettings.Recipient(keys.signing().kid(),
                                    keys.signing().publicPem(),
                                    keys.signing().sha256()),
                            "sdh.crypto.keys.signing.public"), "Signing");
                    probeSigner(signer, ownSigning);
                }
            }
            else
            {
                KeyProvider kms = byName.computeIfAbsent(
                        crypto.signProvider(),
                        name -> track(providers.create(name, crypto),
                                resources));
                String keyRef = require(keys.signing().keyRef(),
                        "sdh.crypto.keys.signing.key-ref");
                PublicKey signingPublic = kms.publicKey(keyRef);
                if (!(signingPublic instanceof ECPublicKey ecPublic)
                        || !isP256(ecPublic.getParams()))
                {
                    throw new GeneralSecurityException("Signing key " + keyRef
                            + " must be EC P-256 (ES256)");
                }
                signer = new KmsJwsSigner(kms, keyRef);
                probeSigner(signer, ecPublic);
                ownSigning = ecPublic;
                LOG.info("crypto.signing_key provider={} kid={} sha256={}"
                        + " (configure readers with this public key)",
                        crypto.signProvider(), keys.signing().kid(),
                        fingerprint(signingPublic));
            }

            PublicKey recipient =
                    pinnedKey(keys.recipient(), "sdh.crypto.keys.recipient");
            Self self = inbox ? self(keys, ownSigning) : null;
            MessageOpener opener = inbox
                    ? inboxOpener(keys, self, podKeys(crypto).revoked(),
                            Clock.systemUTC(), resources)
                    : null;
            return new KeyMaterial(wrap, signer,
                    messageSigner(crypto, signer, keys.signing().kid()),
                    keys.signing().kid(),
                    recipient, require(keys.recipient().kid(),
                            "sdh.crypto.keys.recipient.kid"),
                    opener, self, List.copyOf(resources));
        }
        catch (Exception | Error failure)
        {
            closeAll(resources);
            throw failure;
        }
    }

    /**
     * An ES256 key of its own, beside the message signing key, such as the
     * pipeline's accounting key (docs/PIPELINE-ACCOUNTING.md §4.2).
     *
     * @param signer    signs with it
     * @param kid       its key ID
     * @param publicKey its public half
     * @param resources what to close with it
     */
    public record OwnSigner(JWSSigner signer, String kid,
            ECPublicKey publicKey, List<AutoCloseable> resources)
            implements AutoCloseable
    {

        /**
         * The public half's fingerprint, as keys are pinned.
         *
         * @return the SHA-256 of its SubjectPublicKeyInfo, in hex
         */
        public String fingerprint()
        {
            try
            {
                return KeyMaterial.fingerprint(publicKey);
            }
            catch (GeneralSecurityException missing)
            {
                // Every Java platform has SHA-256.
                throw new IllegalStateException(missing);
            }
        }

        @Override
        public void close()
        {
            closeAll(resources);
        }
    }

    /**
     * Loads an ES256 key of its own, held where the message signing key is
     * ({@code sdh.crypto.sign-provider}): for {@code local}, an encrypted
     * PEM with its pinned public half; for a KMS, its reference. It is
     * probed with a signature.
     *
     * @param crypto    the key settings, for the provider
     * @param key       the key's settings
     * @param setting   the settings' name, for messages
     * @param providers builds KMS providers
     * @return the key, to close
     * @throws IOException              if a key file can't be read
     * @throws GeneralSecurityException if the key is wrong or unusable
     * @throws JOSEException            if the probe fails
     */
    public static OwnSigner ownSigner(CommonSettings.Crypto crypto,
            CommonSettings.Signing key, String setting, Providers providers)
            throws IOException, GeneralSecurityException, JOSEException
    {
        List<AutoCloseable> resources = new ArrayList<>();
        try
        {
            JWSSigner signer;
            ECPublicKey publicKey;
            if ("local".equals(crypto.signProvider()))
            {
                Path pem = require(key.pem(), setting + ".pem");
                checkPrivate(pem);
                PrivateKey loaded = Pem.encryptedPrivateKey(pem,
                        require(key.passphrase(), setting + ".passphrase")
                                .toCharArray());
                if (!(loaded instanceof ECPrivateKey ec)
                        || !isP256(ec.getParams()))
                {
                    throw new GeneralSecurityException(setting
                            + " must be EC P-256 (ES256)");
                }
                signer = JoseCrypto.apply(new ECDSASigner(ec));
                publicKey = ecPublic(pinnedKey(new CommonSettings.Recipient(
                        key.kid(), require(key.publicPem(),
                                setting + ".public-pem"), key.sha256()),
                        setting + ".public"), setting);
            }
            else
            {
                KeyProvider kms = track(providers.create(
                        crypto.signProvider(), crypto), resources);
                String keyRef = require(key.keyRef(), setting + ".key-ref");
                if (!(kms.publicKey(keyRef) instanceof ECPublicKey ec)
                        || !isP256(ec.getParams()))
                {
                    throw new GeneralSecurityException(setting + " "
                            + keyRef + " must be EC P-256 (ES256)");
                }
                signer = new KmsJwsSigner(kms, keyRef);
                publicKey = ec;
            }
            probeSigner(signer, publicKey);
            return new OwnSigner(signer, key.kid(), publicKey,
                    List.copyOf(resources));
        }
        catch (IOException | GeneralSecurityException | JOSEException
                | RuntimeException | Error failure)
        {
            closeAll(resources);
            throw failure;
        }
    }

    /**
     * The public half of the stage's signing key alone, without loading
     * the KEKs or the private key: to check the stage's audit seals
     * (HIPAA.md §3.1). From the KMS, or for a local key from its pinned
     * public PEM ({@code sdh.crypto.keys.signing.public-pem} and
     * {@code sha256}).
     *
     * @param crypto    the key settings
     * @param providers makes the KMS providers
     * @return the key; empty if a local key's public half isn't configured
     * @throws Exception if it can't be read, or isn't EC P-256
     */
    public static Optional<ECPublicKey> signingPublicKey(
            CommonSettings.Crypto crypto, Providers providers)
            throws Exception
    {
        CommonSettings.Signing signing = crypto.keys().signing();
        if ("local".equals(crypto.signProvider()))
        {
            if (signing.publicPem() == null)
            {
                return Optional.empty();
            }
            return Optional.of(ecPublic(pinnedKey(
                    new CommonSettings.Recipient(signing.kid(),
                            signing.publicPem(), signing.sha256()),
                    "sdh.crypto.keys.signing.public"), "Signing"));
        }
        KeyProvider kms = providers.create(crypto.signProvider(), crypto);
        try
        {
            return Optional.of(ecPublic(kms.publicKey(require(
                    signing.keyRef(), "sdh.crypto.keys.signing.key-ref")),
                    "Signing"));
        }
        finally
        {
            if (kms instanceof AutoCloseable closeable)
            {
                closeable.close();
            }
        }
    }

    /**
     * The public halves of the signing keys the current one replaced, by
     * their key IDs, each checked against its pinned fingerprint: for
     * checking the seals they made on the audit journal (KEYS.md §5).
     *
     * @param crypto the crypto settings
     * @return the keys, by ID, in the order configured; empty for none
     * @throws IOException              if a PEM can't be read
     * @throws GeneralSecurityException if a key isn't the one pinned, isn't
     *                                  EC P-256, or has the current key's
     *                                  ID or another retired key's
     * @throws IllegalArgumentException if a key's ID, PEM or fingerprint
     *                                  isn't given
     */
    public static Map<String, ECPublicKey> retiredSigningKeys(
            CommonSettings.Crypto crypto)
            throws IOException, GeneralSecurityException
    {
        CommonSettings.Signing signing = crypto.keys().signing();
        Map<String, ECPublicKey> keys = new LinkedHashMap<>();
        List<CommonSettings.Recipient> retired = signing.retiredKeys();
        for (int i = 0; i < retired.size(); i++)
        {
            String prefix = "sdh.crypto.keys.signing.retired[" + i + "]";
            CommonSettings.Recipient recipient = retired.get(i);
            String kid = require(recipient.kid(), prefix + ".kid");
            if (kid.equals(signing.kid()) || keys.containsKey(kid))
            {
                throw new GeneralSecurityException(prefix + ".kid must"
                        + " differ from the signing key's and every other"
                        + " retired key's");
            }
            keys.put(kid, ecPublic(pinnedKey(recipient, prefix),
                    "Retired signing"));
        }
        return keys;
    }

    /**
     * Loads a recipient's public key and checks it against its pinned
     * fingerprint.
     *
     * @param recipient the key's settings
     * @param prefix    the settings' name, for errors
     * @return the key
     * @throws IOException              if the PEM can't be read
     * @throws GeneralSecurityException if the key isn't the one pinned
     */
    public static PublicKey pinnedKey(CommonSettings.Recipient recipient,
            String prefix) throws IOException, GeneralSecurityException
    {
        PublicKey key = Pem.publicKey(require(recipient.pem(),
                prefix + ".pem"));
        String pinned = require(recipient.sha256(), prefix + ".sha256")
                .replace(":", "").toLowerCase(Locale.ROOT);
        if (!fingerprint(key).equals(pinned))
        {
            throw new GeneralSecurityException("Key " + prefix
                    + " does not match its pinned SHA-256 fingerprint");
        }
        return key;
    }

    /**
     * A stage's own public keys, if its inbox key's public half is
     * configured: that, pinned, and its signing key's public half, which
     * must then be known too (configured, or from the KMS).
     *
     * @param keys    the key settings
     * @param signing the signing key's public half; null if not known
     * @return the keys; null if the inbox key's public half isn't
     *         configured
     * @throws IOException              if a key file can't be read
     * @throws GeneralSecurityException if a key isn't the one pinned, or
     *                                  the signing key's public half isn't
     *                                  known
     */
    private static Self self(CommonSettings.Keys keys, ECPublicKey signing)
            throws IOException, GeneralSecurityException
    {
        if (keys.inbox().publicPem() == null)
        {
            return null;
        }
        if (signing == null)
        {
            throw new GeneralSecurityException("sdh.crypto.keys.signing"
                    + ".public-pem is required with sdh.crypto.keys.inbox"
                    + ".public-pem");
        }
        String inboxKid = require(keys.inbox().kid(),
                "sdh.crypto.keys.inbox.kid");
        PublicKey inbox = pinnedKey(new CommonSettings.Recipient(inboxKid,
                keys.inbox().publicPem(), keys.inbox().sha256()),
                "sdh.crypto.keys.inbox.public");
        return new Self(ecPublic(inbox, "Inbox"), inboxKid, signing,
                keys.signing().kid());
    }

    /**
     * A public key, as EC P-256.
     *
     * @param key  the key
     * @param what what it is, for errors
     * @return the key
     * @throws GeneralSecurityException if it isn't EC P-256
     */
    private static ECPublicKey ecPublic(PublicKey key, String what)
            throws GeneralSecurityException
    {
        if (!(key instanceof ECPublicKey ec) || !isP256(ec.getParams()))
        {
            throw new GeneralSecurityException(what
                    + " public key must be EC P-256");
        }
        return ec;
    }

    /**
     * Checks that an inbox key's public half is its private half's: a
     * probe sealed to the one opens with the other.
     *
     * @param inbox   the private half
     * @param pub     the public half
     * @throws GeneralSecurityException if it doesn't open
     */
    private static void probeInbox(ECPrivateKey inbox, PublicKey pub)
            throws GeneralSecurityException
    {
        try
        {
            JWEObject jwe = new JWEObject(new JWEHeader(
                    JWEAlgorithm.ECDH_ES_A256KW, EncryptionMethod.A256GCM),
                    new Payload("sdh-inbox-probe"));
            jwe.encrypt(new ECDHEncrypter((ECPublicKey) pub));
            JWEObject read = JWEObject.parse(jwe.serialize());
            read.decrypt(new ECDHDecrypter(inbox));
            if (!"sdh-inbox-probe".equals(read.getPayload().toString()))
            {
                throw new GeneralSecurityException("Inbox probe differs");
            }
        }
        catch (JOSEException | java.text.ParseException failure)
        {
            throw new GeneralSecurityException("sdh.crypto.keys.inbox"
                    + ".public-pem isn't the inbox key's public half",
                    failure);
        }
    }

    /**
     * Builds the opener of messages from the stage before: the stage's own
     * inbox private key, and the signing public key of the stage before
     * (for the splitter, the landing node's), with the stage's own when it
     * sends to itself; and during a replacement, the old ones too
     * ({@link #overlap}).
     *
     * @param keys      the key settings
     * @param self      the stage's own public keys; null if not configured
     * @param revoked   the IDs of pod statements no longer trusted
     * @param clock     tells the time, for the overlap's end
     * @param resources where the overlap's audit is noted, to be closed
     *                  with the keys
     * @return the opener
     * @throws IOException              if a key file can't be read
     * @throws GeneralSecurityException if a key isn't EC P-256, or the
     *                                  inbox key's public half isn't its
     * @throws IllegalArgumentException if an overlap's setting is missing,
     *                                  or its old key is the new one
     */
    private static MessageOpener inboxOpener(CommonSettings.Keys keys,
            Self self, List<String> revoked, Clock clock,
            List<AutoCloseable> resources)
            throws IOException, GeneralSecurityException
    {
        requireNewKeys(keys.overlap(), keys);
        Path pem = require(keys.inbox().pem(), "sdh.crypto.keys.inbox.pem");
        checkPrivate(pem);
        PrivateKey key = Pem.encryptedPrivateKey(pem,
                require(keys.inbox().passphrase(),
                        "sdh.crypto.keys.inbox.passphrase").toCharArray());
        if (!(key instanceof ECPrivateKey ecKey) || !isP256(ecKey.getParams()))
        {
            throw new GeneralSecurityException("Inbox key must be EC P-256");
        }
        PublicKey signer = Pem.publicKey(require(keys.landingSigner().pem(),
                "sdh.crypto.keys.landing-signer.pem"));
        if (!(signer instanceof ECPublicKey ecSigner)
                || !isP256(ecSigner.getParams()))
        {
            throw new GeneralSecurityException(
                    "Landing signing key must be EC P-256 (ES256)");
        }
        String upstreamKid = require(keys.landingSigner().kid(),
                "sdh.crypto.keys.landing-signer.kid");
        Map<String, ECPublicKey> signers = new LinkedHashMap<>();
        signers.put(upstreamKid, ecSigner);
        if (self != null)
        {
            probeInbox(ecKey, self.inbox());
            if (self.signerKid().equals(upstreamKid))
            {
                throw new GeneralSecurityException("The stage's signing key"
                        + " ID is the stage before's: " + upstreamKid);
            }
            signers.put(self.signerKid(), self.signing());
        }
        String inboxKid = require(keys.inbox().kid(),
                "sdh.crypto.keys.inbox.kid");
        return new MessageOpener(Map.of(inboxKid, key), signers,
                Set.copyOf(revoked), overlap(keys, inboxKid, ecKey,
                        upstreamKid, ecSigner, self, clock, resources));
    }

    /**
     * Checks that a replacement's new keys are configured: an overlap names
     * the old keys, and the stage's {@code inbox} and
     * {@code landing-signer} must be the new ones.
     *
     * @param overlap the overlap's settings; null if none
     * @param keys    the key settings
     * @throws IllegalArgumentException if an old key is given without its
     *                                  new one
     */
    private static void requireNewKeys(CommonSettings.Overlap overlap,
            CommonSettings.Keys keys)
    {
        if (overlap == null)
        {
            return;
        }
        if (overlap.inbox() != null && (keys.inbox().pem() == null
                || keys.inbox().kid() == null))
        {
            throw new IllegalArgumentException("sdh.crypto.keys.overlap"
                    + ".inbox is the key being replaced: the new one,"
                    + " sdh.crypto.keys.inbox (kid, pem), is required");
        }
        if (overlap.landingSigner() != null
                && (keys.landingSigner().pem() == null
                        || keys.landingSigner().kid() == null))
        {
            throw new IllegalArgumentException("sdh.crypto.keys.overlap"
                    + ".landing-signer is the key being replaced: the new"
                    + " one, sdh.crypto.keys.landing-signer (kid, pem), is"
                    + " required");
        }
    }

    /**
     * The keys being replaced, which still open messages until the
     * overlap's end (KEYS.md §5): the old inbox key, the stage before's old
     * signing key, or both. Each must have its own key ID and be another
     * key than the new one. Its start is audited for each key
     * ({@code keys.overlap_started}); an overlap already over loads
     * nothing ({@code keys.overlap_expired}).
     *
     * @param keys        the key settings
     * @param inboxKid    the new inbox key's ID
     * @param inbox       the new inbox key
     * @param upstreamKid the stage before's new signing key's ID
     * @param upstream    the stage before's new signing key
     * @param self        the stage's own public keys; null if not
     *                    configured
     * @param clock       tells the time
     * @param resources   where the overlap's audit is noted
     * @return the overlap; null if none is configured, or it is over
     * @throws IOException              if a key file can't be read
     * @throws GeneralSecurityException if an old key isn't EC P-256
     * @throws IllegalArgumentException if a setting is missing, or an old
     *                                  key has a new key's ID or is the new
     *                                  key
     */
    private static MessageOpener.Overlap overlap(CommonSettings.Keys keys,
            String inboxKid, ECPrivateKey inbox, String upstreamKid,
            ECPublicKey upstream, Self self, Clock clock,
            List<AutoCloseable> resources)
            throws IOException, GeneralSecurityException
    {
        CommonSettings.Overlap overlap = keys.overlap();
        if (overlap == null)
        {
            return null;
        }
        Instant until = require(overlap.until(),
                "sdh.crypto.keys.overlap.until");
        if (overlap.inbox() == null && overlap.landingSigner() == null)
        {
            throw new IllegalArgumentException("sdh.crypto.keys.overlap"
                    + " needs the key being replaced: inbox,"
                    + " landing-signer or both");
        }
        if (!clock.instant().isBefore(until))
        {
            KeyOverlapAudit.endedBeforeStart(until);
            return null;
        }
        // Once it is over there is nothing left to warn of.
        Expiries.watch(Expiries.KEY_OVERLAP, "messages",
                () -> clock.instant().isBefore(until) ? until : null);
        Map<String, PrivateKey> oldInboxes = new LinkedHashMap<>();
        if (overlap.inbox() != null)
        {
            String kid = require(overlap.inbox().kid(),
                    "sdh.crypto.keys.overlap.inbox.kid");
            Path pem = require(overlap.inbox().pem(),
                    "sdh.crypto.keys.overlap.inbox.pem");
            checkPrivate(pem);
            PrivateKey old = Pem.encryptedPrivateKey(pem,
                    require(overlap.inbox().passphrase(),
                            "sdh.crypto.keys.overlap.inbox.passphrase")
                            .toCharArray());
            if (!(old instanceof ECPrivateKey ecOld)
                    || !isP256(ecOld.getParams()))
            {
                throw new GeneralSecurityException(
                        "The old inbox key must be EC P-256");
            }
            if (kid.equals(inboxKid))
            {
                throw new IllegalArgumentException("sdh.crypto.keys.overlap"
                        + ".inbox.kid must differ from sdh.crypto.keys.inbox"
                        + ".kid: " + kid);
            }
            if (ecOld.getS().equals(inbox.getS()))
            {
                throw new IllegalArgumentException("sdh.crypto.keys.overlap"
                        + ".inbox is the same key as sdh.crypto.keys.inbox:"
                        + " a replacement needs a new key");
            }
            oldInboxes.put(kid, ecOld);
        }
        Map<String, ECPublicKey> oldSigners = new LinkedHashMap<>();
        if (overlap.landingSigner() != null)
        {
            String kid = require(overlap.landingSigner().kid(),
                    "sdh.crypto.keys.overlap.landing-signer.kid");
            ECPublicKey old = ecPublic(Pem.publicKey(require(
                    overlap.landingSigner().pem(),
                    "sdh.crypto.keys.overlap.landing-signer.pem")),
                    "The old landing signing");
            if (kid.equals(upstreamKid)
                    || (self != null && kid.equals(self.signerKid())))
            {
                throw new IllegalArgumentException("sdh.crypto.keys.overlap"
                        + ".landing-signer.kid must differ from"
                        + " sdh.crypto.keys.landing-signer.kid and the"
                        + " stage's own: " + kid);
            }
            if (fingerprint(old).equals(fingerprint(upstream)))
            {
                throw new IllegalArgumentException("sdh.crypto.keys.overlap"
                        + ".landing-signer is the same key as"
                        + " sdh.crypto.keys.landing-signer: a replacement"
                        + " needs a new key");
            }
            oldSigners.put(kid, old);
        }
        KeyOverlapAudit audit = new KeyOverlapAudit(until, clock);
        resources.add(audit);
        for (String old : oldInboxes.keySet())
        {
            KeyOverlapAudit.started(MessageOpener.KeyRole.INBOX, inboxKid,
                    old, until);
        }
        for (String old : oldSigners.keySet())
        {
            KeyOverlapAudit.started(MessageOpener.KeyRole.SIGNER,
                    upstreamKid, old, until);
        }
        return new MessageOpener.Overlap(oldInboxes, oldSigners, until,
                clock, audit);
    }

    /**
     * Sets how this process seals and opens messages, loading the chosen
     * provider (docs/PERFORMANCE.md §13).
     *
     * @param crypto the key settings
     * @throws IllegalStateException    if the provider can't be loaded
     * @throws IllegalArgumentException if a setting is out of range
     */
    private static void configureJose(CommonSettings.Crypto crypto)
    {
        CommonSettings.Jose jose = crypto.jose() == null
                ? CommonSettings.Jose.DEFAULT : crypto.jose();
        JoseCrypto.Settings settings = jose.toSettings();
        JoseCrypto.configure(settings);
        LOG.info("crypto.jose provider={} agreement_messages={}"
                + " agreement_lifetime_s={}", settings.provider(),
                settings.agreementMessages(),
                settings.agreementLifetime().toSeconds());
    }

    /**
     * The pod-key settings, or their defaults if none are given.
     *
     * @param crypto the key settings
     * @return the pod-key settings
     */
    private static CommonSettings.PodKeys podKeys(
            CommonSettings.Crypto crypto)
    {
        return crypto.podKeys() == null ? CommonSettings.PodKeys.DEFAULT
                : crypto.podKeys();
    }

    /**
     * Builds what signs the pipeline's messages: a {@link PodSigner} whose
     * statements the stage's key signs, or the stage's key itself if pod
     * keys are off (docs/PERFORMANCE.md §3.5).
     *
     * @param crypto    the key settings
     * @param stage     signs with the stage's key
     * @param signerKid the stage key's ID
     * @return the message signer
     */
    private static JWSSigner messageSigner(CommonSettings.Crypto crypto,
            JWSSigner stage, String signerKid)
    {
        CommonSettings.PodKeys settings = podKeys(crypto);
        if (!settings.enabled())
        {
            return stage;
        }
        String pod = Optional.ofNullable(System.getenv("HOSTNAME"))
                .filter(name -> !name.isBlank()).orElse("unknown");
        return new PodSigner(stage, signerKid, signerKid, pod,
                settings.lifetime(), Clock.systemUTC(),
                statement -> LOG.info("crypto.pod_statement id={} pod={}"
                        + " not_after={}", statement.id(), statement.pod(),
                        statement.notAfter()));
    }

    /**
     * Loads the KEKs from the local keystore.
     *
     * @param crypto the key settings
     * @param refs   the KEKs' aliases
     * @return a provider wrapping with them
     * @throws IOException              if the keystore can't be read
     * @throws GeneralSecurityException if a KEK is missing or isn't
     *                                  AES-256
     */
    private static KeyProvider localKeks(CommonSettings.Crypto crypto,
            String[] refs) throws IOException, GeneralSecurityException
    {
        Path keystorePath = require(crypto.keystore().path(),
                "sdh.crypto.keystore.path");
        checkPrivate(keystorePath);
        char[] keystorePassword = require(crypto.keystore().password(),
                "sdh.crypto.keystore.password").toCharArray();
        KeyStore keystore = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(keystorePath))
        {
            keystore.load(in, keystorePassword);
        }
        Map<String, SecretKey> keks = new LinkedHashMap<>();
        for (String ref : refs)
        {
            if (!(keystore.getKey(ref, keystorePassword)
                            instanceof SecretKey key)
                    ||!"AES".equalsIgnoreCase(key.getAlgorithm())
                    || key.getEncoded().length != 32)
            {
                throw new GeneralSecurityException("Keystore entry '" + ref
                        + "' must be an AES-256 secret key");
            }
            keks.put(ref, key);
        }
        return new AesKeyWrapProvider(keks);
    }

    /**
     * Wraps and unwraps a throwaway key, so a missing KEK or permission
     * stops startup rather than the first item.
     *
     * @param provider wraps with the KEK
     * @param ref      the KEK
     * @throws GeneralSecurityException if the KEK can't be used
     */
    public static void probeKek(KeyProvider provider, String ref)
            throws GeneralSecurityException
    {
        byte[] probe = new byte[32];
        new SecureRandom().nextBytes(probe);
        try
        {
            WrappedKey wrapped = provider.wrap(ref, probe);
            if (!MessageDigest.isEqual(probe, provider.unwrap(wrapped)))
            {
                throw new GeneralSecurityException(
                        "KEK " + ref + " did not round-trip");
            }
        }
        catch (RuntimeException failure)
        {
            throw new GeneralSecurityException("KEK " + ref
                    + " is not usable: " + failure.getMessage(), failure);
        }
    }

    /**
     * Signs a probe through the KMS and verifies it with the key's public
     * half.
     *
     * @param signer    signs through the KMS
     * @param publicKey the key's public half
     * @throws JOSEException            if signing fails
     * @throws GeneralSecurityException if the signature doesn't verify
     */
    static void probeSigner(JWSSigner signer, ECPublicKey publicKey)
            throws JOSEException, GeneralSecurityException
    {
        JWSObject jws = new JWSObject(new JWSHeader(JWSAlgorithm.ES256),
                new Payload("sdh-signing-probe"));
        jws.sign(signer);
        if (!jws.verify(new ECDSAVerifier(publicKey)))
        {
            throw new GeneralSecurityException("KMS signature did not verify"
                    + " with the key's public key");
        }
    }

    /**
     * Notes a provider to close later, if it holds resources.
     *
     * @param provider  the provider
     * @param resources where to note it
     * @return the provider
     */
    private static KeyProvider track(KeyProvider provider,
            List<AutoCloseable> resources)
    {
        if (provider instanceof AutoCloseable closeable)
        {
            resources.add(closeable);
        }
        return provider;
    }

    /**
     * Closes resources, ignoring failures.
     *
     * @param resources the resources
     */
    private static void closeAll(List<AutoCloseable> resources)
    {
        for (AutoCloseable resource : resources)
        {
            try
            {
                resource.close();
            }
            catch (Exception ignored)
            {
                // shutting down
            }
        }
    }

    /** Closes the KMS clients. */
    @Override
    public void close()
    {
        closeAll(resources);
    }

    /**
     * A public key's fingerprint, as pinned in configuration.
     *
     * @param key the key
     * @return the lower-case hex SHA-256 of its SubjectPublicKeyInfo
     * @throws GeneralSecurityException if SHA-256 isn't available
     */
    public static String fingerprint(PublicKey key)
            throws GeneralSecurityException
    {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(key.getEncoded()));
    }

    /**
     * Reads an encrypted PKCS#8 private key under the same rules as the
     * signing key: owner-only (or group-read) permissions and a passphrase.
     * Used by operator tools for the recovery key of old fallback files
     * (design §11.4).
     *
     * @param pem        the key file
     * @param passphrase its passphrase
     * @return the key
     * @throws IOException              if the file can't be read, or is too
     *                                  open
     * @throws GeneralSecurityException if the passphrase is wrong
     */
    public static PrivateKey loadPrivateKey(Path pem, char[] passphrase)
            throws IOException, GeneralSecurityException
    {
        checkPrivate(pem);
        return Pem.encryptedPrivateKey(pem, passphrase);
    }

    /**
     * Checks that a private key file exists and isn't too open.
     *
     * @param file the file
     * @throws IOException if it is missing, accessible by others, or
     *                     writable or executable by group
     */
    static void checkPrivate(Path file) throws IOException
    {
        if (!Files.isRegularFile(file))
        {
            throw new IOException("Key file not found: " + file.getFileName());
        }
        if (FileSystems.getDefault().supportedFileAttributeViews()
                .contains("posix"))
        {
            Set<PosixFilePermission> permissions =
                    Files.getPosixFilePermissions(file);
            permissions.retainAll(GROUP_OR_OTHER);
            if (!permissions.isEmpty())
            {
                throw new IOException("Key file " + file.getFileName()
                        + " must not be accessible by others or writable by"
                        + " group (chmod 600 or 640)");
            }
        }
    }

    /**
     * Tells whether EC parameters are P-256's.
     *
     * @param params the parameters
     * @return true for a 256-bit prime curve with cofactor 1
     */
    private static boolean isP256(ECParameterSpec params)
    {
        return params.getCurve().getField().getFieldSize() == 256
                && params.getCofactor() == 1
                && params.getOrder().bitLength() == 256;
    }

    /**
     * Checks that a setting is there.
     *
     * @param <T>   its type
     * @param value its value
     * @param name  its name, for the message
     * @return the value
     * @throws IllegalArgumentException if it is null or blank
     */
    static <T> T require(T value, String name)
    {
        if (value == null || (value instanceof String text && text.isBlank()))
        {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }
}
