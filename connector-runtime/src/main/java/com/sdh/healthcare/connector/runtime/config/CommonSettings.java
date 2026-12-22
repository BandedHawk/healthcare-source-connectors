/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.config;

import com.sdh.healthcare.connector.contract.jose.JoseCrypto;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.util.unit.DataSize;

/**
 * The {@code sdh.*} settings both connector applications have (design §14):
 * the lease, keys, queue, retries, telemetry export and the parts of table
 * maintenance that don't depend on the tables. Each application's
 * own settings record holds these, under the same names, beside the settings
 * only it has. Secrets (passwords, passphrases) normally come from
 * environment variables or a Spring {@code configtree:} mount.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class CommonSettings
{

    /** Not instantiated: this class only holds the settings records. */
    private CommonSettings()
    {
    }

    /**
     * The single-instance lease (design §9.3).
     *
     * @param jdbc          the database the lease is kept in
     * @param name          the lease's name, unique to one connector or
     *                      intake
     * @param ttl           how long the lease lasts without a renewal
     * @param renewInterval how often it is renewed
     * @param safetyMargin  taken off the TTL locally, for clock drift
     */
    public record Lease(@DefaultValue Jdbc jdbc,
            @DefaultValue("file-connector") String name,
            @DefaultValue("60s") Duration ttl,
            @DefaultValue("15s") Duration renewInterval,
            @DefaultValue("10s") Duration safetyMargin)
    {
    }

    /**
     * The lease database.
     *
     * @param url      the JDBC URL
     * @param username the database user
     * @param password the user's password, from the environment
     * @param table    the lease table
     * @param poolSize the most connections a process's pool for its own
     *                 registry, leases and checkpoints holds (2 by default;
     *                 docs/PERFORMANCE.md §13.3); the audit journal and a
     *                 shared commit keep pools of their own
     */
    public record Jdbc(String url, String username, String password,
            @DefaultValue("sdh_lease") String table,
            @DefaultValue("2") int poolSize)
    {

        /**
         * Checks the pool size.
         *
         * @throws IllegalArgumentException if it is under 1
         */
        public Jdbc
        {
            if (poolSize < 1)
            {
                throw new IllegalArgumentException(
                        "sdh.lease.jdbc.pool-size must be at least 1");
            }
        }
    }

    /**
     * Keys and who holds them (design §7.4).
     *
     * @param wrapProvider who wraps batch data keys with the KEKs:
     *                     {@code local}, {@code aws-kms}, {@code gcp-kms},
     *                     {@code azure-keyvault} or {@code vault-transit}
     * @param signProvider who holds the message signing key, with the same
     *                     choices
     * @param keystore     the local keystore, for {@code local}
     * @param keys         which keys to use
     * @param aws          AWS KMS settings
     * @param gcp          Google Cloud KMS settings
     * @param vault        Vault Transit settings
     * @param podKeys      signing with pod keys; null for the defaults
     * @param jose         how messages are sealed and opened; null for the
     *                     defaults
     */
    public record Crypto(@DefaultValue("local") String wrapProvider,
            @DefaultValue("local") String signProvider,
            @DefaultValue Keystore keystore, @DefaultValue Keys keys,
            @DefaultValue Aws aws, @DefaultValue Gcp gcp,
            @DefaultValue Vault vault, @DefaultValue PodKeys podKeys,
            @DefaultValue Jose jose)
    {
    }

    /**
     * How messages are sealed and opened (design §7.4,
     * docs/PERFORMANCE.md §13).
     *
     * @param provider          who does the elliptic-curve work:
     *                          {@code jdk} (the default, any platform),
     *                          {@code accp} (Amazon Corretto Crypto
     *                          Provider, native, Linux x86_64 and arm64)
     *                          or {@code conscrypt} (Conscrypt, native,
     *                          the same platforms); a native one that
     *                          can't load stops the process at startup
     * @param agreementMessages the most messages sealed under one key
     *                          agreement (one ephemeral key); 1 agrees
     *                          a key for every message
     * @param agreementLifetime the longest one key agreement is used for
     */
    public record Jose(@DefaultValue("jdk") String provider,
            @DefaultValue("10000") int agreementMessages,
            @DefaultValue("60s") Duration agreementLifetime)
    {

        /** The defaults: the JDK, 10,000 messages or 60 seconds. */
        public static final Jose DEFAULT = new Jose("jdk", 10_000,
                Duration.ofSeconds(60));

        /**
         * The settings as the contract's sealer and opener take them.
         *
         * @return them
         * @throws IllegalArgumentException if a setting is out of range
         */
        public JoseCrypto.Settings toSettings()
        {
            return new JoseCrypto.Settings(provider, agreementMessages,
                    agreementLifetime);
        }
    }

    /**
     * Signing messages with a key of each pod's own, which the stage's key
     * vouches for in a statement (docs/PERFORMANCE.md §3.5), so the KMS
     * signs once per pod every half {@code lifetime}, not every message.
     * Results sent to producers are still signed with the stage's key.
     *
     * @param enabled  whether messages are signed with pod keys
     * @param lifetime how long a statement vouches for a pod's key
     * @param revoked  the IDs of statements whose messages are refused, as
     *                 the {@code crypto.pod_statement} log line gives them,
     *                 for a pod key thought exposed
     */
    public record PodKeys(@DefaultValue("true") boolean enabled,
            @DefaultValue("1h") Duration lifetime,
            @DefaultValue List<String> revoked)
    {

        /** The defaults: on, an hour, nothing revoked. */
        public static final PodKeys DEFAULT =
                new PodKeys(true, Duration.ofHours(1), List.of());
    }

    /**
     * AWS KMS. Credentials come from the default AWS chain.
     *
     * @param region   the region
     * @param endpoint an endpoint override, such as a VPC endpoint
     */
    public record Aws(String region, URI endpoint)
    {
    }

    /**
     * Google Cloud KMS. Credentials come from Application Default
     * Credentials.
     *
     * @param endpoint an endpoint override, such as a regional endpoint
     */
    public record Gcp(String endpoint)
    {
    }

    /**
     * Vault (or OpenBao) Transit.
     *
     * @param address   the server's address
     * @param token     a token, from the environment; or
     * @param tokenFile a file holding one, read again for every request
     *                  (as Vault Agent writes it)
     * @param mount     where the Transit engine is mounted
     * @param namespace the Vault namespace, if any
     */
    public record Vault(URI address, String token, Path tokenFile,
            @DefaultValue("transit") String mount, String namespace)
    {
    }

    /**
     * The PKCS#12 keystore holding the AES-256 KEKs, for {@code local}. Its
     * entries' aliases are the KEK references.
     *
     * @param path     the keystore file
     * @param password its password, from the environment
     */
    public record Keystore(Path path, String password)
    {
    }

    /**
     * Which keys to use. Each application requires only the keys it needs.
     *
     * @param recordsKek     the KEK of the {@code records} table; the
     *                       splitter only
     * @param landedItemsKek the KEK of {@code landed_items} (design §5.3):
     *                       the landing node wraps with it, the splitter
     *                       only unwraps
     * @param signing        the message signing key
     * @param recipient      the public key messages are encrypted to: for
     *                       the landing node, the splitter's inbox key
     * @param inbox          the splitter's own key pair, which
     *                       {@code item.landed} messages are encrypted to;
     *                       the splitter only
     * @param landingSigner  the landing node's signing public key, which
     *                       {@code item.landed} messages must be signed
     *                       with; the splitter only
     * @param otherKeks      KEKs the stage holds besides its own
     *                       (CONTROL-API-DESIGN.md §11): one it may be
     *                       rotated to, and those still wrapping its
     *                       stored data. Only the {@code local} provider
     *                       needs them listed, to load them from its
     *                       keystore; a KMS reaches any key its rights
     *                       allow. Null or empty for none
     * @param overlap        the inbox key and the stage before's signing
     *                       key being replaced, still accepted until a set
     *                       time (KEYS.md §5); null for none
     * @param accessSubjectsKek the KEK of the access subject register
     *                       (ACCESS-LOG.md §5.1), which split and transform
     *                       wrap with when the access log is on; null if
     *                       it is off
     * @param restrictionsKek the KEK of the restrictions register
     *                       (LOCKBOX.md §6.1), which seals each Consent; the
     *                       transform stage and its control API only; null
     *                       if the stage holds no register
     */
    public record Keys(String recordsKek, String landedItemsKek,
            @DefaultValue Signing signing, @DefaultValue Recipient recipient,
            @DefaultValue InboxKey inbox, @DefaultValue Signer landingSigner,
            List<String> otherKeks, Overlap overlap,
            String accessSubjectsKek, String restrictionsKek)
    {

        /**
         * Binds the keys: the constructor settings are bound with, the
         * other being for code.
         *
         * @param recordsKek        as in the record, above
         * @param landedItemsKek    as in the record, above
         * @param signing           as in the record, above
         * @param recipient         as in the record, above
         * @param inbox             as in the record, above
         * @param landingSigner     as in the record, above
         * @param otherKeks         as in the record, above
         * @param overlap           as in the record, above
         * @param accessSubjectsKek as in the record, above
         * @param restrictionsKek   as in the record, above
         */
        @ConstructorBinding
        public Keys
        {
        }

        /**
         * Keys without a restrictions register.
         *
         * @param recordsKek        as in the record, above
         * @param landedItemsKek    as in the record, above
         * @param signing           as in the record, above
         * @param recipient         as in the record, above
         * @param inbox             as in the record, above
         * @param landingSigner     as in the record, above
         * @param otherKeks         as in the record, above
         * @param overlap           as in the record, above
         * @param accessSubjectsKek as in the record, above
         */
        public Keys(String recordsKek, String landedItemsKek,
                Signing signing, Recipient recipient, InboxKey inbox,
                Signer landingSigner, List<String> otherKeks,
                Overlap overlap, String accessSubjectsKek)
        {
            this(recordsKek, landedItemsKek, signing, recipient, inbox,
                    landingSigner, otherKeks, overlap, accessSubjectsKek,
                    null);
        }

        /**
         * Keys without an access subject register.
         *
         * @param recordsKek     as in the record, above
         * @param landedItemsKek as in the record, above
         * @param signing        as in the record, above
         * @param recipient      as in the record, above
         * @param inbox          as in the record, above
         * @param landingSigner  as in the record, above
         * @param otherKeks      as in the record, above
         * @param overlap        as in the record, above
         */
        public Keys(String recordsKek, String landedItemsKek,
                Signing signing, Recipient recipient, InboxKey inbox,
                Signer landingSigner, List<String> otherKeks,
                Overlap overlap)
        {
            this(recordsKek, landedItemsKek, signing, recipient, inbox,
                    landingSigner, otherKeks, overlap, null, null);
        }

        /**
         * The other KEKs, none if not set.
         *
         * @return them
         */
        public List<String> others()
        {
            return otherKeks == null ? List.of() : List.copyOf(otherKeks);
        }
    }

    /**
     * The splitter's private key for {@code item.landed} messages (design
     * §5.3.6): an encrypted PKCS#8 PEM, EC P-256.
     *
     * @param kid        the key ID the landing node puts in message headers
     * @param pem        the PEM file
     * @param passphrase its passphrase, from the environment
     * @param publicPem  its public half's PEM file, for a stage that sends
     *                   to itself (a reprocess, STAGES.md §15.8.4); null
     *                   if it doesn't
     * @param sha256     the public half's pinned fingerprint, in hex
     */
    public record InboxKey(String kid, Path pem, String passphrase,
            Path publicPem, String sha256)
    {
    }

    /**
     * The keys a stage is moving off (KEYS.md §5): its old inbox key, the
     * stage before's old signing key, or both, which still open messages
     * until {@code until}. The new keys are {@code inbox} and
     * {@code landing-signer}, and everything the stage sends is under
     * them; these only read what was sent before the switch.
     *
     * @param until         when the old keys stop opening messages
     * @param inbox         the old inbox private key; null if the inbox
     *                      key isn't being replaced
     * @param landingSigner the stage before's old signing public key; null
     *                      if that isn't being replaced
     */
    public record Overlap(Instant until, PreviousInbox inbox,
            Signer landingSigner)
    {
    }

    /**
     * An inbox private key being replaced: an encrypted PKCS#8 PEM, EC
     * P-256, as the current one.
     *
     * @param kid        the key ID the sender put in the headers of what
     *                   it sealed to it
     * @param pem        the PEM file
     * @param passphrase its passphrase, from the environment
     */
    public record PreviousInbox(String kid, Path pem, String passphrase)
    {
    }

    /**
     * A signer's public key, which messages must verify against.
     *
     * @param kid the key ID in message headers
     * @param pem the public key's PEM file
     */
    public record Signer(String kid, Path pem)
    {
    }

    /**
     * The ES256 signing key: for {@code local}, an encrypted PKCS#8 PEM; for
     * a KMS, the key's reference (an AWS key ID, ARN or alias, a GCP key
     * version name, an Azure key ID, or a Vault key name).
     *
     * @param kid        the key ID put in message headers
     * @param pem        the PEM file, for {@code local}
     * @param passphrase its passphrase, from the environment
     * @param keyRef     the key's reference, for a KMS
     * @param publicPem  its public half's PEM file, for {@code local}, for a
     *                   stage that verifies its own messages (a reprocess,
     *                   STAGES.md §15.8.4); null if it doesn't. A KMS
     *                   gives its own.
     * @param sha256     the public half's pinned fingerprint, in hex
     * @param retired    the public halves of the signing keys this one
     *                   replaced, each pinned, so that {@code audit-verify}
     *                   still checks the seals they made (KEYS.md §5); null
     *                   or empty for none
     */
    public record Signing(@DefaultValue("connector") String kid, Path pem,
            String passphrase, String keyRef, Path publicPem, String sha256,
            List<Recipient> retired)
    {

        /**
         * The retired signing keys, none if not set.
         *
         * @return them
         */
        public List<Recipient> retiredKeys()
        {
            return retired == null ? List.of() : List.copyOf(retired);
        }
    }

    /**
     * The recipient's public key, pinned by the SHA-256 of its
     * SubjectPublicKeyInfo.
     *
     * @param kid    the key ID put in message headers
     * @param pem    the PEM file
     * @param sha256 the pinned fingerprint, in hex
     */
    public record Recipient(String kid, Path pem, String sha256)
    {
    }

    /**
     * The queue messages are published to (design §10.3).
     *
     * @param type    {@code kafka}, {@code sqs}, {@code pubsub},
     *                {@code servicebus}, {@code eventhubs},
     *                {@code artemis}, {@code rabbitmq}, or {@code camel}
     *                (any endpoint, with no broker-specific headers)
     * @param uri     the full Camel endpoint URI
     * @param artemis the Artemis connection, for {@code artemis}
     */
    public record Queue(String type, String uri,
            @DefaultValue Artemis artemis)
    {
    }

    /**
     * The producer's results queue (design §5.3.8): receipts from the
     * landing node and final results from the splitter, sealed to the
     * producer's own key. An intake has one producer, so both nodes of an
     * intake send to the same queue and key.
     *
     * @param enabled   whether results are sent
     * @param queue     where they go
     * @param recipient the producer's public key, pinned by fingerprint
     */
    public record Results(@DefaultValue("false") boolean enabled,
            @DefaultValue Queue queue, @DefaultValue Recipient recipient)
    {
    }

    /**
     * An Artemis broker connection.
     *
     * @param brokerUrl the broker's URL
     * @param username  the user
     * @param password  the user's password, from the environment
     */
    public record Artemis(String brokerUrl, String username, String password)
    {
    }

    /**
     * OpenTelemetry export (design §12). With no endpoint, nothing is
     * exported, and audit events still go to the log.
     *
     * @param otlp           the collector
     * @param metricInterval how often metrics are exported
     * @param jvmMetrics     whether the JVM's metrics are exported too,
     *                       with an endpoint (design §12.2)
     * @param journal        the durable audit journal (HIPAA.md §3.1)
     * @param pipeline       the pipeline's name, sent as the
     *                       {@code service.namespace} resource attribute
     *                       unless {@code OTEL_RESOURCE_ATTRIBUTES} names
     *                       one (OBSERVABILITY.md §2.2); null sends none
     */
    public record Telemetry(@DefaultValue Otlp otlp,
            @DefaultValue("60s") Duration metricInterval,
            @DefaultValue("true") boolean jvmMetrics,
            @DefaultValue Journal journal,
            String pipeline)
    {

        /**
         * A pipeline's name: one that makes a valid namespace name,
         * {@code sdh-<pipeline>}, a DNS label of at most 63 characters.
         */
        private static final Pattern PIPELINE =
                Pattern.compile("[a-z0-9]([a-z0-9-]{0,57}[a-z0-9])?");

        /**
         * Reads no journal settings as the defaults, and a blank pipeline
         * as none.
         *
         * @throws IllegalArgumentException if the pipeline's name wouldn't
         *                                  make a valid namespace name
         */
        public Telemetry
        {
            journal = journal == null ? Journal.DEFAULT : journal;
            pipeline = pipeline == null || pipeline.isBlank() ? null
                    : pipeline.strip();
            if (pipeline != null && !PIPELINE.matcher(pipeline).matches())
            {
                throw new IllegalArgumentException(
                        "sdh.telemetry.pipeline must be lower-case letters,"
                        + " digits and hyphens, at most 59, starting and"
                        + " ending with a letter or digit");
            }
        }
    }

    /**
     * The durable audit journal (HIPAA.md §3.1, audit controls): every
     * audit event, hash-chained and sealed by the stage's key, in the lease
     * database beside the stage's own tables. On by default; the HIPAA
     * compliance profile refuses to start with it off.
     *
     * @param enabled      whether events are journaled
     * @param capacity     the most events waiting to be written before the
     *                     stage waits for the journal
     * @param batchSize    the most entries written in one transaction
     * @param sealInterval how often the chain's head is sealed
     * @param linger       how long a batch waits for more events before it
     *                     is written (docs/PERFORMANCE.md §13); 0 writes
     *                     what is waiting at once
     * @param archive      the copy outside the database (DESIGN.md §12.3,
     *                     revision (jc)); off if none
     */
    public record Journal(@DefaultValue("true") boolean enabled,
            @DefaultValue("50000") int capacity,
            @DefaultValue("500") int batchSize,
            @DefaultValue("60s") Duration sealInterval,
            @DefaultValue("0s") Duration linger,
            Archive archive)
    {

        /**
         * The defaults: on, 50,000 events, batches of 500, each minute, no
         * linger, no archive.
         */
        public static final Journal DEFAULT = new Journal(true, 50_000, 500,
                Duration.ofSeconds(60), Duration.ZERO, Archive.NONE);

        /**
         * Puts in the archive's defaults if it isn't set.
         */
        public Journal
        {
            archive = archive == null ? Archive.NONE : archive;
        }
    }

    /**
     * The audit journal's archive (DESIGN.md §12.3, revision (jc)): an
     * object store the buyer chooses from those the stages support, where
     * every journal entry is copied and kept unchangeable by the store's
     * own lock. The HIPAA profile requires one.
     *
     * @param location       where, such as {@code s3://audit-bucket/sdh};
     *                       null or blank for none
     * @param interval       how often new entries are copied
     * @param segmentEntries the most entries in one object
     * @param properties     the store's file IO settings, as a catalog's
     *                       ({@code io-impl}, {@code client.region},
     *                       {@code s3.endpoint}, ...); the location's
     *                       scheme chooses the IO if {@code io-impl} isn't
     *                       set
     */
    public record Archive(String location,
            @DefaultValue("60s") Duration interval,
            @DefaultValue("20000") int segmentEntries,
            Map<String, String> properties)
    {

        /** No archive. */
        public static final Archive NONE = new Archive(null,
                Duration.ofSeconds(60), 20_000, Map.of());

        /**
         * Copies the properties.
         */
        public Archive
        {
            interval = interval == null ? Duration.ofSeconds(60) : interval;
            segmentEntries = segmentEntries < 1 ? 20_000 : segmentEntries;
            properties = properties == null ? Map.of()
                    : Map.copyOf(properties);
        }

        /**
         * Whether one is set.
         *
         * @return whether it has a location
         */
        public boolean enabled()
        {
            return location != null && !location.isBlank();
        }
    }

    /**
     * An OTLP/HTTP collector.
     *
     * @param endpoint its base URL, such as
     *                 {@code https://otel-collector:4318};
     *                 {@code /v1/traces}, {@code /v1/metrics} and
     *                 {@code /v1/logs} are appended
     * @param headers  extra request headers, such as an authorization
     *                 token from the environment
     * @param timeout  how long an export may take
     * @param trustedCas a PEM file of the CAs the collector's certificate
     *                 is checked against; null for the JVM's default
     */
    public record Otlp(String endpoint, Map<String, String> headers,
            @DefaultValue("10s") Duration timeout, Path trustedCas)
    {
    }

    /**
     * How transient failures are retried.
     *
     * @param maxAttempts    how many attempts in all
     * @param initialBackoff the wait after the first failure
     * @param maxBackoff     the longest wait
     */
    public record Retry(@DefaultValue("8") int maxAttempts,
            @DefaultValue("200ms") Duration initialBackoff,
            @DefaultValue("30s") Duration maxBackoff)
    {
    }

    /**
     * Compaction of small files (design §8.4).
     *
     * @param enabled           whether it runs
     * @param smallFileFraction files smaller than this fraction of the
     *                          target size are compacted
     * @param minInputFiles     the fewest files worth compacting together
     * @param maxBytesPerRun    the most bytes rewritten in one run
     */
    public record Compaction(@DefaultValue("true") boolean enabled,
            @DefaultValue("0.75") double smallFileFraction,
            @DefaultValue("5") int minInputFiles,
            @DefaultValue("8GB") DataSize maxBytesPerRun)
    {
    }

    /**
     * Removal of files no snapshot refers to (design §8.4).
     *
     * @param enabled  whether it runs
     * @param interval how often
     * @param minAge   never delete an unreferenced file younger than this
     *                 (at least 1 hour)
     */
    public record Orphans(@DefaultValue("true") boolean enabled,
            @DefaultValue("24h") Duration interval,
            @DefaultValue("3d") Duration minAge)
    {
    }

    /**
     * How long the files compaction replaced stay in storage after the
     * snapshots naming them expire (DESIGN.md (hk)), so a stage that was
     * down reads each waiting record at its position, not by a scan.
     *
     * @param hold    the least a file is held; where no stage follows
     *                (gold) or the stage after's registry isn't named, the
     *                whole hold. Raise it to the longest a gold reader, or
     *                a split stage reading bronze, may be down.
     * @param maxHold the most: the queue's retention, after which no
     *                message names the file
     */
    public record Replaced(@DefaultValue("24h") Duration hold,
            @DefaultValue("30d") Duration maxHold)
    {
    }

    /**
     * The bounds an operator may set a stage's retention within, through
     * the control API (CONTROL-API-DESIGN.md §11), so a mistake can't
     * remove what a law or a contract says to keep, or keep what it says
     * to remove. The setting's retention is the starting value.
     *
     * @param minimum the shortest retention allowed; unset for the stage's
     *                own floor
     * @param maximum the longest allowed; unset to allow keeping rows
     *                forever
     */
    public record RetentionBounds(Duration minimum, Duration maximum)
    {

        /**
         * Checks the bounds.
         *
         * @param minimum the shortest allowed
         * @param maximum the longest allowed
         * @throws IllegalArgumentException if the minimum is longer than
         *                                  the maximum
         */
        public RetentionBounds
        {
            if (minimum != null && maximum != null
                    && minimum.compareTo(maximum) > 0)
            {
                throw new IllegalArgumentException(
                        "sdh.maintenance.retention-bounds.minimum is longer"
                                + " than its maximum");
            }
        }
    }
}
