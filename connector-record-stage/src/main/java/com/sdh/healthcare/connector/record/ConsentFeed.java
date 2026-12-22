/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.sdh.healthcare.connector.core.crypto.DetachedSignature;
import com.sdh.healthcare.connector.core.restrictions.ConsentFeedLedger;
import com.sdh.healthcare.connector.core.restrictions.ConsentProfile;
import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.PublicKey;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The custodian's signed consent feed, read by the transform stage into
 * the lockbox's register (LOCKBOX.md §6.2, L2, LB6), as one of its duties.
 * Each run lists the feed's location for {@code <name>.json} files, FHIR
 * R4 Bundles of Consents, each with a detached signature beside it,
 * {@code <name>.json.sig}, made by a key the stage trusts
 * ({@link DetachedSignature}). A file is taken once, by its SHA-256: kept,
 * sealed, in the {@linkplain ConsentFeedLedger ledger} before any of it is
 * taken; then each Consent is checked against the profile and taken into
 * the register as from the feed, a new version's first pass run at once. A
 * Consent the profile refuses is counted by its reason, never quoted, and
 * the rest taken. A file with no signature after the settle time, with one
 * no trusted key makes, too large, or not a Bundle is refused, noted, and
 * left where it is.
 *
 * <p>A Bundle of type {@code searchset} is a full set: the feed's
 * restrictions in force that it leaves out are reported, never withdrawn
 * (decided 2026-12-22); a withdrawal is an {@code inactive} Consent, or an
 * operator's. Any other type is a set of changes.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ConsentFeed
{

    /** The log. */
    private static final Logger LOG =
            LoggerFactory.getLogger(ConsentFeed.class);

    /** A feed file's ending. */
    static final String JSON = ".json";

    /** Its signature's ending, after the file's name. */
    static final String SIG = ".sig";

    /** The Bundle type that is a full set. */
    static final String FULL_SET = "searchset";

    /** The most restrictions an absence report names. */
    static final int MOST_NAMED = 100;

    /** The most files one run takes. */
    static final int FILES_A_RUN = 20;

    /**
     * Every outcome of reading a file, as {@code sdh.consent_feed.files}
     * counts it: taken, or why it was refused.
     */
    public static final List<String> OUTCOMES = List.of(
            ConsentFeedLedger.TAKEN, "unsigned", "bad_signature",
            "too_large", "not_a_bundle");

    /** Reads a Consent. */
    private static final ObjectMapper MAPPER = JsonMapper.builder().build();

    /** The feed's store. */
    private final FileIO io;

    /** Where its files are. */
    private final String location;

    /** The keys that may sign it. */
    private final List<PublicKey> signers;

    /** What the register records its restrictions as received by. */
    private final String name;

    /** How long a file waits for its signature. */
    private final Duration settle;

    /** Whether a file taken is deleted from the location. */
    private final boolean delete;

    /** The register. */
    private final RestrictionRegister register;

    /** The files read. */
    private final ConsentFeedLedger ledger;

    /** Runs a new version's first pass; null for none. */
    private final RestrictionPasses passes;

    /** The time. */
    private final Clock clock;

    /**
     * Names the feed.
     *
     * @param io       its store
     * @param location where its files are
     * @param signers  the keys that may sign it
     * @param name     what the register records it as
     * @param settle   how long a file waits for its signature
     * @param delete   whether a file taken is deleted from the location
     * @param register the register
     * @param ledger   the files read
     * @param passes   runs a new version's first pass; null for none
     * @param clock    the time
     */
    public ConsentFeed(FileIO io, String location, List<PublicKey> signers,
            String name, Duration settle, boolean delete,
            RestrictionRegister register, ConsentFeedLedger ledger,
            RestrictionPasses passes, Clock clock)
    {
        if (!(io instanceof SupportsPrefixOperations))
        {
            throw new IllegalArgumentException("sdh.stage.consent-feed's"
                    + " store can't be listed: set an io-impl that lists");
        }
        this.io = io;
        this.location = location.endsWith("/") ? location : location + "/";
        this.signers = List.copyOf(signers);
        this.name = name;
        this.settle = settle;
        this.delete = delete;
        this.register = register;
        this.ledger = ledger;
        this.passes = passes;
        this.clock = clock;
    }

    /**
     * Runs, as a duty: a run that fails is logged by class and tried again
     * at the next interval.
     *
     * @throws InterruptedException if interrupted
     */
    public void runAsDuty() throws InterruptedException
    {
        try
        {
            run();
        }
        catch (InterruptedException interrupted)
        {
            throw interrupted;
        }
        catch (Exception failed)
        {
            LOG.warn("consent_feed.failed error={}",
                    failed.getClass().getName());
        }
    }

    /**
     * Reads the feed once: each file not yet read, oldest first, up to
     * {@value #FILES_A_RUN}.
     *
     * @return the files taken or refused this run
     * @throws Exception if the store, the register or gold can't be read
     */
    public int run() throws Exception
    {
        Map<String, FileInfo> listed = new HashMap<>();
        for (FileInfo file : ((SupportsPrefixOperations) io)
                .listPrefix(location))
        {
            listed.put(file.location(), file);
        }
        List<FileInfo> feeds = new ArrayList<>();
        for (FileInfo file : listed.values())
        {
            if (file.location().endsWith(JSON))
            {
                feeds.add(file);
            }
        }
        feeds.sort((a, b) -> Long.compare(a.createdAtMillis(),
                b.createdAtMillis()));
        int done = 0;
        for (FileInfo file : feeds)
        {
            if (done == FILES_A_RUN)
            {
                break;
            }
            if (read(file, listed.get(file.location() + SIG)))
            {
                done++;
            }
        }
        return done;
    }

    /**
     * Reads one file, if it is ready and not yet read.
     *
     * @param file      the file
     * @param signature its signature; null if there is none yet
     * @return whether it was taken or refused now
     * @throws Exception if the store, the register or gold can't be read
     */
    private boolean read(FileInfo file, FileInfo signature) throws Exception
    {
        String object = file.location().substring(location.length());
        if (signature == null && Instant.ofEpochMilli(file.createdAtMillis())
                .plus(settle).isAfter(clock.instant()))
        {
            return false;
        }
        if (file.size() > ConsentFeedLedger.MAX_BYTES)
        {
            // Not read: known by where it is, its size and when it came.
            return refuse(object, "too_large:" + file.location() + ":"
                    + file.size() + ":" + file.createdAtMillis(),
                    file.size(), "too_large");
        }
        byte[] bytes = bytes(file.location(), file.size());
        String digest = digest(bytes);
        Optional<ConsentFeedLedger.Kept> known = ledger.find(digest);
        if (known.isPresent())
        {
            ConsentFeedLedger.Kept kept = known.get();
            if (ConsentFeedLedger.TAKING.equals(kept.state()))
            {
                // Kept, then stopped part way: finished from the copy,
                // what was taken already left unchanged.
                take(kept.id(), object, kept.signer(), bundle(
                        ledger.copy(kept.id()).orElseThrow()));
            }
            else if (delete && ConsentFeedLedger.TAKEN.equals(
                    kept.state()))
            {
                remove(file, signature);
            }
            return false;
        }
        // Refused for its signature, a file is known by that too, so that
        // the signature sent late, or sent again, is tried.
        if (signature == null)
        {
            return refuse(object, "unsigned:" + digest, bytes.length,
                    "unsigned");
        }
        byte[] sent = signature.size() > DetachedSignature.MOST_BYTES
                ? new byte[0] : bytes(signature.location(),
                        signature.size());
        Optional<PublicKey> signer = DetachedSignature.decode(sent)
                .flatMap(sig -> DetachedSignature.signer(bytes, sig,
                        signers));
        if (signer.isEmpty())
        {
            return refuse(object, "bad_signature:" + digest + ":"
                    + digest(sent), bytes.length, "bad_signature");
        }
        Bundle bundle;
        try
        {
            bundle = bundle(bytes);
        }
        catch (IOException | IllegalArgumentException notBundle)
        {
            return refuse(object, digest, bytes.length, "not_a_bundle");
        }
        String fingerprint = DetachedSignature.fingerprint(signer.get());
        UUID id = ledger.keep(object, digest, bytes, fingerprint,
                bundle.fullSet());
        take(id, object, fingerprint, bundle);
        if (delete)
        {
            remove(file, signature);
        }
        return true;
    }

    /**
     * Takes a kept file's Consents into the register, and reports, for a
     * full set, the feed's restrictions it leaves out.
     *
     * @param id          its ID in the ledger
     * @param object      its name
     * @param fingerprint the key that signed it
     * @param bundle      its Consents
     * @throws Exception if the register, the patient index or gold can't
     *                   be read
     */
    private void take(UUID id, String object, String fingerprint,
            Bundle bundle) throws Exception
    {
        int changed = 0;
        Set<String> refusals = new TreeSet<>();
        int refused = 0;
        Set<String> sent = new LinkedHashSet<>();
        for (byte[] consent : bundle.consents())
        {
            ConsentProfile.Outcome read = ConsentProfile.read(consent);
            if (!read.taken())
            {
                refused++;
                refusals.add(read.refusal().code());
                Telemetry.get().restrictionReceived("refused");
                continue;
            }
            if (!read.restriction().withdrawn()
                    && register.basisRefused(read.restriction()))
            {
                refused++;
                refusals.add("basis-jurisdiction");
                Telemetry.get().restrictionReceived("refused");
                continue;
            }
            sent.add(read.restriction().id());
            RestrictionRegister.Received received = register.receive(
                    read.restriction(), "feed", name);
            Telemetry.get().restrictionReceived(received.change().name()
                    .toLowerCase(Locale.ROOT));
            if (received.change() == RestrictionRegister.Change.UNCHANGED)
            {
                continue;
            }
            changed++;
            String version = read.restriction().id() + "/"
                    + received.version();
            Telemetry.get().audit("restriction.received", Fields.of(
                    Attr.RESTRICTIONS, version).with(Attr.OUTCOME,
                            received.change().name().toLowerCase(
                                    Locale.ROOT))
                    .with(Attr.INTAKE, name));
            if (passes != null && received.change()
                    == RestrictionRegister.Change.NEW_VERSION
                    && !read.restriction().withdrawn())
            {
                passes.firstPass(read.restriction().id());
            }
        }
        List<String> absent = new ArrayList<>();
        if (bundle.fullSet())
        {
            for (String held : register.fromFeed())
            {
                if (!sent.contains(held))
                {
                    absent.add(held);
                }
            }
        }
        ledger.taken(id, bundle.consents().size(), changed, refused,
                absent.size());
        Fields fields = Fields.of(Attr.FEED_ID, id)
                .with(Attr.INTAKE, name).with(Attr.OBJECTS, object)
                .with(Attr.SIGNER, fingerprint)
                .with(Attr.COUNT, bundle.consents().size())
                .with(Attr.CHANGED_COUNT, changed)
                .with(Attr.REFUSED_COUNT, refused)
                .with(Attr.OUTCOME, bundle.fullSet() ? "full_set"
                        : "changes");
        if (!refusals.isEmpty())
        {
            fields = fields.with(Attr.ERROR_CODE, String.join(",",
                    refusals));
        }
        if (bundle.fullSet())
        {
            fields = fields.with(Attr.ABSENT_COUNT, absent.size());
        }
        Telemetry.get().consentFeedFile(ConsentFeedLedger.TAKEN);
        if (refused > 0 || !absent.isEmpty())
        {
            Telemetry.get().auditWarn("consent_feed.taken", fields);
        }
        else
        {
            Telemetry.get().audit("consent_feed.taken", fields);
        }
        if (!absent.isEmpty())
        {
            // Reported, never withdrawn: a short or faulty export must not
            // lift a person's restriction without anyone deciding to.
            Telemetry.get().auditWarn("consent_feed.absent", Fields.of(
                    Attr.FEED_ID, id).with(Attr.ABSENT_COUNT, absent.size())
                    .with(Attr.RESTRICTIONS, String.join(",",
                            absent.subList(0, Math.min(MOST_NAMED,
                                    absent.size())))));
        }
    }

    /**
     * Notes a file refused, and tells it once.
     *
     * @param object  its name
     * @param digest  its SHA-256, or a stand-in for one not read
     * @param length  its length
     * @param refusal why
     * @return true: it was dealt with
     */
    private boolean refuse(String object, String digest, long length,
            String refusal)
    {
        if (ledger.find(digest).isPresent())
        {
            return false;
        }
        UUID id = ledger.refuse(object, digest, length, refusal);
        Telemetry.get().consentFeedFile(refusal);
        Telemetry.get().auditWarn("consent_feed.refused", Fields.of(
                Attr.FEED_ID, id).with(Attr.INTAKE, name)
                .with(Attr.OBJECTS, object).with(Attr.OUTCOME, refusal));
        return true;
    }

    /**
     * Deletes a file taken and its signature from the location.
     *
     * @param file      the file
     * @param signature its signature; null if none
     */
    private void remove(FileInfo file, FileInfo signature)
    {
        io.deleteFile(file.location());
        if (signature != null)
        {
            io.deleteFile(signature.location());
        }
    }

    /**
     * Reads an object whole.
     *
     * @param path   where
     * @param length its length
     * @return its bytes
     * @throws IOException if it can't be read
     */
    private byte[] bytes(String path, long length) throws IOException
    {
        try (InputStream in = io.newInputFile(path, length).newStream())
        {
            return in.readNBytes(ConsentFeedLedger.MAX_BYTES + 1);
        }
    }

    /**
     * A file's SHA-256.
     *
     * @param bytes its bytes
     * @return hex
     */
    static String digest(byte[] bytes)
    {
        try
        {
            return HexFormat.of().formatHex(MessageDigest
                    .getInstance("SHA-256").digest(bytes));
        }
        catch (NoSuchAlgorithmException missing)
        {
            throw new IllegalStateException("No SHA-256", missing);
        }
    }

    /**
     * A feed file's Consents, read entry by entry.
     *
     * @param fullSet  whether it is a full set
     * @param consents each entry's resource, as JSON
     */
    record Bundle(boolean fullSet, List<byte[]> consents)
    {
    }

    /**
     * Reads a feed file as a Bundle, an entry at a time.
     *
     * @param bytes the file
     * @return its type and its entries' resources
     * @throws IOException              if it isn't JSON
     * @throws IllegalArgumentException if it isn't a Bundle
     */
    static Bundle bundle(byte[] bytes) throws IOException
    {
        String type = null;
        String resourceType = null;
        List<byte[]> consents = new ArrayList<>();
        try (JsonParser parser = MAPPER.createParser(bytes))
        {
            if (parser.nextToken() != JsonToken.START_OBJECT)
            {
                throw new IllegalArgumentException("Not a JSON object");
            }
            while (parser.nextToken() == JsonToken.FIELD_NAME)
            {
                String field = parser.currentName();
                JsonToken value = parser.nextToken();
                if ("resourceType".equals(field)
                        && value == JsonToken.VALUE_STRING)
                {
                    resourceType = parser.getText();
                }
                else if ("type".equals(field)
                        && value == JsonToken.VALUE_STRING)
                {
                    type = parser.getText();
                }
                else if ("entry".equals(field)
                        && value == JsonToken.START_ARRAY)
                {
                    while (parser.nextToken() == JsonToken.START_OBJECT)
                    {
                        JsonNode entry = MAPPER.readTree(parser);
                        consents.add(MAPPER.writeValueAsBytes(
                                entry.path("resource")));
                    }
                }
                else
                {
                    parser.skipChildren();
                }
            }
        }
        if (!"Bundle".equals(resourceType))
        {
            throw new IllegalArgumentException("Not a Bundle");
        }
        return new Bundle(FULL_SET.equals(type), consents);
    }
}
