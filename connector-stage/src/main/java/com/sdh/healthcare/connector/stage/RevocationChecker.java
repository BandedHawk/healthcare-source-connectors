/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Expiries;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.PublicKey;
import java.security.cert.CRLException;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509CRL;
import java.security.cert.X509CRLEntry;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.security.auth.x500.X500Principal;
import org.bouncycastle.asn1.ASN1Primitive;
import org.bouncycastle.asn1.DEROctetString;
import org.bouncycastle.asn1.x509.AccessDescription;
import org.bouncycastle.asn1.x509.AuthorityInformationAccess;
import org.bouncycastle.asn1.x509.CRLDistPoint;
import org.bouncycastle.asn1.x509.DistributionPoint;
import org.bouncycastle.asn1.x509.DistributionPointName;
import org.bouncycastle.asn1.x509.ExtendedKeyUsage;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.asn1.x509.KeyPurposeId;
import org.bouncycastle.cert.X509CertificateHolder;
import org.bouncycastle.cert.jcajce.JcaX509CertificateHolder;
import org.bouncycastle.cert.ocsp.BasicOCSPResp;
import org.bouncycastle.cert.ocsp.CertificateID;
import org.bouncycastle.cert.ocsp.CertificateStatus;
import org.bouncycastle.cert.ocsp.OCSPException;
import org.bouncycastle.cert.ocsp.OCSPReq;
import org.bouncycastle.cert.ocsp.OCSPReqBuilder;
import org.bouncycastle.cert.ocsp.OCSPResp;
import org.bouncycastle.cert.ocsp.RevokedStatus;
import org.bouncycastle.cert.ocsp.SingleResp;
import org.bouncycastle.operator.OperatorCreationException;
import org.bouncycastle.operator.jcajce.JcaContentVerifierProviderBuilder;
import org.bouncycastle.operator.jcajce.JcaDigestCalculatorProviderBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Whether a client certificate is revoked (DESIGN.md (jm)), asked by
 * {@link RevokingTrustManager} of each certificate of a client's chain
 * but the trust anchor. Its issuer's revocation list is looked at first:
 * from the file the operator keeps ({@code crl}), from the addresses set
 * ({@code crl-urls}), or, with {@code crl-fetch}, from the distribution
 * points the certificate names; a list is used while it is current (before
 * its next update) and verifies with the issuer's key. The addresses known
 * are fetched again every {@code crl-refresh}, and a list that can't be
 * fetched is kept until it is no longer current. Without a current list,
 * and with {@code ocsp}, the issuer's OCSP responder is asked (the one
 * {@code ocsp-responder} names, or else the one the certificate names);
 * its answer must be signed by the issuer, or by a responder certificate
 * the issuer gave the OCSP signing purpose, and is cached until its next
 * update, at most {@code ocsp-cache-max}, or 5 minutes for one without a
 * next update.
 * <p>
 * A status that can't be had either way is {@link Result#UNAVAILABLE}:
 * the trust manager refuses the certificate (fail closed) unless {@code
 * soft-fail} is set, which the hipaa profile allows only as a named
 * waiver. Each check is counted ({@code sdh.tls.revocation_checks}); a
 * revoked certificate and a status unavailable are audited, once a minute
 * at most for each listener and result, with how many in between. Nothing
 * of a certificate's subject is logged.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RevocationChecker implements AutoCloseable
{

    /** Where fetches and their failures are logged. */
    private static final Logger LOG =
            LoggerFactory.getLogger(RevocationChecker.class);

    /** How far a list's or answer's time may run ahead of ours. */
    private static final Duration SKEW = Duration.ofMinutes(5);

    /** How long an OCSP answer without a next update is cached. */
    private static final Duration NO_NEXT_UPDATE = Duration.ofMinutes(5);

    /** How long after a failed fetch an address is tried again. */
    private static final Duration RETRY = Duration.ofMinutes(1);

    /** The most bytes of a list or answer read. */
    private static final int MAX_BYTES = 32 << 20;

    /** How often each listener's audit events may be written. */
    private static final Duration AUDIT_EVERY = Duration.ofMinutes(1);

    /** The OCSP signing purpose. */
    private static final KeyPurposeId OCSP_SIGNING =
            KeyPurposeId.id_kp_OCSPSigning;

    /**
     * How client certificates are checked for revocation.
     *
     * @param crl          the revocation lists' file, PEM or DER, one for
     *                     each CA, looked at every {@code crlReload}; null
     *                     for none
     * @param crlReload    how often the file is looked at
     * @param crlUrls      addresses of lists, fetched every {@code
     *                     crlRefresh}
     * @param crlFetch     whether the distribution points a certificate
     *                     names are fetched too
     * @param crlRefresh   how often known addresses are fetched again
     * @param ocsp         whether the issuer's OCSP responder is asked,
     *                     without a current list
     * @param ocspResponder the responder asked for every issuer; null for
     *                     the one each certificate names
     * @param ocspCacheMax the longest an OCSP answer is cached
     * @param timeout      how long a fetch or OCSP request may take
     * @param softFail     whether a certificate whose status can't be had
     *                     is let in, logged and audited: the hipaa
     *                     profile's {@code revocation-soft-fail} waiver
     */
    public record Settings(Path crl, Duration crlReload, List<URI> crlUrls,
            boolean crlFetch, Duration crlRefresh, boolean ocsp,
            URI ocspResponder, Duration ocspCacheMax, Duration timeout,
            boolean softFail)
    {

        /**
         * Checks the values.
         *
         * @throws IllegalArgumentException if a time isn't positive or an
         *                                  address isn't HTTP
         */
        public Settings
        {
            crlUrls = crlUrls == null ? List.of() : List.copyOf(crlUrls);
            for (Duration each : List.of(crlReload, crlRefresh, ocspCacheMax,
                    timeout))
            {
                if (each == null || !each.isPositive())
                {
                    throw new IllegalArgumentException(
                            "Revocation times must be positive");
                }
            }
            for (URI each : crlUrls)
            {
                http(each);
            }
            if (ocspResponder != null)
            {
                http(ocspResponder);
            }
        }

        /**
         * Settings that check nothing.
         *
         * @return them
         */
        public static Settings none()
        {
            return new Settings(null, Duration.ofMinutes(1), List.of(),
                    false, Duration.ofHours(1), false, null,
                    Duration.ofHours(24), Duration.ofSeconds(5), false);
        }

        /**
         * Whether any check is on.
         *
         * @return true if a list or OCSP is checked
         */
        public boolean checks()
        {
            return crl != null || !crlUrls.isEmpty() || crlFetch || ocsp;
        }

        /**
         * Refuses an address that isn't plain HTTP or HTTPS.
         *
         * @param uri the address
         */
        private static void http(URI uri)
        {
            if (uri.getScheme() == null
                    || !List.of("http", "https").contains(
                            uri.getScheme().toLowerCase()))
            {
                throw new IllegalArgumentException(
                        "A revocation address must be http or https");
            }
        }
    }

    /** What a check found. */
    public enum Result
    {
        /** Not revoked. */
        GOOD,

        /** Revoked. */
        REVOKED,

        /** No status could be had. */
        UNAVAILABLE
    }

    /**
     * A check's result and where it came from.
     *
     * @param result the result
     * @param source {@code crl}, {@code ocsp}, {@code ocsp_cache} or
     *               {@code none}
     */
    public record Status(Result result, String source)
    {
    }

    /**
     * An OCSP answer, cached.
     *
     * @param result  what it said
     * @param expires when it is asked again
     */
    private record Answer(Result result, Instant expires)
    {
    }

    /**
     * A list fetched from an address, or the failure to fetch it.
     *
     * @param crls      the lists it held; empty until one is fetched
     * @param fetchedAt when it was last fetched, or tried
     * @param failed    whether that try failed
     */
    private record Fetched(List<X509CRL> crls, Instant fetchedAt,
            boolean failed)
    {
    }

    /** The listener's name, in metrics, logs and audit events. */
    private final String listener;

    /** The settings. */
    private final Settings settings;

    /** The time. */
    private final Clock clock;

    /** Fetches lists and asks responders. */
    private final HttpClient http;

    /** The file's lists, and its digest, read last. */
    private volatile List<X509CRL> fileCrls = List.of();

    /** The SHA-256 of the file's contents in force. */
    private volatile byte[] fileDigest = new byte[0];

    /** When the file was last looked at. */
    private volatile Instant fileLookedAt = Instant.MIN;

    /** The lists fetched, by address. */
    private final Map<URI, Fetched> fetched = new ConcurrentHashMap<>();

    /** The lists verified with their issuer's key. */
    private final Map<X509CRL, PublicKey> verified =
            new ConcurrentHashMap<>();

    /** OCSP answers, by issuer key hash and serial number. */
    private final Map<String, Answer> answers = new ConcurrentHashMap<>();

    /** When each result was last audited, by result. */
    private final Map<Result, Instant> audited = new ConcurrentHashMap<>();

    /** How many of each result went unaudited since. */
    private final Map<Result, Integer> unaudited =
            new ConcurrentHashMap<>();

    /**
     * Creates it, reading the lists' file if set.
     *
     * @param listener the listener's name, such as {@code control}
     * @param settings the settings
     * @param clock    the time
     */
    public RevocationChecker(String listener, Settings settings, Clock clock)
    {
        this.listener = listener;
        this.settings = settings;
        this.clock = clock;
        Telemetry.get().revocationCountersAtZero(listener);
        Expiries.watch(Expiries.REVOCATION_LIST, listener, this::listsLapse);
        this.http = HttpClient.newBuilder()
                .connectTimeout(settings.timeout())
                .followRedirects(HttpClient.Redirect.NEVER).build();
        if (settings.crl() != null)
        {
            // A file without a list is refused by the settings' checks;
            // here it is logged, and no list is in force.
            reloadFile();
        }
    }

    /**
     * The listener's name.
     *
     * @return it
     */
    public String listener()
    {
        return listener;
    }

    /**
     * The settings.
     *
     * @return them
     */
    public Settings settings()
    {
        return settings;
    }

    /**
     * Whether a certificate is revoked, by its issuer's list or responder.
     *
     * @param certificate the certificate
     * @param issuer      its issuer's certificate
     * @return what was found
     */
    public Status check(X509Certificate certificate, X509Certificate issuer)
    {
        Instant now = clock.instant();
        lookAtFile(now);
        Status status = byList(certificate, issuer, now);
        if (status == null && settings.ocsp())
        {
            status = byResponder(certificate, issuer, now);
        }
        if (status == null)
        {
            status = new Status(Result.UNAVAILABLE, "none");
        }
        record(status);
        return status;
    }

    /**
     * Fetches again every address known whose lists are due: those set,
     * and those certificates named, every {@code crl-refresh}; after a
     * failure, a minute later. Run on a schedule by the trust manager.
     */
    public void refresh()
    {
        Instant now = clock.instant();
        Set<URI> due = new LinkedHashSet<>(settings.crlUrls());
        due.addAll(fetched.keySet());
        for (URI each : due)
        {
            Fetched last = fetched.get(each);
            if (last == null || !now.isBefore(last.fetchedAt().plus(
                    last.failed() ? RETRY : settings.crlRefresh())))
            {
                fetch(each, now);
            }
        }
        lookAtFile(now);
        // Answers past their time are dropped.
        answers.values().removeIf(answer -> !now.isBefore(answer.expires()));
    }

    /**
     * The status by the issuer's current list, fetching one if allowed and
     * none is held.
     *
     * @param certificate the certificate
     * @param issuer      its issuer's certificate
     * @param now         the time
     * @return the status; null without a current list
     */
    private Status byList(X509Certificate certificate,
            X509Certificate issuer, Instant now)
    {
        X509CRL list = current(issuer, now);
        if (list == null && settings.crlFetch())
        {
            for (URI each : distributionPoints(certificate))
            {
                Fetched last = fetched.get(each);
                // Once known, an address is fetched on the schedule too.
                if (last == null || last.failed() && !now.isBefore(
                        last.fetchedAt().plus(RETRY)))
                {
                    fetch(each, now);
                }
            }
            list = current(issuer, now);
        }
        if (list == null)
        {
            return null;
        }
        X509CRLEntry entry = list.getRevokedCertificate(certificate);
        return new Status(entry == null ? Result.GOOD : Result.REVOKED,
                "crl");
    }

    /**
     * The newest list of the issuer's that is current and verifies with
     * its key.
     *
     * @param issuer the issuer's certificate
     * @param now    the time
     * @return the list; null if none
     */
    private X509CRL current(X509Certificate issuer, Instant now)
    {
        X500Principal name = issuer.getSubjectX500Principal();
        X509CRL newest = null;
        List<X509CRL> lists = new ArrayList<>(fileCrls);
        fetched.values().forEach(each -> lists.addAll(each.crls()));
        for (X509CRL list : lists)
        {
            if (!list.getIssuerX500Principal().equals(name)
                    || list.getNextUpdate() == null
                    || !list.getNextUpdate().toInstant().isAfter(now)
                    || list.getThisUpdate().toInstant().isAfter(
                            now.plus(SKEW))
                    || !verifies(list, issuer.getPublicKey()))
            {
                continue;
            }
            if (newest == null
                    || list.getThisUpdate().after(newest.getThisUpdate()))
            {
                newest = list;
            }
        }
        return newest;
    }

    /**
     * When the first of the CAs has no list in force any more, unless a
     * newer one is had: the first of their newest lists' next updates.
     *
     * @return the time; null while no list is held
     */
    Instant listsLapse()
    {
        Map<X500Principal, Instant> newest = new HashMap<>();
        List<X509CRL> lists = new ArrayList<>(fileCrls);
        fetched.values().forEach(each -> lists.addAll(each.crls()));
        for (X509CRL list : lists)
        {
            if (list.getNextUpdate() != null)
            {
                newest.merge(list.getIssuerX500Principal(),
                        list.getNextUpdate().toInstant(),
                        (one, other) -> one.isAfter(other) ? one : other);
            }
        }
        return newest.values().stream().min(Instant::compareTo).orElse(null);
    }

    /**
     * Whether a list verifies with a key, remembered once it has.
     *
     * @param list the list
     * @param key  the issuer's key
     * @return true if it does
     */
    private boolean verifies(X509CRL list, PublicKey key)
    {
        if (key.equals(verified.get(list)))
        {
            return true;
        }
        try
        {
            list.verify(key);
            verified.put(list, key);
            return true;
        }
        catch (Exception | Error wrong)
        {
            return false;
        }
    }

    /**
     * Fetches an address's lists, keeping the last that were fetched if
     * it fails.
     *
     * @param uri the address
     * @param now the time
     */
    private void fetch(URI uri, Instant now)
    {
        Fetched last = fetched.get(uri);
        try
        {
            HttpResponse<byte[]> response = http.send(
                    HttpRequest.newBuilder(uri).timeout(settings.timeout())
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofByteArray());
            if (response.statusCode() != 200
                    || response.body().length > MAX_BYTES)
            {
                throw new IOException("HTTP " + response.statusCode());
            }
            List<X509CRL> crls = parse(response.body());
            if (crls.isEmpty())
            {
                throw new CRLException("No list");
            }
            fetched.put(uri, new Fetched(crls, now, false));
            Telemetry.get().crlFetched(listener, "ok");
            LOG.info("{}.crl_fetched lists={}", listener, crls.size());
        }
        catch (InterruptedException interrupted)
        {
            Thread.currentThread().interrupt();
        }
        catch (IOException | CRLException | RuntimeException failure)
        {
            fetched.put(uri, new Fetched(
                    last == null ? List.of() : last.crls(), now, true));
            Telemetry.get().crlFetched(listener, "failed");
            // The class alone: a message could name the address's host.
            LOG.warn("{}.crl_fetch_failed error={}", listener,
                    failure.getClass().getSimpleName());
        }
    }

    /**
     * Looks at the file if it is set and due.
     *
     * @param now the time
     */
    private void lookAtFile(Instant now)
    {
        if (settings.crl() != null && !now.isBefore(
                fileLookedAt.plus(settings.crlReload())))
        {
            fileLookedAt = now;
            reloadFile();
        }
    }

    /**
     * Reads the file if its contents changed and hold a list; a file that
     * can't be read or holds none is logged, and the lists in force kept.
     *
     * @return true if the lists in force came from the file
     */
    private synchronized boolean reloadFile()
    {
        try
        {
            byte[] contents = Files.readAllBytes(settings.crl());
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(contents);
            if (Arrays.equals(digest, fileDigest))
            {
                return true;
            }
            List<X509CRL> crls = parse(contents);
            if (crls.isEmpty())
            {
                LOG.warn("{}.crl_unreadable", listener);
                return !fileCrls.isEmpty();
            }
            fileCrls = crls;
            fileDigest = digest;
            LOG.info("{}.crl_reloaded", listener);
            return true;
        }
        catch (IOException | NoSuchAlgorithmException | CRLException
                | RuntimeException failure)
        {
            LOG.warn("{}.crl_reload_failed {}", listener,
                    failure.getClass().getSimpleName());
            return !fileCrls.isEmpty();
        }
    }

    /**
     * The lists in contents, PEM or DER.
     *
     * @param contents the contents
     * @return the lists; empty if none
     * @throws CRLException if they can't be parsed
     */
    static List<X509CRL> parse(byte[] contents) throws CRLException
    {
        try
        {
            Collection<? extends java.security.cert.CRL> crls =
                    CertificateFactory.getInstance("X.509").generateCRLs(
                            new ByteArrayInputStream(contents));
            List<X509CRL> lists = new ArrayList<>();
            for (java.security.cert.CRL each : crls)
            {
                lists.add((X509CRL) each);
            }
            return List.copyOf(lists);
        }
        catch (CertificateException unparsed)
        {
            throw new CRLException(unparsed);
        }
    }

    /**
     * The HTTP addresses of a certificate's distribution points.
     *
     * @param certificate the certificate
     * @return the addresses; empty if none
     */
    static List<URI> distributionPoints(X509Certificate certificate)
    {
        List<URI> found = new ArrayList<>();
        byte[] value = certificate.getExtensionValue(
                Extension.cRLDistributionPoints.getId());
        if (value == null)
        {
            return found;
        }
        try
        {
            CRLDistPoint points = CRLDistPoint.getInstance(
                    ASN1Primitive.fromByteArray(DEROctetString.getInstance(
                            value).getOctets()));
            for (DistributionPoint point : points.getDistributionPoints())
            {
                DistributionPointName name = point.getDistributionPoint();
                if (name != null
                        && name.getType() == DistributionPointName.FULL_NAME)
                {
                    uris(GeneralNames.getInstance(name.getName()), found);
                }
            }
        }
        catch (IOException | RuntimeException unparsed)
        {
            return List.of();
        }
        return found;
    }

    /**
     * The certificate's OCSP responder, from its authority information
     * access.
     *
     * @param certificate the certificate
     * @return its address; null if it names none
     */
    static URI responder(X509Certificate certificate)
    {
        byte[] value = certificate.getExtensionValue(
                Extension.authorityInfoAccess.getId());
        if (value == null)
        {
            return null;
        }
        try
        {
            AuthorityInformationAccess access =
                    AuthorityInformationAccess.getInstance(
                            ASN1Primitive.fromByteArray(DEROctetString
                                    .getInstance(value).getOctets()));
            for (AccessDescription each : access.getAccessDescriptions())
            {
                if (each.getAccessMethod().equals(
                        AccessDescription.id_ad_ocsp))
                {
                    List<URI> found = new ArrayList<>();
                    uris(new GeneralNames(each.getAccessLocation()), found);
                    if (!found.isEmpty())
                    {
                        return found.get(0);
                    }
                }
            }
        }
        catch (IOException | RuntimeException unparsed)
        {
            return null;
        }
        return null;
    }

    /**
     * Adds the HTTP addresses among names.
     *
     * @param names the names
     * @param found where they go
     */
    private static void uris(GeneralNames names, List<URI> found)
    {
        for (GeneralName name : names.getNames())
        {
            if (name.getTagNo() != GeneralName.uniformResourceIdentifier)
            {
                continue;
            }
            try
            {
                URI uri = URI.create(name.getName().toString());
                if (uri.getScheme() != null && List.of("http", "https")
                        .contains(uri.getScheme().toLowerCase()))
                {
                    found.add(uri);
                }
            }
            catch (IllegalArgumentException unusable)
            {
                // Not an address this fetches.
            }
        }
    }

    /**
     * The status by the issuer's OCSP responder, cached.
     *
     * @param certificate the certificate
     * @param issuer      its issuer's certificate
     * @param now         the time
     * @return the status; null if none could be had
     */
    private Status byResponder(X509Certificate certificate,
            X509Certificate issuer, Instant now)
    {
        CertificateID id;
        try
        {
            id = new CertificateID(new JcaDigestCalculatorProviderBuilder()
                    .build().get(CertificateID.HASH_SHA1),
                    new JcaX509CertificateHolder(issuer),
                    certificate.getSerialNumber());
        }
        catch (OCSPException | OperatorCreationException
                | CertificateException failure)
        {
            return null;
        }
        String key = key(id);
        Answer cached = answers.get(key);
        if (cached != null && now.isBefore(cached.expires()))
        {
            return new Status(cached.result(), "ocsp_cache");
        }
        URI responder = settings.ocspResponder() != null
                ? settings.ocspResponder() : responder(certificate);
        if (responder == null)
        {
            return null;
        }
        Answer answer = ask(responder, id, issuer, now);
        if (answer == null)
        {
            return null;
        }
        answers.put(key, answer);
        return new Status(answer.result(), "ocsp");
    }

    /**
     * A cache key for a certificate ID.
     *
     * @param id the ID
     * @return its issuer's key hash and its serial number, hex
     */
    private static String key(CertificateID id)
    {
        return java.util.HexFormat.of().formatHex(id.getIssuerKeyHash())
                + ":" + id.getSerialNumber().toString(16);
    }

    /**
     * Asks a responder, and checks its answer.
     *
     * @param responder the responder
     * @param id        the certificate's ID
     * @param issuer    its issuer's certificate
     * @param now       the time
     * @return the answer; null if there is none that can be used
     */
    private Answer ask(URI responder, CertificateID id,
            X509Certificate issuer, Instant now)
    {
        try
        {
            OCSPReq request = new OCSPReqBuilder().addRequest(id).build();
            HttpResponse<byte[]> response = http.send(
                    HttpRequest.newBuilder(responder)
                            .timeout(settings.timeout())
                            .header("Content-Type",
                                    "application/ocsp-request")
                            .header("Accept", "application/ocsp-response")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(
                                    request.getEncoded()))
                            .build(),
                    HttpResponse.BodyHandlers.ofByteArray());
            if (response.statusCode() != 200
                    || response.body().length > MAX_BYTES)
            {
                throw new IOException("HTTP " + response.statusCode());
            }
            OCSPResp answer = new OCSPResp(response.body());
            if (answer.getStatus() != OCSPResp.SUCCESSFUL
                    || !(answer.getResponseObject()
                            instanceof BasicOCSPResp basic))
            {
                throw new OCSPException("Not answered");
            }
            if (!signedFor(basic, issuer, now))
            {
                throw new OCSPException("Not signed for the issuer");
            }
            for (SingleResp single : basic.getResponses())
            {
                if (!single.getCertID().equals(id))
                {
                    continue;
                }
                Instant thisUpdate = single.getThisUpdate().toInstant();
                Date nextUpdate = single.getNextUpdate();
                if (thisUpdate.isAfter(now.plus(SKEW)) || nextUpdate != null
                        && !nextUpdate.toInstant().isAfter(now))
                {
                    throw new OCSPException("Not current");
                }
                CertificateStatus status = single.getCertStatus();
                Result result;
                if (status == CertificateStatus.GOOD)
                {
                    result = Result.GOOD;
                }
                else if (status instanceof RevokedStatus)
                {
                    result = Result.REVOKED;
                }
                else
                {
                    // Unknown to the responder: no status.
                    return null;
                }
                Instant longest = now.plus(settings.ocspCacheMax());
                Instant expires = nextUpdate == null
                        ? now.plus(NO_NEXT_UPDATE)
                        : nextUpdate.toInstant();
                return new Answer(result, expires.isBefore(longest)
                        ? expires : longest);
            }
            throw new OCSPException("Not about the certificate");
        }
        catch (InterruptedException interrupted)
        {
            Thread.currentThread().interrupt();
            return null;
        }
        catch (IOException | OCSPException | RuntimeException failure)
        {
            LOG.warn("{}.ocsp_failed error={}", listener,
                    failure.getClass().getSimpleName());
            return null;
        }
    }

    /**
     * Whether an answer is signed by the issuer, or by a responder
     * certificate the issuer signed for OCSP signing, current now.
     *
     * @param basic  the answer
     * @param issuer the issuer's certificate
     * @param now    the time
     * @return true if it is
     */
    static boolean signedFor(BasicOCSPResp basic, X509Certificate issuer,
            Instant now)
    {
        try
        {
            JcaContentVerifierProviderBuilder verifiers =
                    new JcaContentVerifierProviderBuilder();
            if (basic.isSignatureValid(verifiers.build(issuer.getPublicKey())))
            {
                return true;
            }
            for (X509CertificateHolder each : basic.getCerts())
            {
                ExtendedKeyUsage usage = ExtendedKeyUsage.fromExtensions(
                        each.getExtensions());
                if (each.getIssuer().equals(
                                new JcaX509CertificateHolder(issuer)
                                        .getSubject())
                        && usage != null && usage.hasKeyPurposeId(OCSP_SIGNING)
                        && each.isValidOn(Date.from(now))
                        && each.isSignatureValid(verifiers.build(
                                issuer.getPublicKey()))
                        && basic.isSignatureValid(verifiers.build(each)))
                {
                    return true;
                }
            }
            return false;
        }
        catch (Exception wrong)
        {
            return false;
        }
    }

    /**
     * Counts a check and audits one that wasn't good, once a minute at
     * most for each result.
     *
     * @param status what it found
     */
    private void record(Status status)
    {
        String result = switch (status.result())
        {
            case GOOD -> "good";
            case REVOKED -> "revoked";
            case UNAVAILABLE -> settings.softFail() ? "unavailable_allowed"
                    : "unavailable_refused";
        };
        Telemetry.get().revocationChecked(listener, result, status.source());
        if (status.result() == Result.GOOD)
        {
            return;
        }
        Instant now = clock.instant();
        Instant last = audited.get(status.result());
        if (last != null && now.isBefore(last.plus(AUDIT_EVERY)))
        {
            unaudited.merge(status.result(), 1, Integer::sum);
            return;
        }
        audited.put(status.result(), now);
        Integer skipped = unaudited.remove(status.result());
        Fields fields = Fields.of(Attr.LISTENER, listener)
                .with(Attr.RESULT, result)
                .with(Attr.REVOCATION_SOURCE, status.source())
                .with(Attr.COUNT, 1 + (skipped == null ? 0 : skipped));
        Telemetry.get().auditWarn(status.result() == Result.REVOKED
                ? "tls.certificate_revoked"
                : "tls.revocation_unavailable", fields);
    }

    /** Drops what it holds. */
    @Override
    public void close()
    {
        fetched.clear();
        answers.clear();
        verified.clear();
    }
}
