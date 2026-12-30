/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.control;

import com.sdh.healthcare.connector.stage.ClientRevocation;
import com.sdh.healthcare.connector.stage.RevocationChecker;
import com.sdh.healthcare.connector.stage.admin.Permission;
import com.sdh.healthcare.connector.stage.shape.ExportForm;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import com.sdh.healthcare.connector.stage.ListenAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import javax.security.auth.x500.X500Principal;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * The control API's settings, {@code sdh.control.*}
 * (CONTROL-API-DESIGN.md §2). Nothing is granted unless
 * {@code permissions} grants it, and the API never starts without a way to
 * authenticate its callers.
 *
 * @param port        the API's port, over TLS
 * @param probePort   the plain port that serves only liveness and
 *                    readiness, for Kubernetes
 * @param tls         the API's TLS
 * @param auth        how callers are authenticated
 * @param permissions each permission's roles, by the permission's name
 *                    ({@code pipeline.view}); in YAML, a name in brackets
 *                    ({@code "[pipeline.view]"}) keeps its dot
 * @param approval    how long an operation needing four eyes may wait
 *                    for its approval
 * @param address     the address the API's port binds (NETWORK.md §2);
 *                    unset for every interface
 * @param probeAddress the address the probe port binds; unset for every
 *                    interface
 * @param publicBasePath the path the ingress serves this stage's API
 *                    under, such as
 *                    {@code /pipelines/claims/stages/split}, put before
 *                    the paths the API answers ({@code Location},
 *                    {@code resultAt}); unset for none
 * @param debug       the debug cases' settings (DEBUG-ACCESS.md §6)
 * @param sharedSchema the schema in the pipeline's database where every
 *                    stage's control API keeps the principals' sealing
 *                    keys and the debug cases, so that a key registered
 *                    or a case opened at one stage is known at each
 *                    (DEBUG-ACCESS.md §13.8); unset, this stage's own
 *                    schema, beside its audit journal, where no other
 *                    stage finds them
 * @param trustedProxies  the networks of the proxies whose {@code
 *                        X-Forwarded-For} is believed (DATA-BOUNDARY.md,
 *                        B5); null or empty for none, when a call's origin
 *                        is its connection's address
 * @param allowedNetworks the networks calls are taken from; null or empty
 *                        for anywhere
 * @author Jonas Barnett
 * @since 0.1.0
 */
@ConfigurationProperties("sdh.control")
public record ControlSettings(@DefaultValue("8443") int port,
        @DefaultValue("8081") int probePort, @DefaultValue Tls tls,
        @DefaultValue Auth auth, Map<String, List<String>> permissions,
        @DefaultValue Approval approval, String address,
        String probeAddress, String publicBasePath, @DefaultValue Debug debug,
        String sharedSchema, List<String> trustedProxies,
        List<String> allowedNetworks)
{

    /**
     * A public base path's form: segments of unreserved characters, each
     * after a slash, with no slash at the end.
     */
    private static final Pattern BASE_PATH = Pattern.compile(
            "(/[A-Za-z0-9._~-]+)+");

    /** A plain SQL identifier, for the shared schema. */
    private static final Pattern SCHEMA = Pattern.compile(
            "[a-z_][a-z0-9_]{0,62}");

    /**
     * The path put before the paths the API answers.
     *
     * @return it; empty for none
     */
    public String basePath()
    {
        return blank(publicBasePath) ? "" : publicBasePath.strip();
    }

    /**
     * The proxies whose {@code X-Forwarded-For} is believed.
     *
     * @return their addresses; empty for none
     * @throws IllegalArgumentException if one isn't a network
     */
    List<NetworkRange> proxies()
    {
        return NetworkRange.all(trustedProxies,
                "sdh.control.trusted-proxies");
    }

    /**
     * The networks calls are taken from.
     *
     * @return them; empty for anywhere
     * @throws IllegalArgumentException if one isn't a network
     */
    List<NetworkRange> networks()
    {
        return NetworkRange.all(allowedNetworks,
                "sdh.control.allowed-networks");
    }

    /** The setting that turns a stage's process into its control mode. */
    public static final String MODE = "sdh.control.mode";

    /**
     * The API's TLS.
     *
     * @param enabled     whether the API serves TLS; the {@code hipaa}
     *                    profile refuses it off
     * @param certificate the server's certificate chain, PEM
     * @param key         its private key, PEM
     * @param keyPassword the key's password, if it has one
     */
    public record Tls(@DefaultValue("true") boolean enabled, Path certificate,
            Path key, String keyPassword)
    {

        /**
         * Leaves out the key's password, so the settings can't leak it
         * into a log.
         *
         * @return the settings, without the password
         */
        @Override
        public String toString()
        {
            return "Tls[enabled=" + enabled + ", certificate=" + certificate
                    + ", key=" + key + "]";
        }
    }

    /**
     * How callers are authenticated.
     *
     * @param mode how: by token or by client certificate
     * @param jwt  the token's checks
     * @param mtls the certificates' checks
     */
    public record Auth(@DefaultValue("jwt") Mode mode, @DefaultValue Jwt jwt,
            @DefaultValue Mtls mtls)
    {
    }

    /** How callers are authenticated. */
    public enum Mode
    {

        /** An OIDC bearer token. */
        JWT,

        /** A client certificate. */
        MTLS
    }

    /**
     * An OIDC bearer token's checks.
     *
     * @param issuerUri      the issuer the token must name, and where its
     *                       keys are found unless {@code jwkSetUri} says
     * @param jwkSetUri      where the issuer's keys are, if not found
     *                       from the issuer
     * @param audience       the audience the token must name
     * @param audienceClaim  the claim that names the audience: {@code aud},
     *                       or {@code client_id} for an issuer, such as
     *                       Cognito, whose access tokens name their client
     *                       there and have no {@code aud}
     * @param principalClaim the claim that names the caller
     * @param rolesClaim     the claim that holds the caller's roles: a
     *                       list, or names separated by spaces; a claim
     *                       of that name, or else a path of names
     *                       separated by dots, such as
     *                       {@code realm_access.roles}
     * @param maxLifetime    the longest a token may be issued for
     * @param mfa            how a token shows its caller signed in with more
     *                       than one factor
     */
    public record Jwt(String issuerUri, String jwkSetUri, String audience,
            @DefaultValue("aud") String audienceClaim,
            @DefaultValue("sub") String principalClaim,
            @DefaultValue("groups") String rolesClaim,
            @DefaultValue("1h") Duration maxLifetime, @DefaultValue Mfa mfa)
    {
    }

    /**
     * How a token shows a multi-factor sign-in (IDENTITY.md §3.1): an
     * {@code acr} value the provider gives such a sign-in, or an
     * {@code amr} method it lists. A token passes with either; with
     * neither configured, nothing is checked, which the {@code hipaa}
     * profile refuses ({@code control-mfa}). Either claim may be a
     * single value or a list, and either may have another name: Entra
     * ID's version 2 tokens list the authentication contexts a sign-in
     * met in {@code acrs}, and an Okta token inline hook adds a claim of
     * its own (IDENTITY-PROVIDER.md §4.1, §4.2).
     *
     * @param acr      the {@code acr} values accepted, such as a Keycloak
     *                 level's name or an Entra ID authentication
     *                 context's ID; null or empty for none
     * @param amr      the {@code amr} methods any one of which is
     *                 accepted, such as {@code mfa}; null or empty for
     *                 none
     * @param acrClaim the claim that holds the {@code acr} values:
     *                 {@code acr} if null or blank
     * @param amrClaim the claim that holds the {@code amr} methods:
     *                 {@code amr} if null or blank
     */
    public record Mfa(List<String> acr, List<String> amr, String acrClaim,
            String amrClaim)
    {

        /**
         * The claim that holds the {@code acr} values.
         *
         * @return its name
         */
        public String acrClaimName()
        {
            return blank(acrClaim) ? "acr" : acrClaim.strip();
        }

        /**
         * The claim that holds the {@code amr} methods.
         *
         * @return its name
         */
        public String amrClaimName()
        {
            return blank(amrClaim) ? "amr" : amrClaim.strip();
        }

        /**
         * The {@code acr} values accepted, blanks left out.
         *
         * @return them; empty for none
         */
        public List<String> acrValues()
        {
            return values(acr);
        }

        /**
         * The {@code amr} methods accepted, blanks left out.
         *
         * @return them; empty for none
         */
        public List<String> amrMethods()
        {
            return values(amr);
        }

        /**
         * Whether anything is checked.
         *
         * @return true if a value or method is configured
         */
        public boolean required()
        {
            return !acrValues().isEmpty() || !amrMethods().isEmpty();
        }

        /**
         * A list's values, stripped, blanks left out.
         *
         * @param list the list; null for none
         * @return the values
         */
        private static List<String> values(List<String> list)
        {
            return list == null ? List.of() : list.stream()
                    .filter(each -> each != null && !each.isBlank())
                    .map(String::strip).toList();
        }
    }

    /**
     * Client certificates' checks.
     *
     * @param trustedCa the CA certificates a client's must be from, PEM
     * @param roles     each certificate subject's roles, by its subject's
     *                  name; in YAML, a name in brackets
     * @param crl       the certificate revocation lists, PEM or DER: one
     *                  for each CA in a client's chain, root and
     *                  intermediate alike, in one file; null for none
     * @param crlReload how often the list's file is looked at for a new
     *                  list
     * @param ocsp      whether each certificate in a client's chain is
     *                  checked with its CA's OCSP responder, named in the
     *                  certificate, when no current list says; a
     *                  certificate whose status can't be had is refused
     * @param crlUrls   addresses of revocation lists, fetched every
     *                  {@code crlRefresh} (DESIGN.md (jm))
     * @param crlFetch  whether the lists' distribution points named in
     *                  the certificates are fetched too
     * @param crlRefresh how often the lists' addresses are fetched again
     * @param ocspResponder the OCSP responder asked for every CA; null for
     *                  the one each certificate names
     * @param ocspCacheMax the longest an OCSP answer is kept, short of its
     *                  next update
     * @param revocationTimeout how long a fetch or OCSP request may take
     * @param softFail  whether a client certificate whose status can't be
     *                  had is let in, audited; the hipaa profile's {@code
     *                  revocation-soft-fail} waiver
     */
    public record Mtls(Path trustedCa, Map<String, List<String>> roles,
            Path crl, @DefaultValue("1m") Duration crlReload,
            @DefaultValue("false") boolean ocsp, List<URI> crlUrls,
            @DefaultValue("false") boolean crlFetch,
            @DefaultValue("1h") Duration crlRefresh, URI ocspResponder,
            @DefaultValue("24h") Duration ocspCacheMax,
            @DefaultValue("5s") Duration revocationTimeout,
            @DefaultValue("false") boolean softFail)
    {

        /**
         * The revocation checks these set.
         *
         * @return them
         */
        public RevocationChecker.Settings revocation()
        {
            return new RevocationChecker.Settings(crl, crlReload, crlUrls,
                    crlFetch, crlRefresh, ocsp, ocspResponder, ocspCacheMax,
                    revocationTimeout, softFail);
        }
    }

    /**
     * How long an operation that needs a second person may wait
     * (CONTROL-API-DESIGN.md §6).
     *
     * @param ttl           how long a request may wait for its approval
     *                      before it expires
     * @param breakGlassTtl how long a break-glass request may wait, and
     *                      how long its result is held for its requester
     *                      once it has run
     */
    public record Approval(@DefaultValue("24h") Duration ttl,
            @DefaultValue("1h") Duration breakGlassTtl)
    {
    }

    /**
     * The debug cases' settings (DEBUG-ACCESS.md §6).
     *
     * @param review        how long a case may go between its security
     *                      official's reviews: at most 30 days, the
     *                      longest; a buyer may set it shorter to match its
     *                      service levels
     * @param exportSignOff the reference of the buyer's privacy official's
     *                      sign-off of the tier 0x export form
     *                      (DEBUG-ACCESS.md §5.2), as the buyer's records
     *                      file it; unset, the export form is refused. The
     *                      signed form is kept in those records, never here
     */
    public record Debug(@DefaultValue("30d") Duration review,
            String exportSignOff)
    {
    }

    /**
     * Checks the settings, as the API starts.
     *
     * @throws IllegalStateException if the API couldn't authenticate its
     *                               callers, or serve TLS as asked, or a
     *                               permission is unknown
     */
    public void check()
    {
        List<String> wrong = new ArrayList<>();
        if (sharedSchema != null && !SCHEMA.matcher(sharedSchema).matches())
        {
            wrong.add("sdh.control.shared-schema must be a plain SQL name:"
                    + " lower-case letters, digits and _, from a letter"
                    + " or _");
        }
        if (!basePath().isEmpty() && (!BASE_PATH.matcher(basePath())
                .matches() || basePath().contains("/../")
                || basePath().endsWith("/..")
                || basePath().contains("/./")
                || basePath().endsWith("/.")))
        {
            wrong.add("sdh.control.public-base-path must be a path such as"
                    + " /pipelines/claims/stages/split: segments after"
                    + " slashes, none . or .., and no slash at the end");
        }
        try
        {
            if (proxies().stream().anyMatch(NetworkRange::everything))
            {
                wrong.add("sdh.control.trusted-proxies can't be every"
                        + " address: any caller could then say it comes from"
                        + " anywhere");
            }
            networks();
        }
        catch (IllegalArgumentException unread)
        {
            wrong.add(unread.getMessage());
        }
        for (String[] listener : new String[][] {
                {address, "sdh.control.address"},
                {probeAddress, "sdh.control.probe-address"}})
        {
            try
            {
                ListenAddress.of(listener[0], listener[1]);
            }
            catch (IllegalArgumentException unknown)
            {
                wrong.add(unknown.getMessage());
            }
        }
        if (tls.enabled() && (tls.certificate() == null
                || tls.key() == null))
        {
            wrong.add("sdh.control.tls.certificate and .key are required");
        }
        if (auth.mode() == Mode.JWT)
        {
            if (blank(auth.jwt().issuerUri()))
            {
                wrong.add("sdh.control.auth.jwt.issuer-uri is required");
            }
            if (blank(auth.jwt().audience()))
            {
                wrong.add("sdh.control.auth.jwt.audience is required");
            }
            if (blank(auth.jwt().audienceClaim())
                    || blank(auth.jwt().principalClaim())
                    || blank(auth.jwt().rolesClaim()))
            {
                wrong.add("sdh.control.auth.jwt.audience-claim,"
                        + " .principal-claim and .roles-claim can't be"
                        + " blank");
            }
            if (!auth.jwt().maxLifetime().isPositive())
            {
                wrong.add("sdh.control.auth.jwt.max-lifetime must be"
                        + " positive");
            }
        }
        else
        {
            if (!tls.enabled())
            {
                wrong.add("client certificates need"
                        + " sdh.control.tls.enabled");
            }
            if (auth.mtls().trustedCa() == null)
            {
                wrong.add("sdh.control.auth.mtls.trusted-ca is required");
            }
            if (auth.mtls().crl() != null
                    && !ClientRevocation.readable(auth.mtls().crl()))
            {
                wrong.add("sdh.control.auth.mtls.crl holds no certificate"
                        + " revocation list that can be read");
            }
            try
            {
                auth.mtls().revocation();
            }
            catch (IllegalArgumentException | NullPointerException bad)
            {
                wrong.add("sdh.control.auth.mtls.crl-reload, .crl-refresh,"
                        + " .ocsp-cache-max and .revocation-timeout must be"
                        + " positive, and .crl-urls and .ocsp-responder"
                        + " http or https");
            }
        }
        if (permissions != null)
        {
            for (String name : permissions.keySet())
            {
                if (permission(name) == null)
                {
                    wrong.add("sdh.control.permissions names no permission "
                            + name + "; the permissions are " + Arrays
                                    .stream(Permission.values())
                                    .map(Permission::key).toList());
                }
            }
        }
        if (!approval.ttl().isPositive()
                || !approval.breakGlassTtl().isPositive()
                || approval.breakGlassTtl().compareTo(approval.ttl()) > 0)
        {
            wrong.add("sdh.control.approval.ttl and .break-glass-ttl must"
                    + " be positive, the break-glass TTL no longer");
        }
        if (!debug.review().isPositive() || debug.review().compareTo(
                DebugCases.MAX_REVIEW) > 0)
        {
            wrong.add("sdh.control.debug.review must be positive and at"
                    + " most 30 days");
        }
        if (debug.exportSignOff() != null && !ExportForm.SIGN_OFF.matcher(
                debug.exportSignOff()).matches())
        {
            wrong.add("sdh.control.debug.export-sign-off must be the"
                    + " sign-off's reference: a letter or digit, then"
                    + " letters, digits and . _ : / -, at most 64 in all");
        }
        if (port == probePort)
        {
            wrong.add("sdh.control.probe-port must differ from"
                    + " sdh.control.port");
        }
        if (!wrong.isEmpty())
        {
            throw new IllegalStateException("The control API can't start: "
                    + String.join("; ", wrong));
        }
    }

    /**
     * The roles each permission is granted to.
     *
     * @return the roles, by permission; a permission no role is granted
     *         is absent
     */
    public Map<Permission, Set<String>> grants()
    {
        Map<Permission, Set<String>> grants = new EnumMap<>(Permission.class);
        if (permissions != null)
        {
            permissions.forEach((name, roles) ->
            {
                Permission permission = permission(name);
                if (permission != null && roles != null)
                {
                    grants.computeIfAbsent(permission,
                            any -> new LinkedHashSet<>()).addAll(roles);
                }
            });
        }
        return grants;
    }

    /**
     * A certificate subject's roles.
     *
     * @param subject the subject's name, canonical
     * @return its roles; null if it isn't listed
     */
    public List<String> certificateRoles(String subject)
    {
        Map<String, List<String>> listed = auth.mtls().roles();
        if (listed == null)
        {
            return null;
        }
        for (Map.Entry<String, List<String>> entry : listed.entrySet())
        {
            if (canonical(entry.getKey()).equals(subject))
            {
                return entry.getValue() == null ? List.of()
                        : entry.getValue();
            }
        }
        return null;
    }

    /**
     * A certificate subject's name, canonical, so the names settings give
     * and certificates carry compare equal.
     *
     * @param subject the name
     * @return it, canonical
     */
    public static String canonical(String subject)
    {
        return new X500Principal(subject).getName(X500Principal.CANONICAL);
    }

    /**
     * The permission a name in settings names.
     *
     * @param name the name, such as {@code pipeline.view}
     * @return the permission; null if it names none
     */
    private static Permission permission(String name)
    {
        for (Permission permission : Permission.values())
        {
            if (permission.key().equals(name))
            {
                return permission;
            }
        }
        return null;
    }

    /**
     * Whether text is missing.
     *
     * @param text the text
     * @return true if it is null or blank
     */
    private static boolean blank(String text)
    {
        return text == null || text.isBlank();
    }
}
