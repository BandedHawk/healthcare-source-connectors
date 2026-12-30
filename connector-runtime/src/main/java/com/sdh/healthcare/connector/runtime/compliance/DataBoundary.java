/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import com.sdh.healthcare.connector.core.labels.LabelSettings;
import com.sdh.healthcare.connector.runtime.compliance.ComplianceRules.Finding;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Answer;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Held;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Kind;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Login;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Question;
import com.sdh.healthcare.connector.runtime.config.SettingsView;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Where a node's settings let its pipeline's data go, against where its
 * operator says it may (docs/security/DATA-BOUNDARY.md, B1 to B3).
 *
 * <p>{@code sdh.compliance.boundary} lists the cloud regions and countries
 * allowed. Each destination the settings name (a database, a broker, a
 * bucket, a KMS, a collector, a producer's source) is recognised by its
 * setting's value, as the profile's endpoints are, so one added later is
 * checked too. Its location is what the settings tell (a region set beside
 * it, or one in its host name or ARN), else what the operator declares in
 * {@code sdh.compliance.locations}. A destination outside the boundary is
 * a finding unless {@code sdh.compliance.crossings} names it, and one
 * whose location isn't known is a finding too.
 *
 * <p>{@link #of(Map)} asks nothing of the network: a region set beside a
 * bucket is taken as the bucket's. {@link #of(Map, LocationAsker)} asks the
 * provider where each bucket and key is, and its copies: what it says
 * stands in place of what the settings tell, each copy is a destination
 * too, and one that can't be asked must be declared.
 *
 * <p>What neither tells can't be seen: a mounted directory's share, the
 * database's backups, an Azure account's second copy, gold's readers.
 *
 * <p>No message or finding holds a setting's value.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class DataBoundary
{

    /** The locations allowed: cloud regions and country codes. */
    public static final String BOUNDARY = "sdh.compliance.boundary";

    /** Destinations' locations as declared: {@code destination=location}. */
    public static final String LOCATIONS = "sdh.compliance.locations";

    /** The destinations allowed outside the boundary, each with a basis. */
    public static final String CROSSINGS = "sdh.compliance.crossings";

    /**
     * The destination that stands for where the node itself runs, and for
     * the services of its cluster.
     */
    public static final String CLUSTER = "cluster";

    /** The kinds of data a crossing may carry. */
    static final Set<String> DATA = Set.of("phi", "pseudonymous", "none");

    /** The longest basis accepted. */
    static final int MAX_BASIS = 200;

    /** A crossing's parts. */
    private static final Set<String> PARTS =
            Set.of("destination", "location", "data", "basis");

    /** Settings that name a key that wraps, by any form of their name. */
    private static final Pattern WRAP_KEY =
            Pattern.compile("[.-]?keks?(\\[[0-9]+\\])?$");

    /** Settings that name a key that signs, by any form of their name. */
    private static final Pattern SIGN_KEY =
            Pattern.compile("[.]key[.-]?ref$");

    /** Settings that name a certificate revocation list or responder. */
    private static final Pattern REVOCATION =
            Pattern.compile("[.-](crl|ocsp)[.-]");

    /** An S3 access point's ARN, of one region or several. */
    private static final Pattern ACCESS_POINT = Pattern.compile(
            "arn:aws[a-z-]*:s3:[a-z0-9-]*:[0-9]+:accesspoint/.+");

    /** The countries' codes, ISO 3166-1 alpha-2. */
    private static final Set<String> COUNTRIES =
            Set.of(Locale.getISOCountries());

    /** Settings that name no destination: codes, identifiers, names. */
    private static final List<String> NOT_DESTINATIONS = List.of(
            "sdh.compliance.", LabelSettings.PREFIX,
            "sdh.transform.provenance.", "sdh.telemetry.otlp.headers");

    /**
     * Settings of who may sign in, whose audiences, claims and sign-in
     * methods may be URIs that nothing connects to.
     */
    private static final List<String> SIGN_IN =
            List.of("sdh.control.auth.", "sdh.landing.http.oauth2.");

    /** The settings of those that name the identity provider. */
    private static final Pattern IDENTITY_PROVIDER =
            Pattern.compile("(issuer|issuer-uri|jwk-set-uri)$");

    /** A Camel endpoint URI's component, with or without {@code //}. */
    private static final Pattern CAMEL = Pattern.compile("^(direct|seda|stub"
            + "|mock|disruptor|jms|activemq|amqp|spring-rabbitmq|kafka"
            + "|aws2-sqs|google-pubsub|azure-servicebus|azure-eventhubs)"
            + ":(?://)?");

    /** A URI anywhere in a value: its scheme and authority. */
    private static final Pattern URI = Pattern.compile(
            "(?:^|[=,(;\\s])([a-z][a-z0-9+.-]*)://([^/?#;)&,\\s]*)");

    /** A JDBC URL's hosts, which may be several. */
    private static final Pattern JDBC =
            Pattern.compile("^jdbc:[a-z0-9]+://([^/?;]*)");

    /** A Kafka login, which holds a password. */
    private static final Pattern JAAS =
            Pattern.compile("sasljaasconfig=(raw\\(.*?\\)(?=&|$)|[^&]*)");

    /** An AWS ARN: its service and region. */
    private static final Pattern ARN = Pattern.compile(
            "arn:aws[a-z-]*:([a-z0-9-]+):([a-z0-9-]*):[^\\s,&)]*");

    /** A Google Cloud resource's location, as a KMS key's name has it. */
    private static final Pattern GCP_LOCATION =
            Pattern.compile("projects/[^/]+/locations/([a-z0-9-]+)/");

    /** An Azure storage account's name in a connection string. */
    private static final Pattern AZURE_ACCOUNT =
            Pattern.compile("(?:^|;)accountname=([a-z0-9]+)");

    /** Schemes of files on the node, and of names. */
    private static final Set<String> LOCAL_SCHEMES =
            Set.of("file", "classpath", "vm");

    /** Schemes of an S3 bucket. */
    private static final Set<String> S3 = Set.of("s3", "s3a", "s3n");

    /** The boundary: allowed regions and countries; empty if unset. */
    private final Set<String> allowed;

    /** The destinations the settings name. */
    private final List<Destination> destinations;

    /** What was found against the boundary. */
    private final List<Finding> findings;

    /**
     * The destinations the provider didn't answer for, or not wholly, each
     * with whether the operator declares it.
     */
    private final Map<String, Boolean> unanswered;

    /** Whether the provider was asked about any destination. */
    private final boolean asked;

    /**
     * A location.
     *
     * @param name    the cloud region, or the country's code if only the
     *                country is known
     * @param country the country's code
     */
    public record Location(String name, String country)
    {

        /**
         * Whether this and another can be the same place: the same region,
         * or one names only the country the other is in.
         *
         * @param other the other
         * @return true if they agree
         */
        boolean agrees(Location other)
        {
            return name.equals(other.name)
                    || country.equals(other.country)
                            && (name.equals(country)
                                    || other.name.equals(other.country));
        }
    }

    /** How a destination's location is known. */
    public enum Source
    {
        /** The provider says so. */
        FOUND,
        /** The settings tell it: a region, a host name, an ARN. */
        SETTINGS,
        /** The operator declares it. */
        DECLARED,
        /** It isn't known. */
        UNKNOWN
    }

    /**
     * A destination allowed outside the boundary.
     *
     * @param destination the destination, or {@code *.<suffix>} for every
     *                    host under a suffix
     * @param location    where it is
     * @param data        what goes there: {@code phi},
     *                    {@code pseudonymous} or {@code none}
     * @param basis       the reference of what allows it: the buyer's
     *                    assessment, contract or approval
     */
    public record Crossing(String destination, Location location,
            String data, String basis)
    {
    }

    /**
     * A destination the settings name.
     *
     * @param id       the host, {@code s3://<bucket>}, {@code aws-kms} and
     *                 the like
     * @param settings the settings that name it
     * @param location where it is; null if not known
     * @param source   how that is known
     * @param inside   whether it is inside the boundary
     * @param crossing the crossing that allows it outside; null if none
     */
    public record Destination(String id, List<String> settings,
            Location location, Source source, boolean inside,
            Crossing crossing)
    {

        /**
         * What goes there, for the location report: what its crossing
         * says, else by the settings that name it. A collector gets item
         * IDs, {@code pseudonymous}; an identity provider, a revocation
         * list and a KMS get none of the pipeline's data; any other may
         * hold PHI.
         *
         * @return {@code phi}, {@code pseudonymous} or {@code none}
         */
        public String data()
        {
            if (crossing != null)
            {
                return crossing.data();
            }
            if (settings.stream().allMatch(DataBoundary::noData))
            {
                return "none";
            }
            return settings.stream().allMatch(each -> noData(each)
                    || each.startsWith("sdh.telemetry.otlp."))
                            ? "pseudonymous" : "phi";
        }
    }

    /**
     * The location a name stands for: a cloud region, a country's code, or
     * a name the operator declared ({@code sdh.compliance.locations}).
     *
     * @param name the name
     * @return it; empty if it stands for none
     */
    public Optional<Location> locate(String name)
    {
        return known(name, given);
    }

    /**
     * Whether a location is inside the boundary.
     *
     * @param location the location
     * @return true if so; false if no boundary is set
     */
    public boolean allows(Location location)
    {
        return allowed.contains(location.name())
                || allowed.contains(location.country());
    }

    /**
     * Whether what a setting names gets none of the pipeline's data: a key
     * service, an identity provider or a certificate's revocation list.
     *
     * @param setting the setting
     * @return true if so
     */
    private static boolean noData(String setting)
    {
        return WRAP_KEY.matcher(setting).find()
                || SIGN_KEY.matcher(setting).find()
                || setting.startsWith("sdh.crypto.")
                || SIGN_IN.stream().anyMatch(setting::startsWith)
                || REVOCATION.matcher(setting).find();
    }

    /** The locations the operator declared, by name. */
    private final Map<String, String> given;

    /**
     * Keeps what was made of the settings.
     *
     * @param allowed      the boundary
     * @param destinations the destinations
     * @param findings     what was found against the boundary
     * @param unanswered   what the provider didn't answer for, and whether
     *                     it is declared
     * @param asked        whether the provider was asked about any
     * @param given        the locations the operator declared, by name
     */
    private DataBoundary(Set<String> allowed, List<Destination> destinations,
            List<Finding> findings, Map<String, Boolean> unanswered,
            boolean asked, Map<String, String> given)
    {
        this.asked = asked;
        this.given = Map.copyOf(given);
        this.unanswered = Map.copyOf(unanswered);
        this.allowed = allowed;
        this.destinations = List.copyOf(destinations);
        this.findings = List.copyOf(findings);
    }

    /**
     * Reads the boundary and every destination from a node's settings,
     * asking no one. A bucket or key the settings don't locate, and that
     * the provider can be asked about, is no finding: it is asked at the
     * start.
     *
     * @param settings the settings, by canonical name
     * @return what was made of them
     * @throws IllegalArgumentException if a boundary setting is malformed;
     *                                  the message names the setting only
     */
    public static DataBoundary of(Map<String, String> settings)
    {
        return of(settings, null);
    }

    /**
     * Reads the boundary and every destination from a node's settings, and
     * asks the provider where buckets, keys and their copies are, if a
     * boundary is set.
     *
     * @param settings the settings, by canonical name
     * @param asker    asks the provider; null to ask no one
     * @return what was made of them
     * @throws IllegalArgumentException if a boundary setting is malformed;
     *                                  the message names the setting only
     */
    static DataBoundary of(Map<String, String> settings,
            LocationAsker asker)
    {
        Map<String, String> given = new LinkedHashMap<>();
        for (String each : list(settings, LOCATIONS))
        {
            int equals = each.lastIndexOf('=');
            if (equals < 1 || equals == each.length() - 1
                    || given.put(lower(each.substring(0, equals)),
                            each.substring(equals + 1).strip()) != null)
            {
                throw new IllegalArgumentException(LOCATIONS + " must list"
                        + " destination=location, each destination once");
            }
        }
        Map<String, Location> declared = new LinkedHashMap<>();
        given.forEach((id, location) -> declared.put(id,
                location(location, given, LOCATIONS)));
        Set<String> allowed = new LinkedHashSet<>();
        for (String each : list(settings, BOUNDARY))
        {
            allowed.add(location(each, given, BOUNDARY).name());
        }
        List<Crossing> crossings = crossings(settings, given);

        List<Finding> findings = new ArrayList<>();
        Finder finder = new Finder(settings);
        Map<Place, Set<String>> places = finder.find();
        Set<String> toAsk = new LinkedHashSet<>();
        // A region that is set is judged as it is; one that isn't is asked.
        finder.questions().keySet().stream()
                .filter(each -> each.region() == null)
                .forEach(each -> toAsk.add(each.id()));
        Map<String, Boolean> unanswered = new LinkedHashMap<>();
        if (asker != null && !allowed.isEmpty())
        {
            Map<Place, Set<String>> found = new LinkedHashMap<>();
            finder.questions().forEach((question, names) ->
            {
                Answer answer = asker.ask(question);
                for (Held held : answer.places())
                {
                    found.computeIfAbsent(new Place(held.id(),
                            held.region() == null ? null
                                    : known(held.region(), given)
                                            .orElse(null), true),
                            place -> new LinkedHashSet<>()).addAll(names);
                }
                if (!answer.whole())
                {
                    boolean said = said(question, declared);
                    unanswered.put(question.id(), said);
                    if (!said)
                    {
                        names.forEach(name -> findings.add(new Finding(
                                ComplianceCheck.DATA_LOCATION, name)));
                    }
                }
                if (!answer.places().isEmpty())
                {
                    places.keySet().removeIf(place ->
                            place.id().equals(question.id()));
                }
            });
            found.forEach((place, names) -> places.merge(place, names,
                    (one, other) ->
                    {
                        one.addAll(other);
                        return one;
                    }));
            misdeclared(found.keySet(), declared).ifPresent(findings::add);
            toAsk.clear();
        }

        List<Destination> destinations = new ArrayList<>();
        places.forEach((place, names) ->
        {
            Destination destination = judge(place, names, allowed, declared,
                    crossings);
            destinations.add(destination);
            if (allowed.isEmpty())
            {
                return;
            }
            Location said = declared.get(place.id());
            if (place.told() != null && !place.found() && said != null
                    && !place.told().agrees(said))
            {
                findings.add(new Finding(ComplianceCheck.DATA_LOCATION,
                        LOCATIONS));
            }
            if (destination.location() == null)
            {
                if (!toAsk.contains(place.id()))
                {
                    names.forEach(name -> findings.add(new Finding(
                            ComplianceCheck.DATA_LOCATION, name)));
                }
            }
            else if (!destination.inside() && destination.crossing() == null)
            {
                names.forEach(name -> findings.add(new Finding(
                        ComplianceCheck.DATA_BOUNDARY, name)));
            }
        });
        return new DataBoundary(allowed, destinations,
                findings.stream().distinct().toList(), unanswered,
                asker != null && !allowed.isEmpty()
                        && !finder.questions().isEmpty(), given);
    }

    /**
     * Whether the operator declares where a destination is, so that it can
     * go unanswered: by its own name, or a key by {@code aws-kms}.
     *
     * @param question the question about it
     * @param declared the locations declared
     * @return true if it is declared
     */
    private static boolean said(Question question,
            Map<String, Location> declared)
    {
        return declared.containsKey(question.id())
                || question.kind() == Kind.KMS_KEY
                        && declared.containsKey(Finder.AWS_KMS);
    }

    /**
     * The finding for a destination declared where the provider holds none
     * of it.
     *
     * @param found    the places the provider told
     * @param declared the locations declared
     * @return the finding; empty if every declaration agrees with a place
     */
    private static Optional<Finding> misdeclared(Set<Place> found,
            Map<String, Location> declared)
    {
        return found.stream().filter(place -> place.told() != null
                && declared.containsKey(place.id())
                && found.stream().filter(each -> each.told() != null
                        && each.id().equals(place.id()))
                        .noneMatch(each -> each.told().agrees(
                                declared.get(place.id()))))
                .findAny().map(place -> new Finding(
                        ComplianceCheck.DATA_LOCATION, LOCATIONS));
    }

    /**
     * Whether a boundary is set.
     *
     * @return true if one is
     */
    public boolean set()
    {
        return !allowed.isEmpty();
    }

    /**
     * The regions and countries allowed.
     *
     * @return them, as set; empty if no boundary is
     */
    public List<String> allowed()
    {
        return List.copyOf(allowed);
    }

    /**
     * The destinations the settings name.
     *
     * @return them; never empty, since where the node runs is one
     */
    public List<Destination> destinations()
    {
        return destinations;
    }

    /**
     * The destinations outside the boundary that a crossing allows.
     *
     * @return them; empty if no boundary is set
     */
    public List<Destination> crossed()
    {
        return destinations.stream()
                .filter(each -> set() && each.crossing() != null).toList();
    }

    /**
     * The destinations outside the boundary that no crossing allows.
     *
     * @return them; empty if no boundary is set
     */
    List<Destination> outside()
    {
        return destinations.stream().filter(each -> set()
                && each.location() != null && !each.inside()
                && each.crossing() == null).toList();
    }

    /**
     * The destinations whose location, or whose copies, aren't known, and
     * that aren't declared.
     *
     * @return their names; empty if no boundary is set
     */
    Set<String> unknown()
    {
        Set<String> unknown = new LinkedHashSet<>();
        if (set())
        {
            destinations.stream().filter(each -> each.location() == null)
                    .forEach(each -> unknown.add(each.id()));
            unanswered.forEach((id, said) ->
            {
                if (!said)
                {
                    unknown.add(id);
                }
            });
        }
        return unknown;
    }

    /**
     * The destinations the provider didn't answer for, or not wholly, that
     * the operator's declaration stands for.
     *
     * @return their names; empty if none, or the provider wasn't asked
     */
    Set<String> declaredOnly()
    {
        Set<String> only = new LinkedHashSet<>();
        unanswered.forEach((id, said) ->
        {
            if (said)
            {
                only.add(id);
            }
        });
        return only;
    }

    /**
     * Whether the provider was asked about any destination: only with a
     * boundary set, and a bucket or key it can be asked about.
     *
     * @return true if it was, whether or not it answered
     */
    boolean asked()
    {
        return asked;
    }

    /**
     * Whether the provider answered everything it was asked.
     *
     * @return true if it did, or wasn't asked
     */
    boolean answered()
    {
        return unanswered.isEmpty();
    }

    /**
     * Whether the provider didn't answer for a destination, or not wholly,
     * so copies of it may not be known.
     *
     * @param id the destination
     * @return true if it didn't
     */
    boolean unanswered(String id)
    {
        return unanswered.containsKey(id);
    }

    /**
     * How a destination stands to the boundary.
     *
     * @param destination the destination
     * @return {@code inside}, {@code crossing}, {@code outside},
     *         {@code unknown} if its location isn't known, or
     *         {@code no-boundary} if none is set
     */
    String standing(Destination destination)
    {
        if (destination.location() == null)
        {
            return "unknown";
        }
        if (!set())
        {
            return "no-boundary";
        }
        return destination.inside() ? "inside"
                : destination.crossing() == null ? "outside" : "crossing";
    }

    /**
     * What was found against the boundary, by setting name.
     *
     * @return the findings; empty if no boundary is set
     */
    List<Finding> findings()
    {
        return findings;
    }

    /**
     * Decides where a destination is, and whether that is allowed.
     *
     * @param place     the destination, with what the settings tell
     * @param names     the settings that name it
     * @param allowed   the boundary
     * @param declared  the locations declared
     * @param crossings the crossings named
     * @return the destination
     */
    private static Destination judge(Place place, Collection<String> names,
            Set<String> allowed, Map<String, Location> declared,
            List<Crossing> crossings)
    {
        Location location = place.told();
        Source source = place.found() ? Source.FOUND : Source.SETTINGS;
        if (location == null)
        {
            location = named(place.id(), declared).orElse(
                    inCluster(place.id()) ? declared.get(CLUSTER) : null);
            source = Source.DECLARED;
        }
        Map<String, List<Crossing>> named = new LinkedHashMap<>();
        crossings.forEach(each -> named.computeIfAbsent(each.destination(),
                name -> new ArrayList<>()).add(each));
        List<Crossing> own = named(place.id(), named).orElse(List.of());
        if (location == null && !own.isEmpty())
        {
            location = own.getFirst().location();
        }
        if (location == null)
        {
            return new Destination(place.id(), List.copyOf(names), null,
                    Source.UNKNOWN, false, null);
        }
        boolean inside = allowed.contains(location.name())
                || allowed.contains(location.country());
        Location at = location;
        // One destination may have copies in several places, each a
        // crossing of its own.
        Crossing crossing = inside ? null : own.stream()
                .filter(each -> covers(each.location(), at)).findFirst()
                .orElse(null);
        return new Destination(place.id(), List.copyOf(names), location,
                source, inside, crossing);
    }

    /**
     * Whether a crossing's location covers where the destination is: the
     * same region, or the whole country it is in.
     *
     * @param crossing the crossing's location
     * @param found    the destination's
     * @return true if it does
     */
    private static boolean covers(Location crossing, Location found)
    {
        return crossing.name().equals(found.name())
                || crossing.name().equals(found.country());
    }

    /**
     * What is given for a destination by its own name, else by the longest
     * {@code *.<suffix>} that its host is under.
     *
     * @param id    the destination
     * @param given what is given, by name
     * @param <T>   its type
     * @return it; empty if nothing is
     */
    private static <T> Optional<T> named(String id, Map<String, T> given)
    {
        T own = given.get(id);
        for (int dot = id.indexOf('.'); own == null && dot >= 0;
                dot = id.indexOf('.', dot + 1))
        {
            own = id.contains("://") ? null
                    : given.get("*" + id.substring(dot));
        }
        return Optional.ofNullable(own);
    }

    /**
     * Whether a host is a service of the node's own Kubernetes cluster.
     *
     * @param host the host
     * @return true if it is
     */
    private static boolean inCluster(String host)
    {
        return host.endsWith(".svc") || host.endsWith(".cluster.local");
    }

    /**
     * The crossings set.
     *
     * @param settings the settings
     * @param given    the locations as declared, for a region's country
     * @return them
     * @throws IllegalArgumentException if one lacks a part, has one it
     *                                  shouldn't, or one is malformed
     */
    private static List<Crossing> crossings(Map<String, String> settings,
            Map<String, String> given)
    {
        Map<String, Map<String, String>> each = new TreeMap<>();
        settings.forEach((name, value) ->
        {
            if (!name.startsWith(CROSSINGS))
            {
                return;
            }
            int end = name.indexOf("].");
            String part = end < 0 ? "" : name.substring(end + 2);
            if (!PARTS.contains(part) || value == null || value.isBlank())
            {
                throw new IllegalArgumentException(name + " isn't a part of"
                        + " a crossing, or is blank: each has destination,"
                        + " location, data and basis");
            }
            each.computeIfAbsent(name.substring(0, end + 1),
                    key -> new TreeMap<>()).put(part, value.strip());
        });
        List<Crossing> crossings = new ArrayList<>();
        each.forEach((name, parts) ->
        {
            String data = lower(parts.getOrDefault("data", ""));
            String basis = parts.getOrDefault("basis", "");
            if (!parts.keySet().equals(PARTS) || !DATA.contains(data)
                    || basis.length() > MAX_BASIS
                    || basis.chars().anyMatch(Character::isISOControl))
            {
                throw new IllegalArgumentException(name + " must have a"
                        + " destination, a location, data (phi,"
                        + " pseudonymous or none) and a basis: one line of"
                        + " at most " + MAX_BASIS + " characters");
            }
            crossings.add(new Crossing(lower(parts.get("destination")),
                    location(parts.get("location"), given,
                            name + ".location"), data, basis));
        });
        return crossings;
    }

    /**
     * Reads a location: a cloud region listed in {@link CloudRegions}, a
     * country's code, or a region whose country is declared.
     *
     * @param value   the location, as given
     * @param given   the locations as declared
     * @param setting the setting it is from, for the message
     * @return the location
     * @throws IllegalArgumentException if it is none of them
     */
    private static Location location(String value, Map<String, String> given,
            String setting)
    {
        return known(value, given).orElseThrow(() ->
                new IllegalArgumentException(setting + " has a location that"
                        + " is neither a cloud region this release knows nor"
                        + " a country's two-letter code. For a newer region,"
                        + " add <region>=<country> to " + LOCATIONS));
    }

    /**
     * Reads a location, if it is one.
     *
     * @param value the location, as given
     * @param given the locations as declared, by name
     * @return the location; empty if it isn't one
     */
    private static Optional<Location> known(String value,
            Map<String, String> given)
    {
        String name = lower(value);
        Optional<String> country = CloudRegions.country(name);
        if (country.isPresent())
        {
            return Optional.of(new Location(name, country.get()));
        }
        String code = name.toUpperCase(Locale.ROOT);
        if (COUNTRIES.contains(code))
        {
            return Optional.of(new Location(code, code));
        }
        String declared = given.getOrDefault(name, "")
                .toUpperCase(Locale.ROOT);
        return COUNTRIES.contains(declared)
                ? Optional.of(new Location(name, declared))
                : Optional.empty();
    }

    /**
     * A list setting's values, given whole ({@code a,b}) or by index.
     *
     * @param settings the settings
     * @param name     the list's name
     * @return the values, blanks left out
     */
    private static List<String> list(Map<String, String> settings,
            String name)
    {
        List<String> values = new ArrayList<>();
        settings.forEach((key, value) ->
        {
            if (value != null && (key.equals(name)
                    || key.startsWith(name + "[")))
            {
                Arrays.stream(value.split(",")).map(String::strip)
                        .filter(each -> !each.isEmpty())
                        .forEach(values::add);
            }
        });
        return values;
    }

    /**
     * A value in lower case, without the blanks around it.
     *
     * @param value the value
     * @return it
     */
    private static String lower(String value)
    {
        return value.strip().toLowerCase(Locale.ROOT);
    }

    /**
     * A destination and where the settings, or the provider, tell it is.
     *
     * @param id    the destination
     * @param told  its location; null if they don't tell
     * @param found whether the provider told it
     */
    private record Place(String id, Location told, boolean found)
    {
    }

    /**
     * Finds the destinations a node's settings name.
     *
     * @author Jonas Barnett
     * @since 0.1.0
     */
    private static final class Finder
    {

        /** The settings. */
        private final Map<String, String> settings;

        /** The locations as declared, for a newer region's country. */
        private final Map<String, String> given = new LinkedHashMap<>();

        /** The destination that stands for the AWS KMS. */
        static final String AWS_KMS = "aws-kms";

        /** What a provider can be asked, with the settings that name it. */
        private final Map<Question, Set<String>> questions =
                new LinkedHashMap<>();

        /** The destinations found, each with the settings that name it. */
        private final Map<Place, Set<String>> found = new LinkedHashMap<>();

        /**
         * Creates a finder.
         *
         * @param settings the settings, by canonical name
         */
        Finder(Map<String, String> settings)
        {
            this.settings = settings;
            for (String each : list(settings, LOCATIONS))
            {
                int equals = each.lastIndexOf('=');
                given.put(lower(each.substring(0, equals)),
                        each.substring(equals + 1).strip());
            }
        }

        /**
         * Finds them.
         *
         * @return each destination, with the settings that name it
         */
        Map<Place, Set<String>> find()
        {
            add(CLUSTER, null, LOCATIONS + " (" + CLUSTER + ")");
            settings.forEach((name, value) ->
            {
                if (value != null && !value.isBlank()
                        && names(name, lower(value)))
                {
                    // A login may hold any text, a URI's included.
                    look(name, JAAS.matcher(lower(value)).replaceAll(""));
                }
            });
            keys();
            intakeBucket();
            return found;
        }

        /**
         * What a provider can be asked of what was found.
         *
         * @return each question, with the settings that name what it is
         *         about; to be read after {@link #find()}
         */
        Map<Question, Set<String>> questions()
        {
            return questions;
        }

        /**
         * Adds a question.
         *
         * @param question the question
         * @param name     the setting that names what it is about
         */
        private void ask(Question question, String name)
        {
            questions.computeIfAbsent(question,
                    each -> new LinkedHashSet<>()).add(name);
        }

        /**
         * Whether an endpoint is AWS's own, such as a private endpoint
         * of a service, or none is set.
         *
         * @param endpoint the endpoint; null or blank if unset
         * @return true if AWS answers there
         */
        private static boolean aws(String endpoint)
        {
            return endpoint == null || endpoint.isBlank()
                    || lower(endpoint).matches("^https?://[^/?#]*"
                            + "\\.amazonaws\\.com(\\.cn)?(:[0-9]+)?(/.*)?$");
        }

        /**
         * Text, or null if it is blank.
         *
         * @param text the text; may be null
         * @return it
         */
        private static String orNull(String text)
        {
            return text == null || text.isBlank() ? null : text.strip();
        }

        /**
         * Whether a setting may name a destination. A secret doesn't,
         * unless it is a connection string, or a URI from its start: a
         * token's endpoint has a secret's name.
         *
         * @param name  the setting
         * @param value its value, in lower case
         * @return true if it may
         */
        private static boolean names(String name, String value)
        {
            return NOT_DESTINATIONS.stream().noneMatch(name::startsWith)
                    && !ComplianceRules.revocationAddress(name)
                    && (SIGN_IN.stream().noneMatch(name::startsWith)
                            || IDENTITY_PROVIDER.matcher(name).find())
                    && (!SettingsView.secret(name)
                            || name.contains("connection")
                            || value.matches("^[a-z][a-z0-9+.-]*://.*"));
        }

        /**
         * Finds the destinations in one setting.
         *
         * @param name  the setting
         * @param value its value, in lower case
         */
        private void look(String name, String value)
        {
            Matcher jdbc = JDBC.matcher(value);
            if (jdbc.find())
            {
                hosts(name, jdbc.group(1));
                return;
            }
            if (value.startsWith("jdbc:"))
            {
                add("jdbc", null, name);
                return;
            }
            Matcher component = CAMEL.matcher(value);
            boolean camel = component.find();
            String rest = camel ? value.substring(component.end()) : value;
            Matcher uri = URI.matcher(rest);
            boolean any = false;
            while (uri.find())
            {
                any = true;
                authority(name, uri.group(1), uri.group(2));
            }
            Matcher arn = ARN.matcher(rest);
            while (arn.find())
            {
                if (!Set.of("iam", "sts").contains(arn.group(1)))
                {
                    add(arn.group(), arn.group(2), name);
                    any = true;
                    if (ACCESS_POINT.matcher(arn.group()).matches())
                    {
                        ask(new Question(Kind.S3_ACCESS_POINT, arn.group(),
                                arn.group(), orNull(arn.group(2)), null,
                                null), name);
                    }
                }
            }
            Matcher gcp = GCP_LOCATION.matcher(value);
            if (gcp.find())
            {
                add("gcp:" + gcp.group(1), gcp.group(1), name);
            }
            Matcher azure = AZURE_ACCOUNT.matcher(value);
            if (azure.find() && !any)
            {
                host(name, azure.group(1) + ".blob.core.windows.net");
            }
            if (name.endsWith(".host") || name.endsWith(".addresses")
                    || name.equals("camel.component.kafka.brokers")
                    || name.endsWith(".endpoint") && !any)
            {
                hosts(name, value);
            }
            if (camel)
            {
                camel(name, component.group(1), rest, any);
            }
            else if (name.endsWith(".uri") && !any)
            {
                add(value.split("[:/?]")[0], null, name);
            }
        }

        /**
         * Finds the destination of a URI.
         *
         * @param name      the setting it is in
         * @param scheme    its scheme
         * @param authority its authority: a bucket, or a host and port
         */
        private void authority(String name, String scheme, String authority)
        {
            if (LOCAL_SCHEMES.contains(scheme) || authority.isEmpty())
            {
                return;
            }
            if (S3.contains(scheme))
            {
                // Behind an endpoint of its own, a bucket is where that
                // endpoint is, which is a setting too; and behind an
                // access point, where that leads.
                String endpoint = beside(name, "s3.endpoint");
                if (aws(endpoint) && beside(name, StoreVersioning
                        .ACCESS_POINTS + authority) == null)
                {
                    String region = beside(name, "client.region");
                    add("s3://" + authority, region, name);
                    ask(new Question(Kind.S3_BUCKET, "s3://" + authority,
                            authority, region, endpoint, login(
                                    beside(name, "s3.access-key-id"),
                                    beside(name, "s3.secret-access-key"),
                                    beside(name, "s3.session-token"))),
                            name);
                }
            }
            else if ("gs".equals(scheme))
            {
                gcs(authority, beside(name, "gcs.service.host"), name);
            }
            else
            {
                host(name, authority);
            }
        }

        /**
         * Finds the destination of a Camel endpoint URI.
         *
         * @param name      the setting
         * @param component the URI's component
         * @param rest      what follows it, in lower case
         * @param any       whether a URI or ARN in its options named one
         */
        private void camel(String name, String component, String rest,
                boolean any)
        {
            Map<String, String> options = ComplianceRules.options(rest);
            switch (component)
            {
                case "kafka" ->
                {
                    String brokers = options.get("brokers");
                    if (brokers != null)
                    {
                        hosts(name, brokers);
                    }
                    else if (!settings.containsKey(
                            "camel.component.kafka.brokers"))
                    {
                        add(component, null, name);
                    }
                }
                case "azure-eventhubs" ->
                {
                    if (!any)
                    {
                        host(name, rest.split("[/?]")[0]
                                + ".servicebus.windows.net");
                    }
                }
                case "aws2-sqs", "google-pubsub", "azure-servicebus" ->
                {
                    if (!any)
                    {
                        add(component, options.get("region"), name);
                    }
                }
                default ->
                {
                    // Inside the process, or its broker is a setting of
                    // its own.
                }
            }
        }

        /**
         * Finds a Google Cloud Storage bucket. One behind another host,
         * as a test's is, isn't asked about.
         *
         * @param bucket the bucket
         * @param host   the service's host; null for Google's own
         * @param name   the setting that names it
         */
        private void gcs(String bucket, String host, String name)
        {
            add("gs://" + bucket, null, name);
            if (host == null)
            {
                ask(new Question(Kind.GCS_BUCKET, "gs://" + bucket, bucket,
                        null, null, null), name);
            }
        }

        /**
         * A login set beside a bucket.
         *
         * @param id     the access key's ID; null if unset
         * @param secret the secret key; null if unset
         * @param token  the session's token; null if unset
         * @return the login; null for the node's own
         */
        private static Login login(String id, String secret, String token)
        {
            return id == null || secret == null ? null
                    : new Login(id, secret, token);
        }

        /**
         * Finds the AWS KMS, which key aliases don't name, and the keys to
         * ask it about.
         */
        private void keys()
        {
            String endpoint = settings.get("sdh.crypto.aws.endpoint");
            for (String role : List.of("wrap", "sign"))
            {
                String provider = "sdh.crypto." + role + "-provider";
                String region = settings.get("sdh.crypto.aws.region");
                if ("aws-kms".equalsIgnoreCase(settings.getOrDefault(
                        provider, "").strip())
                        && settings.getOrDefault("sdh.crypto.aws.endpoint",
                                "").isBlank())
                {
                    add(AWS_KMS, region, region == null ? provider
                            : "sdh.crypto.aws.region");
                }
                if (AWS_KMS.equalsIgnoreCase(settings.getOrDefault(
                        provider, "").strip()) && aws(endpoint))
                {
                    keys("wrap".equals(role) ? WRAP_KEY : SIGN_KEY,
                            orNull(region), orNull(endpoint));
                }
            }
        }

        /**
         * Finds the AWS KMS keys the settings name. Unlike a host's, a
         * key's name has capitals that count.
         *
         * @param names    the settings that name them
         * @param region   the region they are asked in; null for the
         *                 node's own
         * @param endpoint the KMS's endpoint; null for its own
         */
        private void keys(Pattern names, String region, String endpoint)
        {
            settings.forEach((name, value) ->
            {
                if (value == null || !name.startsWith("sdh.")
                        || !names.matcher(name).find())
                {
                    return;
                }
                for (String each : value.split(","))
                {
                    if (!each.isBlank())
                    {
                        ask(new Question(Kind.KMS_KEY, lower(each),
                                each.strip(), region, endpoint, null),
                                name);
                    }
                }
            });
        }

        /** Finds the bucket a landing node lists, named without a URI. */
        private void intakeBucket()
        {
            String base = "sdh.landing.source.bucket.";
            String bucket = settings.getOrDefault(base + "name", "");
            String type = lower(settings.getOrDefault(
                    "sdh.landing.source.type", ""));
            String endpoint = orNull(settings.get(base + "endpoint"));
            if (bucket.isBlank())
            {
                return;
            }
            if ("s3".equals(type) && aws(endpoint))
            {
                String region = orNull(settings.get(base + "region"));
                add("s3://" + lower(bucket), region, base + "name");
                ask(new Question(Kind.S3_BUCKET, "s3://" + lower(bucket),
                        lower(bucket), region, endpoint, login(
                                orNull(settings.get(base + "access-key-id")),
                                orNull(settings.get(base
                                        + "secret-access-key")), null)),
                        base + "name");
            }
            else if ("gcs".equals(type) && endpoint == null)
            {
                gcs(lower(bucket), null, base + "name");
            }
        }

        /**
         * A file IO's property set beside a table store's location: in the
         * same map, or in {@code properties}.
         *
         * @param name     the location's setting
         * @param property the property, such as {@code client.region}
         * @return its value; null if unset or blank
         */
        private String beside(String name, String property)
        {
            String parent = name.substring(0, name.lastIndexOf('.') + 1);
            for (String at : List.of(parent + property,
                    parent + "properties." + property,
                    parent + "properties[" + property + "]",
                    parent.replaceFirst("\\.$", "") + "[" + property + "]"))
            {
                String value = settings.get(at);
                if (value != null && !value.isBlank())
                {
                    return value;
                }
            }
            return null;
        }

        /**
         * Adds every host of a comma-separated list.
         *
         * @param name  the setting
         * @param hosts the hosts, each with or without a port
         */
        private void hosts(String name, String hosts)
        {
            for (String each : hosts.split(","))
            {
                if (!each.isBlank())
                {
                    host(name, each.strip());
                }
            }
        }

        /**
         * Adds a host. The node itself is left out: it is where the
         * cluster is.
         *
         * @param name      the setting
         * @param authority the host, with or without a login and a port
         */
        private void host(String name, String authority)
        {
            String host = authority.substring(authority.lastIndexOf('@') + 1);
            host = host.startsWith("[") ? host.replaceFirst("\\].*$", "")
                    .substring(1) : host.replaceFirst(":[0-9]*$", "");
            if (host.isEmpty() || host.equals("localhost")
                    || host.equals("::1") || host.startsWith("127."))
            {
                return;
            }
            add(host, CloudRegions.inHost(host).orElse(null), name);
        }

        /**
         * Adds a destination.
         *
         * @param id     the destination
         * @param region the region the settings tell; null if they don't
         * @param name   the setting that names it
         */
        private void add(String id, String region, String name)
        {
            found.computeIfAbsent(new Place(id, region == null ? null
                    : known(region, given).orElse(null), false),
                    place -> new LinkedHashSet<>()).add(name);
        }
    }
}
