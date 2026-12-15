/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.harness.sandbox;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sdh.healthcare.connector.harness.Harness;
import com.sdh.healthcare.connector.harness.HarnessFailure;
import com.sdh.healthcare.connector.harness.Reply;
import com.sdh.healthcare.connector.harness.Target;
import com.sdh.healthcare.connector.harness.TestIssuer;
import com.sdh.healthcare.connector.harness.kube.DatabaseBackups;
import com.sdh.healthcare.connector.harness.kube.Kubectl;
import com.sdh.healthcare.connector.harness.kube.PortForward;
import com.sdh.healthcare.connector.harness.kube.Workers;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;

/**
 * The harness's second level (CONTROL-API-DESIGN.md §14, step H2): the
 * sandbox's own pipeline for the harness, {@code harness}, as {@code
 * scripts/sandbox.sh harness-up} deploys it in the minikube cluster: the
 * customer images, each stage's Deployment and control Deployment from its
 * README, one pod each, on the sandbox's shared services.
 *
 * <p>The control APIs and the store are reached through port-forwards
 * (the sandbox has no ingress); pushes are sent from the producer pod, as
 * {@code sandbox.sh push} sends them, with its client certificate. A
 * service is cut off by pausing its containers on their node, and a
 * stage's workers are restarted or killed by deleting their pods. The
 * tokens are signed with the harness issuer's key, kept in the sandbox's
 * state directory, whose key set a pod in the namespace serves.
 *
 * <p>The pipeline has a database and buckets of its own, apart from the
 * demo pipelines' (HIPAA.md §11.4, L3), so the restore scenario runs here:
 * the buckets' versioning is turned on at the start, with the sandbox's
 * admin key, and the database is backed up and restored whole in the
 * Postgres pod, as on the AWS PoC.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class SandboxTarget implements Target
{

    /** The pipeline's name: its intake, namespace and keys. */
    static final String PIPELINE = "harness";

    /** Its namespace. */
    static final String NAMESPACE = "sdh-" + PIPELINE;

    /** The shared services' namespace. */
    static final String INFRA = "sdh-infra";

    /** The pipeline's database ({@code sandbox.sh pipeline_database}). */
    static final String DATABASE = "sdh_" + PIPELINE;

    /** Its bucket for landed items ({@code sandbox.sh pipeline_bucket}). */
    static final String BRONZE = "sdh-" + PIPELINE + "-bronze";

    /** Its bucket for records. */
    static final String SILVER = "sdh-" + PIPELINE + "-silver";

    /** The store's key that may turn versioning on. */
    static final String ADMIN = "sandbox-admin";

    /** The control APIs' Deployments. */
    static final List<String> CONTROLS = List.of("sdh-control-landing",
            "sdh-control-split", "sdh-control-convert");

    /** Each stage's workers' {@code app} label, and its role in state. */
    static final Map<String, String> WORKERS = Map.of(LANDING, "landing",
            SPLIT, "splitter", CONVERT, "convert");

    /** Each service's pods, which are paused to cut it off. */
    static final Map<Dependency, List<String>> PODS = Map.of(
            Dependency.DATABASE, List.of("postgres-0"),
            Dependency.BROKER, List.of("kafka-0", "kafka-1", "kafka-2"),
            Dependency.STORE, List.of("seaweedfs-0"),
            Dependency.KMS, List.of("vault-0"));

    /** A key of the harness pipeline's own, as a stage names it. */
    private static final Pattern OWN_KEY = Pattern.compile(
            Pattern.quote(PIPELINE) + "-[a-z0-9-]+");

    /** Reads the cluster's answers. */
    private static final ObjectMapper JSON = new ObjectMapper();

    /** The cluster. */
    private final Kubectl kubectl;

    /** The stages' worker pods. */
    private final Workers workers;

    /** The sandbox's state directory. */
    private final Path state;

    /** The tokens' issuer. */
    private final TestIssuer issuer;

    /** Trusts the sandbox's CA. */
    private final SSLContext trust;

    /** Each stage's control API's forward. */
    private final Map<String, PortForward> controls = new LinkedHashMap<>();

    /** The store's forward. */
    private final PortForward store;

    /** The containers paused, by service: node, then container ID. */
    private final Map<Dependency, List<String[]>> paused =
            new LinkedHashMap<>();

    /** Every secret the stages were given. */
    private final Set<String> secrets = new HashSet<>();

    /** Backs up and restores the pipeline's database. */
    private final DatabaseBackups backups;

    /** Whether the buckets keep object versions. */
    private final boolean versioned;

    /**
     * Reaches the harness pipeline, which {@code sandbox.sh harness-up}
     * has deployed.
     *
     * @param state   the sandbox's state directory
     * @param profile the cluster's minikube profile
     * @throws Exception if it can't be reached
     */
    public SandboxTarget(Path state, String profile) throws Exception
    {
        this.state = state;
        kubectl = Kubectl.minikube(profile);
        workers = new Workers(kubectl, NAMESPACE, WORKERS);
        backups = new DatabaseBackups(kubectl, NAMESPACE, DATABASE, CONTROLS);
        Path keys = state.resolve("keys");
        issuer = TestIssuer.signingWith(keys.resolve(PIPELINE
                + "-issuer.pem"), keys.resolve(PIPELINE + "-issuer-jwks.json"));
        trust = trusting(state.resolve("pki").resolve("ca.crt"));
        for (String role : WORKERS.values())
        {
            for (String name : List.of("db-", "s3-", "vault-token-"))
            {
                secrets.add(secret(name + role + "-" + PIPELINE));
            }
        }
        secrets.add(secret("inbox-passphrase-" + PIPELINE));
        secrets.add(secret("convert-inbox-passphrase-" + PIPELINE));
        secrets.add(secret("s3-" + ADMIN));
        Harness.say("Forwarding to the harness pipeline's control APIs and"
                + " the store");
        for (String stage : stages())
        {
            controls.put(stage, new PortForward(kubectl, NAMESPACE,
                    "svc/sdh-control-" + stage, 8443));
        }
        store = new PortForward(kubectl, INFRA, "svc/seaweedfs", 8333);
        try (S3Client s3 = s3(ADMIN))
        {
            versioned = versioning(s3);
        }
    }

    /**
     * Turns on versioning in the pipeline's buckets, as a deployment must
     * for a restore (DEPLOYMENT.md), if the store can.
     *
     * @param s3 the store, as its admin
     * @return whether it could
     */
    private static boolean versioning(S3Client s3)
    {
        try
        {
            for (String bucket : List.of(BRONZE, SILVER))
            {
                s3.putBucketVersioning(request -> request.bucket(bucket)
                        .versioningConfiguration(configuration ->
                                configuration.status(
                                        BucketVersioningStatus.ENABLED)));
            }
            return true;
        }
        catch (S3Exception unsupported)
        {
            Harness.say("The store doesn't keep object versions ("
                    + unsupported.statusCode() + "): no restore scenario");
            return false;
        }
    }

    /**
     * A client of the store, through its forward, with a key of the
     * sandbox's.
     *
     * @param key the key's name, whose secret is in the state directory
     * @return the client
     * @throws IOException if the secret can't be read or the forward
     *                     isn't up
     */
    private S3Client s3(String key) throws IOException
    {
        return S3Client.builder()
                .endpointOverride(URI.create("http://127.0.0.1:"
                        + store.port()))
                .forcePathStyle(true).region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(key, secret("s3-" + key))))
                .build();
    }

    /**
     * A secret from the state directory.
     *
     * @param name its file's name
     * @return its value
     * @throws IOException if it can't be read
     */
    private String secret(String name) throws IOException
    {
        return Files.readString(state.resolve("secrets").resolve(name), UTF_8)
                .strip();
    }

    /**
     * A TLS context trusting a CA.
     *
     * @param ca its certificate, PEM
     * @return the context
     * @throws Exception if it can't be read
     */
    static SSLContext trusting(Path ca) throws Exception
    {
        KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
        store.load(null, null);
        try (InputStream in = Files.newInputStream(ca))
        {
            store.setCertificateEntry("sandbox-ca", CertificateFactory
                    .getInstance("X.509").generateCertificate(in));
        }
        TrustManagerFactory trust = TrustManagerFactory.getInstance(
                TrustManagerFactory.getDefaultAlgorithm());
        trust.init(store);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, trust.getTrustManagers(), null);
        return context;
    }

    @Override
    public String name()
    {
        return "sandbox";
    }

    @Override
    public List<String> stages()
    {
        return List.of(LANDING, SPLIT, CONVERT);
    }

    @Override
    public URI control(String stage)
    {
        try
        {
            return URI.create("https://127.0.0.1:" + controls.get(stage)
                    .port() + "/api/v1");
        }
        catch (IOException failure)
        {
            throw new IllegalStateException(failure.getMessage(), failure);
        }
    }

    @Override
    public SSLContext trust()
    {
        return trust;
    }

    @Override
    public TestIssuer issuer()
    {
        return issuer;
    }

    /**
     * Pushes from the producer pod with {@code curl}, as {@code sandbox.sh
     * push} does. A push that couldn't connect, as while the landing node
     * is down, is answered with status 0.
     */
    @Override
    public Reply pushTo(String resource, byte[] body,
            Map<String, String> headers) throws Exception
    {
        String path = "/intakes/" + PIPELINE + "/" + resource;
        List<String> curl = new ArrayList<>(List.of("-n", "sdh-producers",
                "exec", "-i", "deploy/producer", "--", "curl", "-sS", "-i",
                "--max-time", "60", "--cacert", "/etc/producer/ca.crt",
                "--cert", "/etc/producer/tls.crt", "--key",
                "/etc/producer/tls.key", "-H",
                "Content-Type: application/octet-stream", "-H", "Expect:"));
        headers.forEach((name, value) ->
        {
            curl.add("-H");
            curl.add(name + ": " + value);
        });
        curl.addAll(List.of("--data-binary", "@-", "https://landing."
                + NAMESPACE + ".svc:8443" + path));
        Kubectl.Result result = Kubectl.run(kubectl.command(curl.toArray(
                String[]::new)), body, Duration.ofSeconds(90));
        return response(path, result);
    }

    /**
     * The intake's answer, from {@code curl -i}'s output.
     *
     * @param path   the path pushed to
     * @param result what {@code curl} did
     * @return the answer; status 0 if there was none, with {@code curl}'s
     *         error as its body
     */
    static Reply response(String path, Kubectl.Result result)
    {
        String text = result.text();
        int end = text.indexOf("\r\n\r\n");
        if (!text.startsWith("HTTP/") || end < 0)
        {
            return new Reply("intake", "POST", path, "producer", 0, Map.of(),
                    result.errors().strip());
        }
        String[] lines = text.substring(0, end).split("\r\n");
        int status = Integer.parseInt(lines[0].split(" ")[1]);
        Map<String, List<String>> headers = new LinkedHashMap<>();
        for (int index = 1; index < lines.length; index++)
        {
            int colon = lines[index].indexOf(':');
            if (colon > 0)
            {
                headers.computeIfAbsent(lines[index].substring(0, colon)
                        .strip().toLowerCase(Locale.ROOT),
                        name -> new ArrayList<>())
                        .add(lines[index].substring(colon + 1).strip());
            }
        }
        return new Reply("intake", "POST", path, "producer", status, headers,
                text.substring(end + 4));
    }

    /**
     * Pauses the service's containers on their nodes: connections to it
     * hang, as in an outage, and nothing in it is lost.
     */
    @Override
    public void cut(Dependency dependency) throws Exception
    {
        List<String[]> containers = new ArrayList<>();
        for (String pod : PODS.get(dependency))
        {
            JsonNode found = JSON.readTree(kubectl.kubectl("-n", INFRA, "get",
                    "pod", pod, "-o", "json"));
            String node = found.path("spec").path("nodeName").asText();
            for (JsonNode container : found.path("status")
                    .path("containerStatuses"))
            {
                String id = container.path("containerID").asText();
                containers.add(new String[] {node, id});
            }
        }
        paused.put(dependency, containers);
        for (String[] container : containers)
        {
            kubectl.ssh(container[0], runtime(container[1], true));
        }
    }

    @Override
    public void restore(Dependency dependency) throws Exception
    {
        List<String[]> containers = paused.remove(dependency);
        if (containers == null)
        {
            return;
        }
        for (String[] container : containers)
        {
            kubectl.ssh(container[0], runtime(container[1], false));
        }
    }

    /**
     * The node's command that pauses or resumes a container.
     *
     * @param id    the container, as Kubernetes names it ({@code
     *              docker://...} or {@code containerd://...})
     * @param pause whether to pause it
     * @return the command
     */
    static String runtime(String id, boolean pause)
    {
        String bare = id.substring(id.indexOf("://") + 3);
        if (!bare.matches("[0-9a-f]{12,64}"))
        {
            throw new IllegalArgumentException("Not a container ID: " + id);
        }
        if (id.startsWith("docker://"))
        {
            return "sudo docker " + (pause ? "pause " : "unpause ") + bare;
        }
        if (id.startsWith("containerd://"))
        {
            return "sudo ctr -n k8s.io task " + (pause ? "pause " : "resume ")
                    + bare;
        }
        throw new IllegalArgumentException("No pause for " + id);
    }

    @Override
    public boolean restartWorkers(String stage) throws Exception
    {
        return workers.restart(stage);
    }

    @Override
    public void kill(String stage) throws Exception
    {
        workers.kill(stage);
    }

    /**
     * The sandbox's harness pipeline counts one-minute periods every 15
     * seconds, and its landing node closes them (scripts/sandbox.sh).
     *
     * @return true
     */
    @Override
    public boolean closesPeriods()
    {
        return true;
    }

    @Override
    public boolean restores()
    {
        return versioned;
    }

    /**
     * The sandbox's pipelines share one database, the landing nodes'
     * tables in {@code public}, so its stages take up no pipeline purges.
     *
     * @return false
     */
    @Override
    public boolean pipelinePurges()
    {
        return false;
    }

    @Override
    public String backUpDatabase() throws Exception
    {
        return backups.backUp();
    }

    @Override
    public void restoreDatabase(String backup) throws Exception
    {
        backups.restore(backup);
        // Their forwards ended with their pods, and may have attached to
        // the new ones before they served: started again on them.
        for (PortForward forward : controls.values())
        {
            forward.reconnect();
        }
    }

    /**
     * The forwards are left as they are: no control API comes back for
     * them to reach.
     */
    @Override
    public List<String> restoreDatabaseKeysGone(String backup)
            throws Exception
    {
        return backups.restoreRefused(backup);
    }

    @Override
    public void stopWorkers(String stage) throws Exception
    {
        workers.stop(stage);
    }

    @Override
    public String kek(String stage)
    {
        return PIPELINE + (stage.equals(LANDING) ? "-landed-items"
                : "-records");
    }

    /**
     * The harness pipeline's keys are its own, and {@code sandbox.sh up}
     * makes any that are missing again.
     */
    @Override
    public boolean destroysKeys()
    {
        return true;
    }

    /**
     * Destroys transit keys in the sandbox's Vault, as root: each allowed
     * deletion, then deleted. Only the harness pipeline's own.
     */
    @Override
    public void destroyKeys(Collection<String> keks) throws Exception
    {
        StringBuilder script = new StringBuilder(
                "read -r VAULT_TOKEN; export VAULT_TOKEN; set -e;");
        for (String kek : keks)
        {
            HarnessFailure.check(OWN_KEY.matcher(kek).matches(),
                    "Not the harness pipeline's own key: " + kek);
            script.append(" vault write -f transit/keys/").append(kek)
                    .append("/config deletion_allowed=true >/dev/null;")
                    .append(" vault delete transit/keys/").append(kek)
                    .append(" >/dev/null;");
        }
        kubectl.given((secret("vault-root-token") + "\n").getBytes(UTF_8),
                "-n", INFRA, "exec", "-i", "vault-0", "--", "sh", "-c",
                script.toString());
    }

    @Override
    public String otherKek(String stage)
    {
        return kek(stage) + "-2";
    }

    @Override
    public Set<String> secrets()
    {
        return Set.copyOf(secrets);
    }

    /** Lists the store as the stage itself may, with its own key. */
    @Override
    public List<String> stored(String stage) throws Exception
    {
        String bucket = bucket(stage);
        String prefix = prefix(stage);
        List<String> keys = new ArrayList<>();
        try (S3Client s3 = s3(WORKERS.get(stage) + "-" + PIPELINE))
        {
            s3.listObjectsV2Paginator(request -> request.bucket(bucket)
                    .prefix(prefix)).contents().stream().map(S3Object::key)
                    .filter(Target::notControlLog)
                    .forEach(keys::add);
        }
        return keys;
    }

    /**
     * The bucket a stage's tables are in.
     *
     * @param stage the stage
     * @return it
     */
    private static String bucket(String stage)
    {
        return stage.equals(LANDING) ? BRONZE : SILVER;
    }

    /**
     * The prefix of a stage's tables in their bucket.
     *
     * @param stage the stage
     * @return it
     */
    private static String prefix(String stage)
    {
        return switch (stage)
        {
            case LANDING -> "warehouse/" + PIPELINE + "_landing/";
            case SPLIT -> "warehouse/" + PIPELINE + "/split_records";
            default -> "warehouse/" + PIPELINE + "/records";
        };
    }

    /** Restores any service left cut off, and ends the forwards. */
    @Override
    public void close()
    {
        for (Dependency dependency : List.copyOf(paused.keySet()))
        {
            try
            {
                restore(dependency);
            }
            catch (Exception failure)
            {
                Harness.say("Couldn't restore " + dependency + ": "
                        + failure.getMessage());
            }
        }
        controls.values().forEach(PortForward::close);
        store.close();
        issuer.close();
    }
}
