/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;

/**
 * The reference manifests in {@code deploy/reference/k8s} (KNOWN-GAPS.md
 * §8): what they deploy agrees with the reference settings beside them, as
 * those settings are checked by {@link ReferenceConfigurationTest}. Every
 * value they leave to the deployment is in {@code values.env}, each stage's
 * Secrets hold the files and variables its settings read, each pod runs as
 * its stage's service account with a disruption budget and a spread, KEDA
 * scales each stage on the topic and group it reads, and the network
 * policies select the pods. With {@code kubectl} and {@code envsubst} on
 * the path, the example values render and build.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ReferenceManifestsTest
{

    /** The reference settings and their manifests' folder. */
    static final Path REFERENCE =
            ReferenceConfigurationTest.ROOT.resolve("deploy/reference");

    /** The manifests. */
    static final Path K8S = REFERENCE.resolve("k8s");

    /** The stages, as their settings files and Secrets name them. */
    static final List<String> STAGES =
            List.of("landing", "splitter", "convert", "transform");

    /** A deployment's own value in a file, as {@code ${NAME}}. */
    static final Pattern PLACEHOLDER =
            Pattern.compile("\\$\\{([A-Z][A-Z0-9_]*)\\}");

    /** A file a stage's settings name in its keys Secret. */
    static final Pattern SECRET_FILE =
            Pattern.compile("/run/secrets/([a-z0-9.-]+)");

    /** A variable a stage's settings read from its environment Secret. */
    static final Pattern SECRET_ENV = Pattern.compile(
            "\\$\\{(SDH_[A-Z0-9_]+)\\}|\\{\\{env:(SDH_[A-Z0-9_]+)\\}\\}");

    /** An entry of one of {@code secrets.sh}'s tables. */
    static final Pattern TABLE_ENTRY =
            Pattern.compile("\\[([a-z]+)\\]=\"([^\"]*)\"");

    /** A Kafka input's topic and consumer group, in a stage's settings. */
    static final Pattern KAFKA_INPUT = Pattern.compile(
            "kafka:([^?\"]+)\\?[^\"]*groupId=([^&\"]+)");

    /** The network policies the kustomization deletes, by name. */
    static final Pattern DELETED = Pattern.compile(
            "\\$patch: delete[^{]*kind: NetworkPolicy\\s+"
                    + "metadata: \\{ name: ([a-z-]+)");

    /** The inbox key's passphrase, which a stage with an inbox reads. */
    static final String INBOX_PASSPHRASE = "SDH_CRYPTO_KEYS_INBOX_PASSPHRASE";

    /** Creates the tests; JUnit runs each test on a new instance. */
    ReferenceManifestsTest()
    {
    }

    /**
     * Every {@code ${...}} the manifests and settings leave to the
     * deployment, other than a stage's own {@code SDH_} settings, has a
     * value in {@code values.env}, and every value there is used.
     *
     * @throws IOException if a file can't be read
     */
    @Test
    void everyPlaceholderHasAValueAndEveryValueIsUsed() throws IOException
    {
        Set<String> used = new TreeSet<>();
        for (String text : rendered())
        {
            // Not the comments, which name the values of other layouts too.
            Matcher m = PLACEHOLDER.matcher(
                    text.replaceAll("(?m)^\\s*#.*$", ""));
            while (m.find())
            {
                if (!m.group(1).startsWith("SDH_"))
                {
                    used.add(m.group(1));
                }
            }
        }
        Set<String> named = values().keySet();

        assertThat(named).containsAll(used);
        // WSTL_SET is render.sh's own: the file it copies in.
        assertThat(used).containsAll(named.stream()
                .filter(name -> !"WSTL_SET".equals(name)).toList());
    }

    /**
     * A stage's keys Secret holds exactly the files its settings name
     * under {@code /run/secrets}, and its environment Secret exactly the
     * variables they read, with the inbox key's passphrase where it has
     * an inbox.
     *
     * @param stage the stage, as its settings file and Secrets name it
     * @throws IOException if a file can't be read
     */
    @ParameterizedTest
    @ValueSource(strings = {"landing", "splitter", "convert", "transform"})
    void eachStagesSecretsHoldWhatItsSettingsRead(String stage)
            throws IOException
    {
        String settings = Files.readString(
                REFERENCE.resolve(stage + "-application.yml"));
        Set<String> files = new TreeSet<>(matches(SECRET_FILE, settings));
        Set<String> env = new TreeSet<>(matches(SECRET_ENV, settings));
        if (settings.contains("      inbox: {"))
        {
            env.add(INBOX_PASSPHRASE);
        }
        Set<String> keys = new TreeSet<>(words(table("KEY_FILES").get(stage)));
        keys.addAll(words(variable("CA_FILES")));

        assertThat(keys).isEqualTo(files);
        assertThat(new TreeSet<>(words(table("ENV_KEYS").get(stage))))
                .isEqualTo(env);
    }

    /**
     * Each Deployment runs as its stage's service account, with no API
     * token, no service links, no root and no writable root file system;
     * asks for the memory it is limited to; is spread over nodes and zones;
     * has a disruption budget; a control API has the priority class above
     * the workers; and refers only to Secrets {@code
     * secrets.sh} makes and ConfigMaps the kustomization makes.
     *
     * @throws IOException if a file can't be read
     */
    @Test
    @SuppressWarnings("unchecked")
    void everyPodRunsAsItsStageWithABudgetAndASpread() throws IOException
    {
        List<Map<String, Object>> docs = manifests();
        Set<String> accounts = names(docs, "ServiceAccount");
        Set<String> secrets = secretNames();
        Set<String> configMaps = configMapNames();
        List<Map<String, Object>> deployments = of(docs, "Deployment");
        assertThat(deployments).hasSize(8);
        for (Map<String, Object> d : deployments)
        {
            String name = name(d);
            Map<String, Object> spec = map(d, "spec");
            Map<String, Object> labels =
                    map(map(spec, "selector"), "matchLabels");
            Map<String, Object> pod = map(map(spec, "template"), "spec");

            assertThat(accounts).as(name)
                    .contains((String) pod.get("serviceAccountName"));
            // A control API comes before the workers when the nodes are
            // full (priority-class.yaml); a worker has the default.
            if (name.startsWith("sdh-control-"))
            {
                assertThat(of(docs, "PriorityClass")).as(name)
                        .anySatisfy(p -> assertThat(name(p)).isEqualTo(
                                pod.get("priorityClassName")))
                        .allSatisfy(p -> assertThat(((Number) p.get(
                                "value")).intValue()).isPositive());
            }
            else
            {
                assertThat(pod).as(name)
                        .doesNotContainKey("priorityClassName");
            }
            assertThat(pod).as(name)
                    .containsEntry("automountServiceAccountToken", false)
                    .containsEntry("enableServiceLinks", false);
            assertThat(map(pod, "securityContext")).as(name)
                    .containsEntry("runAsNonRoot", true);
            List<Map<String, Object>> spread = (List<Map<String, Object>>)
                    pod.get("topologySpreadConstraints");
            assertThat(spread).as(name).extracting(
                    c -> c.get("topologyKey")).containsExactlyInAnyOrder(
                            "kubernetes.io/hostname",
                            "topology.kubernetes.io/zone");
            assertThat(spread).as(name).allSatisfy(c -> assertThat(
                    map(map(c, "labelSelector"), "matchLabels"))
                    .isEqualTo(labels));
            assertThat(of(docs, "PodDisruptionBudget")).as(name)
                    .anySatisfy(b -> assertThat(map(map(map(b, "spec"),
                            "selector"), "matchLabels")).isEqualTo(labels));
            for (Map<String, Object> c : (List<Map<String, Object>>) pod
                    .get("containers"))
            {
                Map<String, Object> security = map(c, "securityContext");
                assertThat(security).as(name)
                        .containsEntry("readOnlyRootFilesystem", true)
                        .containsEntry("allowPrivilegeEscalation", false);
                assertThat(map(security, "capabilities").get("drop"))
                        .as(name).isEqualTo(List.of("ALL"));
                Map<String, Object> resources = map(c, "resources");
                assertThat(map(resources, "limits").get("memory")).as(name)
                        .isNotNull()
                        .isEqualTo(map(resources, "requests").get("memory"));
                for (Map<String, Object> from
                        : (List<Map<String, Object>>) c.get("envFrom"))
                {
                    assertThat(secrets).as(name).contains(
                            (String) map(from, "secretRef").get("name"));
                }
            }
            for (Map<String, Object> v
                    : (List<Map<String, Object>>) pod.get("volumes"))
            {
                if (v.containsKey("secret"))
                {
                    assertThat(secrets).as(name).contains(
                            (String) map(v, "secret").get("secretName"));
                }
                if (v.containsKey("configMap"))
                {
                    assertThat(configMaps).as(name).contains(
                            (String) map(v, "configMap").get("name"));
                }
            }
        }
    }

    /**
     * KEDA scales the split, convert and transform stages, never below one
     * pod, on the topic and consumer group each one's settings read, and
     * their Deployments leave the replicas to it; the landing node is never
     * scaled.
     *
     * @throws IOException if a file can't be read
     */
    @Test
    @SuppressWarnings("unchecked")
    void kedaScalesEachStageOnTheInputItReads() throws IOException
    {
        List<Map<String, Object>> docs = manifests();
        Map<String, Map<String, Object>> deployments = new LinkedHashMap<>();
        for (Map<String, Object> d : of(docs, "Deployment"))
        {
            deployments.put(name(d), d);
        }
        Map<String, String> values = values();
        Set<String> scaled = new TreeSet<>();
        for (Map<String, Object> s : of(docs, "ScaledObject"))
        {
            Map<String, Object> spec = map(s, "spec");
            String target = (String) map(spec, "scaleTargetRef").get("name");
            String settings = fill(Files.readString(
                    REFERENCE.resolve(target + "-application.yml")), values);
            List<String> input = new ArrayList<>();
            Matcher m = KAFKA_INPUT.matcher(settings);
            while (m.find())
            {
                input.add(m.group(1) + " " + m.group(2));
            }
            Map<String, Object> trigger = map(
                    ((List<Map<String, Object>>) spec.get("triggers")).get(0),
                    "metadata");

            assertThat(deployments).containsKey(target);
            assertThat(map(deployments.get(target), "spec"))
                    .doesNotContainKey("replicas");
            assertThat((Integer) spec.get("minReplicaCount")).isOne();
            assertThat(input).containsExactly(trigger.get("topic") + " "
                    + trigger.get("consumerGroup"));
            assertThat(trigger.get("bootstrapServers"))
                    .isEqualTo(values.get("KAFKA_BROKERS"));
            scaled.add(target);
        }

        assertThat(scaled).containsExactly("convert", "splitter",
                "transform");
        assertThat(map(deployments.get("landing-" + values.get("INTAKE")),
                "spec")).containsEntry("replicas", 2);
    }

    /**
     * The network policies select the pods by the labels they have: the
     * control ingress's, each stage's control pods; the landing node's,
     * its pods.
     *
     * @throws IOException if a file can't be read
     */
    @Test
    @SuppressWarnings("unchecked")
    void theNetworkPoliciesSelectThePods() throws IOException
    {
        List<Map<String, Object>> docs = manifests();
        Set<Object> apps = new HashSet<>();
        Set<Object> control = new HashSet<>();
        for (Map<String, Object> d : of(docs, "Deployment"))
        {
            Object app = map(map(map(d, "spec"), "selector"), "matchLabels")
                    .get("app");
            apps.add(app);
            if (name(d).startsWith("sdh-control-"))
            {
                control.add(app);
            }
        }
        List<Map<String, Object>> policies = yaml(fill(Files.readString(
                REFERENCE.resolve("network-policies.yaml")), values()));
        Set<Object> landing = new HashSet<>();
        Set<Object> ingress = new HashSet<>();
        for (Map<String, Object> p : policies)
        {
            Map<String, Object> selector = map(map(p, "spec"), "podSelector");
            if (selector.containsKey("matchLabels"))
            {
                Object app = map(selector, "matchLabels").get("app");
                if (app != null)
                {
                    landing.add(app);
                }
            }
            if ("control-from-ingress".equals(name(p)))
            {
                ingress.addAll((List<Object>) ((List<Map<String, Object>>)
                        selector.get("matchExpressions")).get(0)
                        .get("values"));
            }
        }

        assertThat(control).hasSize(4);
        assertThat(ingress).isEqualTo(control);
        assertThat(apps).containsAll(landing);
        assertThat(deleted()).isNotEmpty().allSatisfy(n -> assertThat(
                policies).extracting(ReferenceManifestsTest::name)
                .contains(n));
    }

    /**
     * With the example values, {@code render.sh} renders a pipeline that
     * {@code kubectl kustomize} builds, with nothing left unfilled but the
     * stages' own {@code SDH_} settings; and it refuses values that would
     * deploy something other than the settings say.
     *
     * @param work a folder for the renderings
     * @throws Exception if a file can't be written or a command run
     */
    @Test
    void theExampleValuesRenderAndBuild(@TempDir Path work) throws Exception
    {
        assumeTrue(onPath("kubectl") && onPath("envsubst")
                && onPath("bash"), "kubectl, envsubst and bash");
        Path set = Files.write(work.resolve("set.tar.gz"), new byte[] {31});
        String example = Files.readString(K8S.resolve("values.env"))
                .replaceAll("(?m)^WSTL_SET=.*$",
                        Matcher.quoteReplacement("WSTL_SET=" + set));
        Path good = Files.writeString(work.resolve("good.env"), example);
        Path bad = Files.writeString(work.resolve("bad.env"), example
                .replaceAll("(?m)^INTAKE=.*$", "INTAKE=other"));
        Path secret = Files.writeString(work.resolve("secret.env"),
                example + "SDH_LEASE_JDBC_PASSWORD=x\n");

        assertThat(run(work, "bash", K8S.resolve("render.sh").toString(),
                good.toString(), work.resolve("out").toString())).isZero();
        Path built = work.resolve("built.yaml");
        assertThat(new ProcessBuilder("kubectl", "kustomize",
                work.resolve("out").toString())
                .redirectOutput(built.toFile())
                .redirectError(ProcessBuilder.Redirect.DISCARD)
                .start().waitFor()).isZero();
        String text = Files.readString(built);
        assertThat(matches(PLACEHOLDER, text))
                .containsOnly("SDH_LEASE_JDBC_PASSWORD");
        assertThat(text).contains("namespace: sdh-claims",
                "name: transform-wstl-", "immutable: true")
                .doesNotContain("name: landing-to-source",
                        "name: push-to-landing");

        assertThat(run(work, "bash", K8S.resolve("render.sh").toString(),
                bad.toString(), work.resolve("bad").toString())).isEqualTo(2);
        assertThat(run(work, "bash", K8S.resolve("render.sh").toString(),
                secret.toString(), work.resolve("secret").toString()))
                .isEqualTo(2);
        assertThat(run(work, "bash", K8S.resolve("render.sh").toString(),
                good.toString(), work.resolve("out").toString()))
                .as("an existing folder").isEqualTo(2);
    }

    /**
     * With {@code WSTL_BUNDLE} instead of {@code WSTL_SET} and {@code
     * WSTL_DIGEST}, {@code render.sh} takes the set and its digest from the
     * bundle the WSTL set kit made; it refuses a tar that isn't one, and
     * both ways at once.
     *
     * @param work a folder for the bundles and renderings
     * @throws Exception if a file can't be written or a command run
     */
    @Test
    void aBundleGivesTheSetAndItsDigest(@TempDir Path work) throws Exception
    {
        assumeTrue(onPath("kubectl") && onPath("envsubst")
                && onPath("bash") && onPath("tar"),
                "kubectl, envsubst, bash and tar");
        String digest = "ab".repeat(32);
        Path parts = Files.createDirectories(work.resolve("parts"));
        Files.write(parts.resolve("set.tar.gz"), new byte[] {31, 7});
        Files.writeString(parts.resolve("set.digest"), digest
                + "  csv-lab-results@1\n");
        Files.writeString(parts.resolve("report.txt"), "Result: PASSED\n");
        Path bundle = work.resolve("set.wstlset");
        assertThat(run(parts, "tar", "-cf", bundle.toString(),
                "report.txt", "set.digest", "set.tar.gz")).isZero();
        Path other = work.resolve("other.wstlset");
        assertThat(run(parts, "tar", "-cf", other.toString(),
                "set.tar.gz")).isZero();
        String example = Files.readString(K8S.resolve("values.env"))
                .replaceAll("(?m)^WSTL_SET=.*\n", "")
                .replaceAll("(?m)^WSTL_DIGEST=.*\n", "");
        Path good = Files.writeString(work.resolve("good.env"), example
                + "WSTL_BUNDLE=" + bundle + "\n");
        Path notOne = Files.writeString(work.resolve("not.env"), example
                + "WSTL_BUNDLE=" + other + "\n");
        Path both = Files.writeString(work.resolve("both.env"), example
                + "WSTL_BUNDLE=" + bundle + "\nWSTL_DIGEST=" + digest
                + "\n");

        assertThat(run(work, "bash", K8S.resolve("render.sh").toString(),
                good.toString(), work.resolve("out").toString())).isZero();
        assertThat(Files.readAllBytes(work.resolve("out/wstl/set.tar.gz")))
                .containsExactly(31, 7);
        assertThat(Files.readString(work.resolve("out/transform.yaml")))
                .contains("value: \"" + digest + "\"");
        assertThat(run(work, "bash", K8S.resolve("render.sh").toString(),
                notOne.toString(), work.resolve("not").toString()))
                .isEqualTo(2);
        assertThat(run(work, "bash", K8S.resolve("render.sh").toString(),
                both.toString(), work.resolve("both").toString()))
                .isEqualTo(2);
    }

    /**
     * With {@code WSTL_SIGNERS}, the pipeline checks the set's signature
     * itself: the bundle's signature and the signers' public keys go into
     * the set's ConfigMap, and the transform stage and its control API are
     * given both. A bundle that isn't signed, a signature with no signers,
     * a signature beside a bundle, and a signers' file holding a private
     * key are refused.
     *
     * @param work a folder for the bundles and renderings
     * @throws Exception if a file can't be written or a command run
     */
    @Test
    void signersMakeThePipelineCheckTheSignature(@TempDir Path work)
            throws Exception
    {
        assumeTrue(onPath("kubectl") && onPath("envsubst")
                && onPath("bash") && onPath("tar"),
                "kubectl, envsubst, bash and tar");
        String digest = "cd".repeat(32);
        Path parts = Files.createDirectories(work.resolve("parts"));
        Files.write(parts.resolve("set.tar.gz"), new byte[] {31, 8});
        Files.writeString(parts.resolve("set.digest"), digest
                + "  csv-lab-results@1\n");
        Files.writeString(parts.resolve("report.txt"), "Result: PASSED\n");
        Files.writeString(parts.resolve("set.sig"), "c2lnbmF0dXJl\n");
        Path signed = work.resolve("signed.wstlset");
        assertThat(run(parts, "tar", "-cf", signed.toString(),
                "report.txt", "set.digest", "set.sig", "set.tar.gz"))
                .isZero();
        Path unsigned = work.resolve("unsigned.wstlset");
        assertThat(run(parts, "tar", "-cf", unsigned.toString(),
                "report.txt", "set.digest", "set.tar.gz")).isZero();
        Path signers = Files.writeString(work.resolve("signers.pem"),
                "-----BEGIN PUBLIC KEY-----\nTUZrd0V3WUhLb1pJemowQ0FRWUlL"
                        + "\n-----END PUBLIC KEY-----\n");
        Path withPrivate = Files.writeString(work.resolve("private.pem"),
                Files.readString(signers) + "-----BEGIN PRIVATE KEY-----\n"
                        + "TUlH\n-----END PRIVATE KEY-----\n");
        String example = Files.readString(K8S.resolve("values.env"));
        String bundled = example.replaceAll("(?m)^WSTL_SET=.*\n", "")
                .replaceAll("(?m)^WSTL_DIGEST=.*\n", "");
        Path good = Files.writeString(work.resolve("good.env"), bundled
                + "WSTL_BUNDLE=" + signed + "\nWSTL_SIGNERS=" + signers
                + "\n");

        assertThat(run(work, "bash", K8S.resolve("render.sh").toString(),
                good.toString(), work.resolve("out").toString())).isZero();
        assertThat(Files.readString(work.resolve("out/wstl/set.sig")))
                .isEqualTo("c2lnbmF0dXJl\n");
        assertThat(Files.readString(work.resolve("out/wstl/signers.pem")))
                .isEqualTo(Files.readString(signers));
        Path built = work.resolve("built.yaml");
        assertThat(new ProcessBuilder("kubectl", "kustomize",
                work.resolve("out").toString())
                .redirectOutput(built.toFile())
                .redirectError(ProcessBuilder.Redirect.DISCARD)
                .start().waitFor()).isZero();
        String text = Files.readString(built);
        assertThat(matches(Pattern.compile(
                "name: (SDH_TRANSFORM_WSTLSIGNERS)\\s+value: "
                        + "/etc/sdh/wstl/signers.pem"), text)).hasSize(2);
        assertThat(matches(Pattern.compile(
                "name: (SDH_TRANSFORM_WSTLSIGNATURE)\\s+value: "
                        + "/etc/sdh/wstl/set.sig"), text)).hasSize(2);
        assertThat(matches(Pattern.compile(
                "name: (SDH_TRANSFORM_WSTL)\\s+value: "
                        + "/etc/sdh/wstl/set.tar.gz"), text)).hasSize(2);
        assertThat(text).contains("set.sig: |\n    c2lnbmF0dXJl",
                "signers.pem: |", "value: " + digest);

        Map<String, String> refused = new LinkedHashMap<>();
        refused.put("unsigned", bundled + "WSTL_BUNDLE=" + unsigned
                + "\nWSTL_SIGNERS=" + signers + "\n");
        refused.put("no-signers", example + "WSTL_SIGNATURE="
                + parts.resolve("set.sig") + "\n");
        refused.put("signature-and-bundle", bundled + "WSTL_BUNDLE="
                + signed + "\nWSTL_SIGNERS=" + signers
                + "\nWSTL_SIGNATURE=" + parts.resolve("set.sig") + "\n");
        refused.put("private", bundled + "WSTL_BUNDLE=" + signed
                + "\nWSTL_SIGNERS=" + withPrivate + "\n");
        for (Map.Entry<String, String> values : refused.entrySet())
        {
            Path file = Files.writeString(work.resolve(values.getKey()
                    + ".env"), values.getValue());
            assertThat(run(work, "bash", K8S.resolve("render.sh")
                    .toString(), file.toString(), work.resolve(values
                            .getKey()).toString()))
                    .as(values.getKey()).isEqualTo(2);
        }
    }

    /**
     * The example values, from {@code values.env}.
     *
     * @return each value, by name, in the file's order
     * @throws IOException if the file can't be read
     */
    static Map<String, String> values() throws IOException
    {
        Map<String, String> values = new LinkedHashMap<>();
        for (String line : Files.readAllLines(K8S.resolve("values.env")))
        {
            if (!line.isBlank() && !line.startsWith("#"))
            {
                int eq = line.indexOf('=');
                assertThat(eq).as(line).isPositive();
                values.put(line.substring(0, eq), line.substring(eq + 1));
            }
        }
        return values;
    }

    /**
     * Every file {@code render.sh} fills in, as text: the manifests, the
     * control APIs' settings, the stages' settings and the network
     * policies but those the kustomization deletes.
     *
     * @return the files' texts
     * @throws IOException if a file can't be read
     */
    static List<String> rendered() throws IOException
    {
        List<String> texts = new ArrayList<>();
        for (Path f : manifestFiles())
        {
            texts.add(Files.readString(f));
        }
        texts.add(Files.readString(K8S.resolve("kustomization.yaml")));
        texts.add(Files.readString(K8S.resolve("control-application.yml")));
        for (String stage : STAGES)
        {
            texts.add(Files.readString(
                    REFERENCE.resolve(stage + "-application.yml")));
        }
        Set<String> deleted = deleted();
        for (String doc : Files.readString(
                REFERENCE.resolve("network-policies.yaml")).split("\n---\n"))
        {
            if (deleted.stream().noneMatch(
                    n -> doc.contains("{ name: " + n + ",")))
            {
                texts.add(doc);
            }
        }
        return texts;
    }

    /**
     * The manifests' files, but the kustomization.
     *
     * @return the files, by name
     * @throws IOException if the folder can't be listed
     */
    static List<Path> manifestFiles() throws IOException
    {
        try (Stream<Path> files = Files.list(K8S))
        {
            return files.filter(f -> f.toString().endsWith(".yaml"))
                    .filter(f -> !f.endsWith("kustomization.yaml"))
                    .sorted().toList();
        }
    }

    /**
     * The manifests, filled in with the example values, as YAML.
     *
     * @return every document of every manifest
     * @throws IOException if a file can't be read
     */
    static List<Map<String, Object>> manifests() throws IOException
    {
        Map<String, String> values = values();
        List<Map<String, Object>> docs = new ArrayList<>();
        for (Path f : manifestFiles())
        {
            docs.addAll(yaml(fill(Files.readString(f), values)));
        }
        return docs;
    }

    /**
     * A text with each {@code ${NAME}} that has a value replaced by it, as
     * {@code render.sh} does with {@code envsubst}.
     *
     * @param text   the text
     * @param values the values, by name
     * @return the text, filled in
     */
    static String fill(String text, Map<String, String> values)
    {
        return PLACEHOLDER.matcher(text).replaceAll(m -> Matcher
                .quoteReplacement(values.getOrDefault(m.group(1),
                        m.group())));
    }

    /**
     * A YAML text's documents, but empty ones.
     *
     * @param text the text
     * @return its documents
     */
    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> yaml(String text)
    {
        List<Map<String, Object>> docs = new ArrayList<>();
        for (Object doc : new Yaml(new LoaderOptions()).loadAll(text))
        {
            if (doc != null)
            {
                docs.add((Map<String, Object>) doc);
            }
        }
        return docs;
    }

    /**
     * The network policies the kustomization deletes.
     *
     * @return their names
     * @throws IOException if the kustomization can't be read
     */
    static Set<String> deleted() throws IOException
    {
        return new TreeSet<>(matches(DELETED,
                Files.readString(K8S.resolve("kustomization.yaml"))));
    }

    /**
     * The Secrets {@code secrets.sh} makes: each stage's keys and
     * environment, each control API's certificate, and KEDA's login.
     *
     * @return their names
     * @throws IOException if the script can't be read
     */
    static Set<String> secretNames() throws IOException
    {
        Set<String> names = new TreeSet<>();
        for (String stage : table("KEY_FILES").keySet())
        {
            names.add(stage + "-keys");
            names.add(stage + "-env");
        }
        for (String stage : words(variable("CONTROLS")))
        {
            names.add("sdh-control-" + stage + "-tls");
        }
        names.add("keda-kafka");
        return names;
    }

    /**
     * The ConfigMaps the kustomization makes.
     *
     * @return their names
     * @throws IOException if the kustomization can't be read
     */
    static Set<String> configMapNames() throws IOException
    {
        return new TreeSet<>(matches(Pattern.compile("- \\{ name: ([a-z-]+), "
                + "files:"), Files.readString(K8S.resolve(
                        "kustomization.yaml"))));
    }

    /**
     * One of {@code secrets.sh}'s tables, by stage.
     *
     * @param name the table's name
     * @return its entries, by stage
     * @throws IOException if the script can't be read
     */
    static Map<String, String> table(String name) throws IOException
    {
        String script = Files.readString(K8S.resolve("secrets.sh"));
        int start = script.indexOf("declare -A " + name + "=(");
        assertThat(start).as(name).isNotNegative();
        String body = script.substring(start, script.indexOf("\n)", start));
        Map<String, String> entries = new LinkedHashMap<>();
        Matcher m = TABLE_ENTRY.matcher(body);
        while (m.find())
        {
            entries.put(m.group(1), m.group(2));
        }
        assertThat(entries.keySet()).as(name)
                .containsExactlyElementsOf(STAGES);
        return entries;
    }

    /**
     * One of {@code secrets.sh}'s variables, {@code NAME="..."}.
     *
     * @param name the variable's name
     * @return its value
     * @throws IOException if the script can't be read
     */
    static String variable(String name) throws IOException
    {
        Matcher m = Pattern.compile("(?m)^" + name + "=\"([^\"]*)\"$")
                .matcher(Files.readString(K8S.resolve("secrets.sh")));
        assertThat(m.find()).as(name).isTrue();
        return m.group(1);
    }

    /**
     * What a pattern's first matching group finds in a text, each time.
     *
     * @param pattern the pattern
     * @param text    the text
     * @return what it found, in order
     */
    static List<String> matches(Pattern pattern, String text)
    {
        List<String> found = new ArrayList<>();
        Matcher m = pattern.matcher(text);
        while (m.find())
        {
            for (int g = 1; g <= m.groupCount(); g++)
            {
                if (m.group(g) != null)
                {
                    found.add(m.group(g));
                    break;
                }
            }
        }
        return found;
    }

    /**
     * A list of words separated by spaces.
     *
     * @param words the words
     * @return each word
     */
    static List<String> words(String words)
    {
        return List.of(words.trim().split(" +"));
    }

    /**
     * The documents of a kind.
     *
     * @param docs the documents
     * @param kind the kind
     * @return those of that kind
     */
    static List<Map<String, Object>> of(List<Map<String, Object>> docs,
            String kind)
    {
        return docs.stream().filter(d -> kind.equals(d.get("kind")))
                .toList();
    }

    /**
     * The names of the documents of a kind.
     *
     * @param docs the documents
     * @param kind the kind
     * @return their names
     */
    static Set<String> names(List<Map<String, Object>> docs, String kind)
    {
        Set<String> names = new TreeSet<>();
        for (Map<String, Object> d : of(docs, kind))
        {
            names.add(name(d));
        }
        return names;
    }

    /**
     * A document's name.
     *
     * @param doc the document
     * @return its {@code metadata.name}
     */
    static String name(Map<String, Object> doc)
    {
        return (String) map(doc, "metadata").get("name");
    }

    /**
     * A mapping within a mapping.
     *
     * @param map the mapping
     * @param key the key it is under
     * @return the mapping under it
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> map(Map<String, Object> map, String key)
    {
        Object value = map.get(key);
        assertThat(value).as(key).isInstanceOf(Map.class);
        return (Map<String, Object>) value;
    }

    /**
     * Whether a command is on the path.
     *
     * @param command the command
     * @return whether it is
     * @throws Exception if the shell can't be run
     */
    static boolean onPath(String command) throws Exception
    {
        return new ProcessBuilder("sh", "-c", "command -v " + command)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .redirectError(ProcessBuilder.Redirect.DISCARD)
                .start().waitFor() == 0;
    }

    /**
     * Runs a command, its output discarded.
     *
     * @param dir     where it runs
     * @param command the command and its arguments
     * @return its exit status
     * @throws Exception if it can't be run, or takes over a minute
     */
    static int run(Path dir, String... command) throws Exception
    {
        Process p = new ProcessBuilder(command).directory(dir.toFile())
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .redirectError(ProcessBuilder.Redirect.DISCARD).start();
        assertThat(p.waitFor(1, TimeUnit.MINUTES)).isTrue();
        return p.exitValue();
    }

}
