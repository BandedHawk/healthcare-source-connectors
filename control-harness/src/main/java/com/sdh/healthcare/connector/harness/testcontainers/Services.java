/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.harness.testcontainers;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sdh.healthcare.connector.harness.Target;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.vault.VaultContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * The services the Testcontainers target's pipeline runs on, as the
 * security ITs run them (CONTROL-API.md): Postgres over verified TLS with
 * a password, Kafka over TLS with a user per stage ({@link KafkaLogin}:
 * SASL_SSL with SCRAM, or SSL with a client certificate), SeaweedFS
 * as S3 with signed requests, Vault's transit engine for the KEKs and
 * signing keys, and an OpenTelemetry Collector. Every password and token
 * is random, made for the run.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class Services implements AutoCloseable
{

    /** The environment variable a stage's Kafka login is in. */
    static final String JAAS_ENV = "SDH_KAFKA_JAAS";

    /**
     * The environment variable a stage's Kafka key store password is in,
     * with {@link KafkaLogin#CERTIFICATE}.
     */
    static final String KEYSTORE_ENV = "SDH_KAFKA_KEYSTORE_PASSWORD";

    /**
     * The broker's users from their certificates: the subject's CN, as
     * with SCRAM, so the same ACLs and super users apply.
     */
    static final String PRINCIPAL_RULES = "RULE:^CN=([^,]+),.*$/$1/,DEFAULT";

    /** The Postgres image, as the ITs use. */
    static final String POSTGRES_IMAGE = "postgres:18.4";

    /** The Kafka image. */
    static final String KAFKA_IMAGE = "apache/kafka:4.2.2";

    /** The object store's image. */
    static final String SEAWEED_IMAGE = "chrislusf/seaweedfs:4.48";

    /** Vault's image. */
    static final String VAULT_IMAGE = "hashicorp/vault:2.1.1";

    /** The collector's image. */
    static final String COLLECTOR_IMAGE =
            "otel/opentelemetry-collector-contrib:0.162.0";

    /** Kafka's SASL mechanism. */
    static final String MECHANISM = "SCRAM-SHA-512";

    /** The S3 access key. */
    static final String ACCESS_KEY = "sdh-harness";

    /** Only TLS with a password reaches Postgres. */
    static final String HBA = """
            local all all trust
            hostssl all all all scram-sha-256
            host all all all reject
            """;

    /** The collector: OTLP in, a file out. */
    static final String COLLECTOR_CONFIG = """
            receivers:
              otlp:
                protocols:
                  http:
                    endpoint: 0.0.0.0:4318
            exporters:
              file:
                path: /tmp/otel-out.json
            service:
              pipelines:
                traces: {receivers: [otlp], exporters: [file]}
                metrics: {receivers: [otlp], exporters: [file]}
                logs: {receivers: [otlp], exporters: [file]}
            """;

    /** The pipeline's database (deploy/reference/postgres.sql). */
    static final String DATABASE = "sdh_" + TestcontainersTarget.PIPELINE;

    /**
     * Each stage's database role, from deploy/reference/postgres.sql: one
     * a stage, reaching its own tables only.
     */
    static final Map<String, String> ROLES = Map.of(
            Target.LANDING, "landing_" + TestcontainersTarget.PIPELINE,
            Target.SPLIT, "splitter_" + TestcontainersTarget.PIPELINE,
            Target.CONVERT, "convert_" + TestcontainersTarget.PIPELINE);

    /**
     * Each stage's schema, its role's, which its tables are in, from
     * deploy/reference/postgres.sql.
     */
    static final Map<String, String> SCHEMAS = Map.of(
            Target.LANDING, "landing_" + TestcontainersTarget.PIPELINE,
            Target.SPLIT, "split_" + TestcontainersTarget.PIPELINE,
            Target.CONVERT, "convert_" + TestcontainersTarget.PIPELINE);

    /** Calls Vault's API. */
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    /** Reads Vault's answers. */
    private static final ObjectMapper JSON = new ObjectMapper();

    /** The Docker host's address, as this JVM reaches the containers. */
    final String host;

    /** The CA every server certificate is from, as a file. */
    final Path caFile;

    /** Postgres's password, its superuser's. */
    final String postgresPassword = random();

    /** Each stage's database password, by stage. */
    final Map<String, String> databasePasswords = new LinkedHashMap<>();

    /** The S3 secret key. */
    final String s3Secret = random();

    /** Vault's root token. */
    final String vaultToken = random();

    /** The stages' Vault token, once made. */
    private String stagesToken;

    /**
     * Each Kafka user's secret, the stages' and admin's: its SCRAM password,
     * or its key store's.
     */
    final Map<String, String> kafkaPasswords = new LinkedHashMap<>();

    /** How the users log in to Kafka. */
    final KafkaLogin kafkaLogin;

    /**
     * Each Kafka user's key store, with {@link KafkaLogin#CERTIFICATE}:
     * its client certificate and key.
     */
    private final Map<String, Path> kafkaKeyStores = new LinkedHashMap<>();

    /** Kafka's client port, bound to the same port on the host. */
    final int kafkaPort;

    /** Postgres. */
    final PostgreSQLContainer postgres;

    /** Kafka. */
    final GenericContainer<?> kafka;

    /** SeaweedFS. */
    final GenericContainer<?> seaweed;

    /** Vault. */
    final VaultContainer<?> vault;

    /** The collector. */
    final GenericContainer<?> collector;

    /**
     * Starts the services.
     *
     * @param pki       issues their certificates
     * @param users     the Kafka users, one a stage
     * @param topics    the topics to create
     * @param login     how the users log in to Kafka
     * @param reference deploy/reference, whose postgres.sql lays out the
     *                  pipeline's database
     * @throws Exception if one can't start
     */
    @SuppressWarnings("resource")
    Services(Pki pki, List<String> users, List<String> topics,
            KafkaLogin login, Path reference) throws Exception
    {
        kafkaLogin = login;
        host = DockerClientFactory.instance().dockerHostIpAddress();
        caFile = pki.caFile();
        Pki.Issued database = pki.server(host, "localhost");
        postgres = new PostgreSQLContainer(POSTGRES_IMAGE)
                .withDatabaseName("harness").withUsername("harness")
                .withPassword(postgresPassword);
        postgres.withCopyToContainer(Transferable.of(pki.chainPem(database)),
                        "/tmp/sdh/server.crt")
                .withCopyToContainer(Transferable.of(Pki.keyPem(database)),
                        "/tmp/sdh/server.key")
                .withCopyToContainer(Transferable.of(HBA),
                        "/tmp/sdh/pg_hba.conf")
                .withCopyToContainer(Transferable.of(Files.readString(
                        reference.resolve("postgres.sql"))),
                        "/tmp/sdh/postgres.sql")
                .withCopyToContainer(Transferable.of(Files.readString(
                        reference.resolve("postgres-layout.sql"))),
                        "/tmp/sdh/postgres-layout.sql")
                .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint(
                        "sh", "-c", "install -o postgres -m 0600"
                                + " /tmp/sdh/server.key /tmp/sdh/server.crt"
                                + " /tmp/sdh/pg_hba.conf /var/lib/postgresql/"
                                + " && exec docker-entrypoint.sh postgres"
                                + " -c ssl=on -c max_connections=300"
                                + " -c ssl_cert_file=/var/lib/postgresql/"
                                + "server.crt"
                                + " -c ssl_key_file=/var/lib/postgresql/"
                                + "server.key"
                                + " -c hba_file=/var/lib/postgresql/"
                                + "pg_hba.conf"));

        kafkaPort = 20_000 + new SecureRandom().nextInt(20_000);
        kafkaPasswords.put("admin", random());
        for (String user : users)
        {
            kafkaPasswords.put(user, random());
        }
        StringBuilder format = new StringBuilder(
                "/opt/kafka/bin/kafka-storage.sh format -t "
                        + Uuid.randomUuid()
                        + " -c /tmp/sdh/server.properties");
        if (login == KafkaLogin.SCRAM)
        {
            kafkaPasswords.forEach((user, password) -> format
                    .append(" --add-scram '").append(MECHANISM)
                    .append("=[name=").append(user).append(",password=")
                    .append(password).append("]'"));
        }
        else
        {
            for (Map.Entry<String, String> user : kafkaPasswords.entrySet())
            {
                kafkaKeyStores.put(user.getKey(), pki.write("kafka-"
                        + user.getKey() + ".p12", pki.keyStore(pki.client(
                                "CN=" + user.getKey() + ",O=SDH Test"),
                                user.getValue().toCharArray())));
            }
        }
        String storePassword = random();
        kafka = new GenericContainer<>(KAFKA_IMAGE)
                .withCopyToContainer(Transferable.of(kafkaProperties(users,
                        storePassword)), "/tmp/sdh/server.properties")
                .withCopyToContainer(Transferable.of(pki.keyStore(
                        pki.server(host, "localhost"),
                        storePassword.toCharArray())), "/tmp/sdh/server.p12")
                .withCopyToContainer(Transferable.of(
                        Files.readString(caFile)), "/tmp/sdh/ca.crt")
                .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint(
                        "sh", "-c", format + " && exec"
                                + " /opt/kafka/bin/kafka-server-start.sh"
                                + " /tmp/sdh/server.properties"))
                .withExposedPorts(kafkaPort)
                .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1)
                        .withStartupTimeout(Duration.ofMinutes(2)));
        kafka.setPortBindings(List.of(kafkaPort + ":" + kafkaPort));

        String s3Config = """
                {"identities":[{"name":"sdh","credentials":\
                [{"accessKey":"%s","secretKey":"%s"}],
                  "actions":["Admin","Read","Write","List","Tagging"]}]}"""
                .formatted(ACCESS_KEY, s3Secret);
        // Each bucket takes 7 volumes when first written, and the empty
        // collection 7 more. At 20 a bucket written late could get none, its
        // writes then hanging until the client timed out (2026-12-20).
        seaweed = new GenericContainer<>(SEAWEED_IMAGE)
                .withCopyToContainer(Transferable.of(s3Config),
                        "/etc/seaweedfs/s3.json")
                .withCommand("server", "-s3",
                        "-s3.config=/etc/seaweedfs/s3.json", "-dir=/data",
                        "-ip.bind=0.0.0.0", "-volume.max=40")
                .withExposedPorts(8333)
                .waitingFor(Wait.forListeningPort()
                        .withStartupTimeout(Duration.ofMinutes(2)));
        vault = new VaultContainer<>(VAULT_IMAGE).withVaultToken(vaultToken);
        collector = new GenericContainer<>(COLLECTOR_IMAGE)
                .withCopyToContainer(Transferable.of(COLLECTOR_CONFIG),
                        "/etc/otelcol-contrib/config.yaml")
                .withCopyToContainer(Transferable.of("", 0666),
                        "/tmp/otel-out.json")
                .withExposedPorts(4318)
                .waitingFor(Wait.forLogMessage(".*Everything is ready.*", 1));
        for (GenericContainer<?> container : List.of(postgres, kafka,
                seaweed, vault, collector))
        {
            container.start();
        }
        try (Admin admin = Admin.create(kafkaClient("admin")))
        {
            List<NewTopic> created = new ArrayList<>();
            for (String topic : topics)
            {
                created.add(new NewTopic(topic, 4, (short) 1));
            }
            admin.createTopics(created).all().get();
        }
        vault("sys/mounts/transit", "{\"type\":\"transit\"}");
        layOutDatabase();
    }

    /**
     * Lays out the pipeline's database as deploy/reference/postgres.sql
     * does, and gives each stage's role a password.
     *
     * @throws Exception if it fails
     */
    private void layOutDatabase() throws Exception
    {
        inPostgres("The database's layout", "psql", "-U", "harness", "-d",
                "postgres", "-q", "-v", "ON_ERROR_STOP=1", "-v",
                "pipeline=" + TestcontainersTarget.PIPELINE, "-f",
                "/tmp/sdh/postgres.sql");
        StringBuilder passwords = new StringBuilder();
        ROLES.forEach((stage, role) ->
        {
            String password = random();
            databasePasswords.put(stage, password);
            passwords.append("ALTER ROLE ").append(role)
                    .append(" PASSWORD '").append(password).append("';");
        });
        inPostgres("The roles' passwords", "psql", "-U", "harness", "-d",
                "postgres", "-q", "-v", "ON_ERROR_STOP=1", "-c",
                passwords.toString());
    }

    /**
     * Runs a command in Postgres's container.
     *
     * @param what    what it does, for a failure
     * @param command the command
     * @throws Exception if it fails
     */
    void inPostgres(String what, String... command) throws Exception
    {
        Container.ExecResult result = postgres.execInContainer(command);
        if (result.getExitCode() != 0)
        {
            throw new IllegalStateException(what + " failed ("
                    + result.getExitCode() + "): " + result.getStderr()
                            .strip());
        }
    }

    /**
     * Kafka's settings: TLS for clients, logging in with SCRAM or a client
     * certificate the CA issued, the stages' users super users
     * (KafkaSecurityIT tests their ACLs), no topic made on demand.
     *
     * @param users         the stages' users
     * @param storePassword the key store's password
     * @return the properties file
     */
    private String kafkaProperties(List<String> users, String storePassword)
    {
        StringBuilder supers = new StringBuilder("User:admin;User:ANONYMOUS");
        users.forEach(user -> supers.append(";User:").append(user));
        List<String> login = kafkaLogin == KafkaLogin.SCRAM
                ? List.of("listener.security.protocol.map=CONTROLLER:"
                        + "PLAINTEXT,BROKER:PLAINTEXT,CLIENT:SASL_SSL",
                        "sasl.enabled.mechanisms=" + MECHANISM,
                        "listener.name.client.scram-sha-512.sasl.jaas.config="
                                + "org.apache.kafka.common.security.scram"
                                + ".ScramLoginModule required;")
                : List.of("listener.security.protocol.map=CONTROLLER:"
                        + "PLAINTEXT,BROKER:PLAINTEXT,CLIENT:SSL",
                        "listener.name.client.ssl.client.auth=required",
                        "ssl.truststore.type=PEM",
                        "ssl.truststore.location=/tmp/sdh/ca.crt",
                        "ssl.principal.mapping.rules=" + PRINCIPAL_RULES);
        List<String> lines = new ArrayList<>(List.of(
                "process.roles=broker,controller",
                "node.id=1",
                "controller.quorum.voters=1@127.0.0.1:9094",
                "listeners=CONTROLLER://127.0.0.1:9094,"
                        + "BROKER://127.0.0.1:9095,CLIENT://0.0.0.0:"
                        + kafkaPort,
                "advertised.listeners=BROKER://127.0.0.1:9095,"
                        + "CLIENT://" + host + ":" + kafkaPort,
                "controller.listener.names=CONTROLLER",
                "inter.broker.listener.name=BROKER"));
        lines.addAll(login);
        lines.addAll(List.of(
                "ssl.keystore.type=PKCS12",
                "ssl.keystore.location=/tmp/sdh/server.p12",
                "ssl.keystore.password=" + storePassword,
                "ssl.key.password=" + storePassword,
                "authorizer.class.name=org.apache.kafka.metadata.authorizer"
                        + ".StandardAuthorizer",
                "super.users=" + supers,
                "allow.everyone.if.no.acl.found=false",
                "auto.create.topics.enable=false",
                "offsets.topic.replication.factor=1",
                "transaction.state.log.replication.factor=1",
                "transaction.state.log.min.isr=1",
                "group.initial.rebalance.delay.ms=0",
                "log.dirs=/tmp/kraft-logs", ""));
        return String.join("\n", lines);
    }

    /**
     * A user's JAAS login.
     *
     * @param user the user
     * @return the login
     */
    String jaas(String user)
    {
        return "org.apache.kafka.common.security.scram.ScramLoginModule"
                + " required username=\"" + user + "\" password=\""
                + kafkaPasswords.get(user) + "\";";
    }

    /**
     * The environment a stage's process needs to log in to Kafka: its JAAS
     * login, or its key store's password.
     *
     * @param user the stage's user
     * @return the environment
     */
    Map<String, String> kafkaEnvironment(String user)
    {
        return kafkaLogin == KafkaLogin.SCRAM
                ? Map.of(JAAS_ENV, jaas(user))
                : Map.of(KEYSTORE_ENV, kafkaPasswords.get(user));
    }

    /**
     * A Camel Kafka endpoint, as a stage's settings name it. Its secret is
     * a placeholder, as a stage takes no secret in a URI: the stage's
     * process has it in its environment ({@link #kafkaEnvironment}).
     *
     * @param topic   the topic
     * @param user    the stage's user: whose key store, with a certificate
     *                login
     * @param options further options, such as {@code &groupId=g}; may be
     *                empty
     * @return the URI
     */
    String kafkaUri(String topic, String user, String options)
    {
        String login = kafkaLogin == KafkaLogin.SCRAM
                ? "&securityProtocol=SASL_SSL&saslMechanism=" + MECHANISM
                        + "&saslJaasConfig=RAW({{env:" + JAAS_ENV + "}})"
                : "&securityProtocol=SSL&sslKeystoreType=PKCS12"
                        + "&sslKeystoreLocation=" + kafkaKeyStores.get(user)
                        + "&sslKeystorePassword=RAW({{env:" + KEYSTORE_ENV
                        + "}})&sslKeyPassword=RAW({{env:" + KEYSTORE_ENV
                        + "}})";
        return "kafka:" + topic + "?brokers=" + host + ":" + kafkaPort
                + login + "&sslTruststoreType=PEM&sslTruststoreLocation="
                + caFile + options;
    }

    /**
     * A Kafka client's settings, as a user.
     *
     * @param user the user
     * @return the settings
     */
    Properties kafkaClient(String user)
    {
        Properties client = new Properties();
        client.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG,
                host + ":" + kafkaPort);
        if (kafkaLogin == KafkaLogin.SCRAM)
        {
            client.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG,
                    "SASL_SSL");
            client.put(SaslConfigs.SASL_MECHANISM, MECHANISM);
            client.put(SaslConfigs.SASL_JAAS_CONFIG, jaas(user));
        }
        else
        {
            client.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL");
            client.put(SslConfigs.SSL_KEYSTORE_TYPE_CONFIG, "PKCS12");
            client.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG,
                    kafkaKeyStores.get(user).toString());
            client.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG,
                    kafkaPasswords.get(user));
            client.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG,
                    kafkaPasswords.get(user));
        }
        client.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PEM");
        client.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG,
                caFile.toString());
        return client;
    }

    /**
     * Postgres's JDBC URL, over verified TLS.
     *
     * @return the URL
     */
    String jdbcUrl()
    {
        return "jdbc:postgresql://" + host + ":"
                + postgres.getMappedPort(5432) + "/" + DATABASE
                + "?sslmode=verify-full"
                + "&sslrootcert=" + caFile;
    }

    /**
     * The JDBC catalog's settings for a bucket, under a settings prefix,
     * for a stage, logging in as its role.
     *
     * @param prefix such as {@code sdh.storage.catalog}
     * @param bucket the bucket the warehouse is in
     * @param stage  the stage
     * @return the settings
     */
    Map<String, String> catalog(String prefix, String bucket, String stage)
    {
        Map<String, String> settings = new LinkedHashMap<>();
        settings.put(prefix + "[type]", "jdbc");
        settings.put(prefix + "[uri]", "jdbc:postgresql://" + host + ":"
                + postgres.getMappedPort(5432) + "/" + DATABASE);
        settings.put(prefix + "[jdbc.user]", ROLES.get(stage));
        settings.put(prefix + "[jdbc.password]",
                databasePasswords.get(stage));
        settings.put(prefix + "[jdbc.sslmode]", "verify-full");
        settings.put(prefix + "[jdbc.sslrootcert]", caFile.toString());
        settings.put(prefix + "[jdbc.schema-version]", "V1");
        settings.put(prefix + "[warehouse]", "s3://" + bucket + "/warehouse");
        settings.put(prefix + "[io-impl]",
                "org.apache.iceberg.aws.s3.S3FileIO");
        settings.put(prefix + "[s3.endpoint]", s3Endpoint());
        settings.put(prefix + "[s3.path-style-access]", "true");
        settings.put(prefix + "[s3.access-key-id]", ACCESS_KEY);
        settings.put(prefix + "[s3.secret-access-key]", s3Secret);
        settings.put(prefix + "[client.region]", "us-east-1");
        return settings;
    }

    /**
     * The object store's endpoint.
     *
     * @return the URL
     */
    String s3Endpoint()
    {
        return "http://" + host + ":" + seaweed.getMappedPort(8333);
    }

    /**
     * An S3 client of the object store.
     *
     * @return the client
     */
    S3Client s3()
    {
        return S3Client.builder().endpointOverride(URI.create(s3Endpoint()))
                .region(Region.US_EAST_1).forcePathStyle(true)
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(ACCESS_KEY, s3Secret)))
                .build();
    }

    /**
     * Vault's address.
     *
     * @return the URL
     */
    String vaultAddress()
    {
        return vault.getHttpHostAddress();
    }

    /**
     * The collector's OTLP endpoint.
     *
     * @return the URL
     */
    String otlpEndpoint()
    {
        return "http://" + host + ":" + collector.getMappedPort(4318);
    }

    /**
     * Creates a transit key.
     *
     * @param name its name
     * @param type {@code aes256-gcm96} for a KEK, {@code ecdsa-p256} for a
     *             signing key
     * @throws Exception if Vault refuses
     */
    void transitKey(String name, String type) throws Exception
    {
        vault("transit/keys/" + name, "{\"type\":\"" + type + "\"}");
    }

    /**
     * The stages' Vault token, made on first use: a policy that lets them
     * wrap, unwrap and sign with any transit key and read keys, as
     * KEYS.md §4.2 has it, and never create one. With {@code create}, an
     * encryption with a key that isn't there makes it, so a destroyed KEK
     * would come back, new and empty, at the next wrap.
     *
     * @return the token
     * @throws Exception if Vault refuses
     */
    synchronized String stagesToken() throws Exception
    {
        if (stagesToken == null)
        {
            String policy = """
                    path "transit/encrypt/*" { capabilities = ["update"] }
                    path "transit/decrypt/*" { capabilities = ["update"] }
                    path "transit/sign/*" { capabilities = ["update"] }
                    path "transit/keys/*" { capabilities = ["read"] }
                    """;
            vault("sys/policies/acl/sdh-stages", JSON.writeValueAsString(
                    Map.of("policy", policy)));
            HttpResponse<String> response = HTTP.send(HttpRequest
                    .newBuilder(URI.create(vaultAddress()
                            + "/v1/auth/token/create"))
                    .header("X-Vault-Token", vaultToken)
                    .POST(HttpRequest.BodyPublishers.ofString(
                            "{\"policies\":[\"sdh-stages\"],"
                                    + "\"no_default_policy\":true,"
                                    + "\"ttl\":\"24h\"}"))
                    .build(), HttpResponse.BodyHandlers.ofString(UTF_8));
            if (response.statusCode() != 200)
            {
                throw new IllegalStateException("Vault token create: "
                        + response.statusCode());
            }
            stagesToken = JSON.readTree(response.body()).path("auth")
                    .path("client_token").asText();
        }
        return stagesToken;
    }

    /**
     * Destroys a transit key, as a key custodian would: its deletion
     * allowed, then the key deleted, every version of it.
     *
     * @param name the key
     * @throws Exception if Vault refuses
     */
    void destroyTransitKey(String name) throws Exception
    {
        vault("transit/keys/" + name + "/config",
                "{\"deletion_allowed\":true}");
        HttpResponse<String> response = HTTP.send(HttpRequest.newBuilder(
                URI.create(vaultAddress() + "/v1/transit/keys/" + name))
                .header("X-Vault-Token", vaultToken).DELETE().build(),
                HttpResponse.BodyHandlers.ofString(UTF_8));
        if (response.statusCode() / 100 != 2)
        {
            throw new IllegalStateException("Vault delete of " + name + ": "
                    + response.statusCode());
        }
    }

    /**
     * A transit signing key's public half, as PEM.
     *
     * @param name the key
     * @return its latest version's PEM
     * @throws Exception if Vault refuses
     */
    String transitPublicKey(String name) throws Exception
    {
        HttpResponse<String> response = HTTP.send(HttpRequest.newBuilder(
                URI.create(vaultAddress() + "/v1/transit/keys/" + name))
                .header("X-Vault-Token", vaultToken).GET().build(),
                HttpResponse.BodyHandlers.ofString(UTF_8));
        if (response.statusCode() != 200)
        {
            throw new IllegalStateException("Vault read of " + name + ": "
                    + response.statusCode());
        }
        JsonNode data = JSON.readTree(response.body()).path("data");
        return data.path("keys").path(data.path("latest_version").asText())
                .path("public_key").asText();
    }

    /**
     * Posts to Vault's API as root.
     *
     * @param path the path under {@code /v1}
     * @param body the body
     * @throws Exception if Vault refuses
     */
    private void vault(String path, String body) throws Exception
    {
        HttpResponse<String> response = HTTP.send(HttpRequest.newBuilder(
                URI.create(vaultAddress() + "/v1/" + path))
                .header("X-Vault-Token", vaultToken)
                .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString(UTF_8));
        if (response.statusCode() / 100 != 2)
        {
            throw new IllegalStateException("Vault " + path + ": "
                    + response.statusCode());
        }
    }

    /**
     * Pauses or unpauses a container, as an outage of its service.
     *
     * @param container the container
     * @param paused    whether to pause it
     */
    static void pause(GenericContainer<?> container, boolean paused)
    {
        var docker = DockerClientFactory.instance().client();
        if (paused)
        {
            docker.pauseContainerCmd(container.getContainerId()).exec();
        }
        else
        {
            docker.unpauseContainerCmd(container.getContainerId()).exec();
        }
    }

    /**
     * A random secret.
     *
     * @return 32 hex digits
     */
    static String random()
    {
        byte[] bytes = new byte[16];
        new SecureRandom().nextBytes(bytes);
        return HexFormat.of().formatHex(bytes);
    }

    /**
     * Writes each service's own log beside the stages', as {@code
     * <service>.log}: a store or broker that stopped answering part-way
     * (2026-12-20) leaves its reason there. Not Vault's, whose dev-mode log
     * prints its root token. Best effort: a log that can't be read or written
     * is skipped.
     *
     * @param directory where
     */
    void saveLogs(Path directory)
    {
        Map<String, GenericContainer<?>> services = new LinkedHashMap<>();
        services.put("postgres", postgres);
        services.put("kafka", kafka);
        services.put("seaweedfs", seaweed);
        services.put("collector", collector);
        for (Map.Entry<String, GenericContainer<?>> each : services
                .entrySet())
        {
            try
            {
                Files.createDirectories(directory);
                Files.writeString(directory.resolve(each.getKey() + ".log"),
                        each.getValue().getLogs(), UTF_8);
            }
            catch (java.io.IOException | RuntimeException failure)
            {
                // The run's result matters more than its services' logs.
            }
        }
    }

    /** Stops every service. */
    @Override
    public void close()
    {
        for (GenericContainer<?> container : List.of(collector, vault,
                seaweed, kafka, postgres))
        {
            try
            {
                container.stop();
            }
            catch (RuntimeException failure)
            {
                // Stopping the others matters more; Ryuk removes it.
            }
        }
    }
}
