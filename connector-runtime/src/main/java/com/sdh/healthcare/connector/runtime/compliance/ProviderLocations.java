/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kms.KmsClient;
import software.amazon.awssdk.services.kms.KmsClientBuilder;
import software.amazon.awssdk.services.kms.model.KeyMetadata;
import software.amazon.awssdk.services.kms.model.MultiRegionKey;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.model.ReplicationRule;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * Asks AWS and Google Cloud where buckets and keys are, and where their
 * copies are.
 *
 * <ul>
 * <li><b>An S3 bucket:</b> its region, from {@code HeadBucket} (the
 * {@code s3:ListBucket} right), which S3 also tells when the bucket is in
 * another region than the one asked. Then the buckets its replication
 * rules copy it to ({@code s3:GetReplicationConfiguration}), and each
 * one's region, which S3 tells without a right to it. A rule that is off
 * counts, since what it copied before may still be there. Where a replica
 * is copied to in its turn isn't asked.
 * <li><b>An S3 access point:</b> each bucket it leads to, active or not
 * ({@link AwsAccessPoints}), asked as above.
 * <li><b>An AWS KMS key:</b> its region, and those of a multi-Region
 * key's primary and replicas ({@code kms:DescribeKey}).
 * <li><b>A Google Cloud Storage bucket:</b> its location, and both regions
 * of a dual-region ({@code storage.buckets.get}).
 * </ul>
 *
 * <p>Nothing of a provider's failure is kept but that it didn't answer.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class ProviderLocations implements LocationAsker
{

    /** The header S3 tells a bucket's region in, on errors too. */
    private static final String BUCKET_REGION = "x-amz-bucket-region";

    /** S3's error for a bucket that isn't replicated. */
    private static final String NOT_REPLICATED =
            "ReplicationConfigurationNotFoundError";

    /** The longest a call may take, its retries included. */
    private static final Duration CALL = Duration.ofSeconds(15);

    /** The longest one attempt may take. */
    private static final Duration ATTEMPT = Duration.ofSeconds(5);

    /** The regions of Google's named dual-regions. */
    private static final Map<String, List<String>> DUAL_REGIONS = Map.of(
            "nam4", List.of("us-central1", "us-east1"),
            "eur4", List.of("europe-north1", "europe-west4"),
            "asia1", List.of("asia-northeast1", "asia-northeast2"));

    /** Finds the buckets behind an access point. */
    private final StoreVersioning.AccessPoints points;

    /** Makes the Google Cloud Storage client. */
    private final Supplier<Storage> storage;

    /** The S3 clients made, by region, endpoint and login. */
    private final Map<List<Object>, S3Client> s3 = new LinkedHashMap<>();

    /** The KMS clients made, by region and endpoint. */
    private final Map<List<Object>, KmsClient> kms = new LinkedHashMap<>();

    /** Asks with the node's own credentials. */
    ProviderLocations()
    {
        this(AwsAccessPoints.INSTANCE,
                () -> StorageOptions.getDefaultInstance().getService());
    }

    /**
     * Asks with the given lookups.
     *
     * @param points  finds the buckets behind an access point
     * @param storage makes the Google Cloud Storage client
     */
    ProviderLocations(StoreVersioning.AccessPoints points,
            Supplier<Storage> storage)
    {
        this.points = points;
        this.storage = storage;
    }

    @Override
    public Answer ask(Question question)
    {
        try
        {
            return switch (question.kind())
            {
                case S3_BUCKET -> bucket(question, question.name(),
                        question.region());
                case S3_ACCESS_POINT -> behind(question);
                case KMS_KEY -> key(question);
                case GCS_BUCKET -> gcs(question, storage.get());
            };
        }
        catch (SdkException | StorageException
                | IllegalArgumentException | IllegalStateException failed)
        {
            return Answer.none();
        }
    }

    /** Closes the clients made. */
    @Override
    public void close()
    {
        s3.values().forEach(S3Client::close);
        kms.values().forEach(KmsClient::close);
        s3.clear();
        kms.clear();
    }

    /**
     * Where an S3 bucket is, and its replicas.
     *
     * @param question the question
     * @param bucket   the bucket
     * @param near     the region to ask in; null for the node's own
     * @return the answer
     */
    private Answer bucket(Question question, String bucket, String near)
    {
        S3Client client = s3(question, near);
        Optional<String> region = regionOf(client, bucket);
        if (region.isEmpty())
        {
            return Answer.none();
        }
        List<Held> places = new ArrayList<>();
        places.add(new Held("s3://" + bucket, region.get()));
        // S3 answers a bucket's settings in its own region only.
        S3Client own = s3(question, region.get());
        Set<String> replicas = new LinkedHashSet<>();
        try
        {
            for (ReplicationRule rule : own.getBucketReplication(
                    request -> request.bucket(bucket))
                    .replicationConfiguration().rules())
            {
                String arn = rule.destination().bucket();
                replicas.add(arn.substring(arn.lastIndexOf(':') + 1));
            }
        }
        catch (S3Exception refused)
        {
            AwsErrorDetails details = refused.awsErrorDetails();
            return new Answer(places, details != null
                    && NOT_REPLICATED.equals(details.errorCode()));
        }
        catch (SdkException failed)
        {
            return new Answer(places, false);
        }
        for (String replica : replicas)
        {
            places.add(new Held("s3://" + replica,
                    regionOf(own, replica).orElse(null)));
        }
        return new Answer(places, true);
    }

    /**
     * A bucket's region, which S3 tells even when it refuses.
     *
     * @param client the client
     * @param bucket the bucket
     * @return the region; empty if S3 didn't say
     */
    private static Optional<String> regionOf(S3Client client, String bucket)
    {
        try
        {
            return Optional.ofNullable(client.headBucket(
                    request -> request.bucket(bucket)).bucketRegion());
        }
        catch (S3Exception refused)
        {
            AwsErrorDetails details = refused.awsErrorDetails();
            return details == null || details.sdkHttpResponse() == null
                    ? Optional.empty() : details.sdkHttpResponse()
                            .firstMatchingHeader(BUCKET_REGION);
        }
        catch (SdkException failed)
        {
            return Optional.empty();
        }
    }

    /**
     * Where the buckets behind an access point are, and their replicas.
     *
     * @param question the question
     * @return the answer
     */
    private Answer behind(Question question)
    {
        List<StoreVersioning.Place> behind = StoreVersioning.AccessPoint
                .of(question.name()).map(points::behind).orElse(List.of());
        List<Held> places = new ArrayList<>();
        boolean whole = !behind.isEmpty();
        for (StoreVersioning.Place each : behind)
        {
            Answer answer = bucket(question, each.bucket(), each.region());
            whole &= answer.whole();
            places.addAll(answer.places().isEmpty()
                    ? List.of(new Held("s3://" + each.bucket(),
                            each.region())) : answer.places());
        }
        return new Answer(places, whole);
    }

    /**
     * Where an AWS KMS key is, and a multi-Region key's others.
     *
     * @param question the question
     * @return the answer
     */
    private Answer key(Question question)
    {
        KeyMetadata key = kms(question).describeKey(
                request -> request.keyId(question.name())).keyMetadata();
        Set<String> regions = new LinkedHashSet<>();
        regions.add(key.arn().split(":")[3]);
        if (key.multiRegionConfiguration() != null)
        {
            MultiRegionKey primary =
                    key.multiRegionConfiguration().primaryKey();
            if (primary != null)
            {
                regions.add(primary.region());
            }
            key.multiRegionConfiguration().replicaKeys()
                    .forEach(replica -> regions.add(replica.region()));
        }
        return new Answer(regions.stream()
                .map(region -> new Held(question.id(), region)).toList(),
                true);
    }

    /**
     * Where a Google Cloud Storage bucket is.
     *
     * @param question the question
     * @param client   the client
     * @return the answer
     */
    private static Answer gcs(Question question, Storage client)
    {
        Bucket found = client.get(question.name(), Storage.BucketGetOption
                .fields(Storage.BucketField.LOCATION,
                        Storage.BucketField.CUSTOM_PLACEMENT_CONFIG));
        if (found == null || found.getLocation() == null)
        {
            return Answer.none();
        }
        String location = found.getLocation().toLowerCase(Locale.ROOT);
        List<String> regions = found.getCustomPlacementConfig() == null
                || found.getCustomPlacementConfig().getDataLocations() == null
                        ? DUAL_REGIONS.getOrDefault(location,
                                List.of(location))
                        : found.getCustomPlacementConfig()
                                .getDataLocations();
        return new Answer(regions.stream().map(region -> new Held(
                question.id(), region.toLowerCase(Locale.ROOT))).toList(),
                true);
    }

    /**
     * The S3 client for a region, made once.
     *
     * @param question the question, for its endpoint and login
     * @param region   the region; null for the node's own
     * @return the client
     */
    private S3Client s3(Question question, String region)
    {
        List<Object> key = new ArrayList<>();
        key.add(region);
        key.add(question.endpoint());
        key.add(question.login());
        return s3.computeIfAbsent(key, ignored ->
        {
            S3ClientBuilder builder = S3Client.builder()
                    .overrideConfiguration(limits())
                    .httpClientBuilder(ApacheHttpClient.builder());
            if (region != null)
            {
                builder.region(Region.of(region));
            }
            if (question.endpoint() != null)
            {
                builder.endpointOverride(URI.create(question.endpoint()))
                        .forcePathStyle(true);
            }
            if (question.login() != null)
            {
                builder.credentialsProvider(StaticCredentialsProvider
                        .create(credentials(question.login())));
            }
            return builder.build();
        });
    }

    /**
     * The KMS client for a question, made once a region.
     *
     * @param question the question
     * @return the client
     */
    private KmsClient kms(Question question)
    {
        List<Object> key = new ArrayList<>();
        key.add(question.region());
        key.add(question.endpoint());
        return kms.computeIfAbsent(key, ignored ->
        {
            KmsClientBuilder builder = KmsClient.builder()
                    .overrideConfiguration(limits())
                    .httpClientBuilder(ApacheHttpClient.builder());
            if (question.region() != null)
            {
                builder.region(Region.of(question.region()));
            }
            if (question.endpoint() != null)
            {
                builder.endpointOverride(URI.create(question.endpoint()));
            }
            return builder.build();
        });
    }

    /**
     * The AWS credentials of a login set beside a bucket.
     *
     * @param login the login
     * @return the credentials
     */
    private static AwsCredentials credentials(Login login)
    {
        return login.token() == null
                ? AwsBasicCredentials.create(login.id(), login.secret())
                : AwsSessionCredentials.create(login.id(), login.secret(),
                        login.token());
    }

    /**
     * How long calls may take, so that a provider that doesn't answer
     * can't hold a start for long.
     *
     * @return the limits
     */
    private static ClientOverrideConfiguration limits()
    {
        return ClientOverrideConfiguration.builder().apiCallTimeout(CALL)
                .apiCallAttemptTimeout(ATTEMPT).build();
    }
}
