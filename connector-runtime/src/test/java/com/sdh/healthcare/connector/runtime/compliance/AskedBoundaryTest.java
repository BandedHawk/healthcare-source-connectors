/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.runtime.compliance.ComplianceConfiguration.ComplianceGuard;
import com.sdh.healthcare.connector.runtime.compliance.ComplianceRules.Finding;
import com.sdh.healthcare.connector.runtime.compliance.DataBoundary.Destination;
import com.sdh.healthcare.connector.runtime.compliance.DataBoundary.Source;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Answer;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Held;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Kind;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Question;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.mock.env.MockEnvironment;

/**
 * Tests the data boundary with a provider's answers: what it says stands
 * in place of the settings, copies count, and what it won't say must be
 * declared.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AskedBoundaryTest
{

    /** The finding for the bucket's place. */
    private static final Finding BUCKET_OUTSIDE = new Finding(
            ComplianceCheck.DATA_BOUNDARY, "sdh.storage.catalog.warehouse");

    /** The finding for a bucket not told of. */
    private static final Finding BUCKET_UNKNOWN = new Finding(
            ComplianceCheck.DATA_LOCATION, "sdh.storage.catalog.warehouse");

    /** The questions asked. */
    private final List<Question> asked = new ArrayList<>();

    /** Creates the tests; JUnit runs each test on a new instance. */
    AskedBoundaryTest()
    {
    }

    /**
     * A stage in Canada with a bucket and a key.
     *
     * @return the settings, to change one at a time
     */
    private static Map<String, String> canada()
    {
        Map<String, String> settings = new TreeMap<>();
        settings.put(ComplianceRules.PROFILE, "none");
        settings.put(DataBoundary.BOUNDARY, "CA");
        settings.put(DataBoundary.LOCATIONS, "cluster=ca-central-1");
        settings.put("sdh.storage.catalog.warehouse", "s3://silver/w");
        settings.put("sdh.storage.catalog.client.region", "ca-central-1");
        settings.put("sdh.crypto.wrap-provider", "aws-kms");
        settings.put("sdh.crypto.sign-provider", "aws-kms");
        settings.put("sdh.crypto.aws.region", "ca-central-1");
        settings.put("sdh.crypto.keys.records-kek", "alias/Records");
        settings.put("sdh.crypto.keys.signing.key-ref", "alias/signing");
        return settings;
    }

    /**
     * A provider that answers with the regions given, by destination, and
     * otherwise that all is in Montreal; {@code -} is no answer, and a
     * name before a colon is a copy's.
     *
     * @param answers the answers
     * @return the provider
     */
    private LocationAsker provider(Map<String, String> answers)
    {
        return question ->
        {
            asked.add(question);
            String answer = answers.getOrDefault(question.id(),
                    "ca-central-1");
            boolean whole = !answer.endsWith("-?");
            answer = answer.replace("-?", "");
            List<Held> held = new ArrayList<>();
            for (String each : answer.isEmpty() ? new String[0]
                    : answer.split(","))
            {
                String[] parts = each.split("@");
                held.add(parts.length == 1 ? new Held(question.id(), each)
                        : new Held(parts[0], "none".equals(parts[1]) ? null
                                : parts[1]));
            }
            return new Answer(held, whole);
        };
    }

    /**
     * The findings with a provider's answers.
     *
     * @param settings the settings
     * @param answers  the answers, as {@link #provider}
     * @return the findings
     */
    private List<Finding> findings(Map<String, String> settings,
            Map<String, String> answers)
    {
        return DataBoundary.of(settings, provider(answers)).findings();
    }

    /** With everything inside, nothing is found, and the source says so. */
    @Test
    void whatTheProviderPlacesInsidePasses()
    {
        DataBoundary boundary = DataBoundary.of(canada(),
                provider(Map.of()));

        assertThat(boundary.findings()).isEmpty();
        assertThat(boundary.answered()).isTrue();
        assertThat(boundary.destinations()).filteredOn(each ->
                each.source() == Source.FOUND).extracting(Destination::id)
                .containsExactlyInAnyOrder("s3://silver", "alias/records",
                        "alias/signing");
        // An alias's capitals count; the bucket is asked near its region.
        assertThat(asked).extracting(Question::name)
                .containsExactlyInAnyOrder("silver", "alias/Records",
                        "alias/signing");
        assertThat(asked).extracting(Question::region)
                .containsOnly("ca-central-1");
    }

    /** With no boundary, no provider is asked. */
    @Test
    void withNoBoundaryNothingIsAsked()
    {
        Map<String, String> settings = canada();
        settings.remove(DataBoundary.BOUNDARY);

        assertThat(findings(settings, Map.of())).isEmpty();
        assertThat(asked).isEmpty();
    }

    /** A bucket is where the provider says, not where the settings do. */
    @Test
    void aBucketElsewhereThanItsSettingIsRefused()
    {
        assertThat(findings(canada(), Map.of("s3://silver", "us-east-2")))
                .containsExactly(BUCKET_OUTSIDE);
    }

    /** A bucket's replica outside is refused, and a crossing allows it. */
    @Test
    void aReplicaOutsideIsRefusedUnlessACrossing()
    {
        Map<String, String> settings = canada();
        Map<String, String> answers = Map.of("s3://silver",
                "ca-central-1,s3://copy@us-east-1");
        assertThat(findings(settings, answers))
                .containsExactly(BUCKET_OUTSIDE);

        settings.put("sdh.compliance.crossings[0].destination", "s3://copy");
        settings.put("sdh.compliance.crossings[0].location", "US");
        settings.put("sdh.compliance.crossings[0].data", "phi");
        settings.put("sdh.compliance.crossings[0].basis", "PIA-7");
        DataBoundary boundary = DataBoundary.of(settings, provider(answers));
        assertThat(boundary.findings()).isEmpty();
        assertThat(boundary.crossed()).extracting(Destination::id)
                .containsExactly("s3://copy");
    }

    /** A replica whose region S3 won't tell is refused until declared. */
    @Test
    void aReplicaOfNoKnownRegionMustBeDeclared()
    {
        Map<String, String> settings = canada();
        Map<String, String> answers = Map.of("s3://silver",
                "ca-central-1,s3://copy@none");
        assertThat(findings(settings, answers))
                .containsExactly(BUCKET_UNKNOWN);

        settings.put(DataBoundary.LOCATIONS,
                "cluster=ca-central-1,s3://copy=ca-west-1");
        assertThat(findings(settings, answers)).isEmpty();
    }

    /**
     * A key's replica outside is refused; each place it is allowed in is
     * a crossing of its own.
     */
    @Test
    void aKeysReplicasCount()
    {
        Map<String, String> settings = canada();
        Map<String, String> answers = Map.of("alias/records",
                "ca-central-1,us-east-1,eu-west-1");
        assertThat(findings(settings, answers)).containsExactly(new Finding(
                ComplianceCheck.DATA_BOUNDARY,
                "sdh.crypto.keys.records-kek"));

        // Declared where one of them is, it isn't misdeclared.
        settings.put(DataBoundary.LOCATIONS,
                "cluster=ca-central-1,alias/records=ca-central-1");
        for (int i = 0; i < 2; i++)
        {
            String crossing = "sdh.compliance.crossings[" + i + "].";
            settings.put(crossing + "destination", "alias/Records");
            settings.put(crossing + "location", i == 0 ? "US" : "IE");
            settings.put(crossing + "data", "none");
            settings.put(crossing + "basis", "PIA-7");
        }
        assertThat(findings(settings, answers)).isEmpty();
    }

    /** What the provider won't tell of is refused, waived or declared. */
    @Test
    void whatIsntAnsweredMustBeDeclared()
    {
        Map<String, String> settings = canada();
        Map<String, String> answers = Map.of("s3://silver", "-?",
                "alias/records", "-?");
        assertThat(findings(settings, answers)).containsExactlyInAnyOrder(
                BUCKET_UNKNOWN, new Finding(ComplianceCheck.DATA_LOCATION,
                        "sdh.crypto.keys.records-kek"));

        settings.put(DataBoundary.LOCATIONS, "cluster=ca-central-1,"
                + "s3://silver=ca-central-1,aws-kms=ca-central-1");
        DataBoundary boundary = DataBoundary.of(settings, provider(answers));
        assertThat(boundary.findings()).isEmpty();
        assertThat(boundary.unknown()).isEmpty();
        assertThat(boundary.answered()).isFalse();
        assertThat(boundary.declaredOnly()).containsExactlyInAnyOrder(
                "s3://silver", "alias/records");
    }

    /** A bucket located, but not its copies, is refused too. */
    @Test
    void copiesThatArentToldOfAreRefused()
    {
        assertThat(findings(canada(),
                Map.of("s3://silver", "ca-central-1-?")))
                .containsExactly(BUCKET_UNKNOWN);
    }

    /** A declaration can't hide what the provider tells. */
    @Test
    void aDeclarationCannotHideTheProvidersAnswer()
    {
        Map<String, String> settings = canada();
        settings.put(DataBoundary.LOCATIONS,
                "cluster=ca-central-1,s3://silver=ca-west-1");
        // The settings' own region is no answer to compare it with here.
        settings.remove("sdh.storage.catalog.client.region");

        assertThat(findings(settings, Map.of())).containsExactly(
                new Finding(ComplianceCheck.DATA_LOCATION,
                        DataBoundary.LOCATIONS));
    }

    /**
     * A bucket with no region set is found by asking; the settings alone
     * leave it to that.
     */
    @Test
    void aBucketWithNoRegionIsAskedAbout()
    {
        Map<String, String> settings = canada();
        settings.remove("sdh.storage.catalog.client.region");

        assertThat(DataBoundary.of(settings).findings()).isEmpty();
        assertThat(findings(settings, Map.of())).isEmpty();
        assertThat(findings(settings, Map.of("s3://silver", "us-east-2")))
                .containsExactly(BUCKET_OUTSIDE);
    }

    /** Behind an access point, each bucket it leads to counts. */
    @Test
    void anAccessPointIsWhereItLeads()
    {
        Map<String, String> settings = canada();
        String arn = "arn:aws:s3::123456789012:accesspoint/m1.mrap";
        settings.put("sdh.storage.catalog.s3.access-points.silver", arn);

        assertThat(DataBoundary.of(settings).findings()).isEmpty();
        assertThat(findings(settings, Map.of(arn,
                "s3://a@ca-central-1,s3://b@ca-west-1"))).isEmpty();
        assertThat(asked).extracting(Question::kind)
                .contains(Kind.S3_ACCESS_POINT)
                .doesNotContain(Kind.S3_BUCKET);
        assertThat(findings(settings, Map.of(arn,
                "s3://a@ca-central-1,s3://b@us-west-2"))).contains(
                new Finding(ComplianceCheck.DATA_BOUNDARY,
                        "sdh.storage.catalog.s3.access-points.silver"));
    }

    /**
     * A store or KMS of another maker isn't asked; AWS behind a private
     * endpoint is.
     *
     * @param endpoint the endpoint
     */
    @ParameterizedTest
    @ValueSource(strings = {"http://seaweedfs.sdh-infra.svc:8333",
        "https://bucket.vpce-1.s3.ca-central-1.vpce.amazonaws.com",
        "https://amazonaws.com.evil.example"})
    void onlyTheProviderIsAsked(String endpoint)
    {
        Map<String, String> settings = canada();
        settings.put("sdh.storage.catalog.s3.endpoint", endpoint);
        settings.put("sdh.crypto.aws.endpoint", endpoint);

        findings(settings, Map.of());

        if (endpoint.endsWith("vpce.amazonaws.com"))
        {
            assertThat(asked).hasSize(3).extracting(Question::endpoint)
                    .containsOnly(endpoint);
        }
        else
        {
            assertThat(asked).isEmpty();
        }
    }

    /** The intake's bucket, a login set beside a bucket, and GCS. */
    @Test
    void findsEveryBucketToAskAbout()
    {
        Map<String, String> settings = canada();
        settings.put("sdh.landing.source.type", "s3");
        settings.put("sdh.landing.source.bucket.name", "intake");
        settings.put("sdh.landing.source.bucket.access-key-id", "id");
        settings.put("sdh.landing.source.bucket.secret-access-key", "s3cr3t");
        settings.put("sdh.x.warehouse", "gs://gold/w");
        settings.put("sdh.crypto.keys.other-keks", "alias/a,alias/b");

        findings(settings, Map.of());

        assertThat(asked).extracting(Question::id).containsExactlyInAnyOrder(
                "s3://silver", "s3://intake", "gs://gold", "alias/records",
                "alias/signing", "alias/a", "alias/b");
        assertThat(asked.toString()).doesNotContain("s3cr3t");
    }

    /**
     * The guard asks before anything else is made, refuses what is found
     * outside, and doesn't ask for settings that are refused anyway.
     */
    @Test
    void theGuardAsksAndRefuses()
    {
        Map<String, String> settings = canada();
        assertThatThrownBy(() -> guard(settings,
                Map.of("s3://silver", "us-east-2")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("data-boundary:"
                        + " sdh.storage.catalog.warehouse")
                .hasMessageNotContaining("silver");
        assertThat(ComplianceGuard.lastOutcome().passed()).isFalse();

        guard(settings, Map.of());
        assertThat(ComplianceGuard.newWatch()).isNotNull();

        settings.put(ComplianceRules.WAIVE + "data-location", "Moving");
        guard(settings, Map.of("s3://silver", "-?"));
        assertThat(ComplianceGuard.lastOutcome().waived())
                .containsEntry(BUCKET_UNKNOWN, "Moving");

        settings.remove(ComplianceRules.WAIVE + "data-location");
        settings.put(DataBoundary.LOCATIONS, "cluster=us-east-2");
        asked.clear();
        assertThatThrownBy(() -> guard(settings, Map.of()))
                .isInstanceOf(IllegalStateException.class);
        assertThat(asked).isEmpty();

        settings.remove(DataBoundary.BOUNDARY);
        guard(settings, Map.of());
        assertThat(asked).isEmpty();
        assertThat(ComplianceGuard.newWatch()).isNull();
    }

    /**
     * Runs the guard as a start does.
     *
     * @param settings the settings
     * @param answers  the provider's answers
     */
    private void guard(Map<String, String> settings,
            Map<String, String> answers)
    {
        MockEnvironment environment = new MockEnvironment();
        settings.forEach(environment::setProperty);
        ComplianceGuard guard = new ComplianceGuard(
                option -> Optional.empty(), null, () -> provider(answers));
        guard.setEnvironment(environment);
        guard.postProcessBeanFactory(null);
    }

    /**
     * The daily pass audits what changed, once, and counts what is
     * outside or unknown; an answer that fails changes nothing.
     *
     * @param output what was logged
     */
    @Test
    @ExtendWith(OutputCaptureExtension.class)
    void theWatchAuditsWhatChanged(CapturedOutput output)
    {
        Map<String, String> settings = canada();
        AtomicReference<Map<String, String>> answers =
                new AtomicReference<>(Map.of());
        AtomicReference<DataBoundary> now = new AtomicReference<>();
        LocationWatch watch = new LocationWatch(
                DataBoundary.of(settings, provider(Map.of())), () ->
                {
                    now.set(DataBoundary.of(settings,
                            provider(answers.get())));
                    return now.get();
                }, Duration.ofDays(1), false);

        assertThat(watch.pass()).isTrue();
        assertThat(output).doesNotContain("compliance.location_changed");

        answers.set(Map.of("s3://silver",
                "ca-central-1,s3://copy@us-east-1"));
        assertThat(watch.pass()).isTrue();
        assertThat(watch.pass()).isTrue();
        assertThat(now.get().outside()).hasSize(1);
        assertThat(output.toString().split("compliance.location_changed"))
                .hasSize(2);
        assertThat(output).containsPattern("location_changed"
                + " .*destination=s3://copy location=us-east-1"
                + " outcome=outside");

        // Not answered: what was known stands, and nothing is "gone".
        answers.set(Map.of("s3://silver", "-?"));
        assertThat(watch.pass()).isFalse();
        assertThat(now.get().unknown()).containsExactly("s3://silver");
        assertThat(output).doesNotContain("outcome=gone");

        answers.set(Map.of());
        assertThat(watch.pass()).isTrue();
        assertThat(output).containsPattern("destination=s3://copy"
                + " location=us-east-1 outcome=gone");
    }

    /** A pass that fails is told as unanswered, and doesn't throw. */
    @Test
    void aFailedPassIsAskedAgain()
    {
        LocationWatch watch = new LocationWatch(
                DataBoundary.of(canada(), provider(Map.of())), () ->
                {
                    throw new IllegalStateException("no network");
                }, Duration.ofDays(1), false);

        assertThat(watch.pass()).isFalse();
    }

    /**
     * A mistyped interval is refused, by its setting's name.
     *
     * @param interval the interval
     */
    @ParameterizedTest
    @ValueSource(strings = {"daily", "5s", "-1h"})
    void aMistypedIntervalIsRefused(String interval)
    {
        assertThatThrownBy(() -> LocationWatch.interval(
                Map.of(LocationWatch.INTERVAL, interval)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(LocationWatch.INTERVAL)
                .hasMessageNotContaining(interval);
        assertThat(LocationWatch.interval(Map.of()))
                .isEqualTo(Duration.ofDays(1));
    }
}
