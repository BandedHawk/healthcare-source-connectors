/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.regions.Region;

/**
 * The list of the clouds' regions (docs/security/DATA-BOUNDARY.md, R1).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class CloudRegionsTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    CloudRegionsTest()
    {
    }

    /**
     * Every region the AWS SDK knows is listed, so an SDK that brings a
     * new one fails here until its country is added. One's country isn't
     * published.
     */
    @Test
    void listsEveryRegionOfTheAwsSdk()
    {
        List<String> missing = Region.regions().stream()
                .filter(region -> !region.isGlobalRegion()).map(Region::id)
                .filter(id -> CloudRegions.country(id).isEmpty()).toList();

        assertThat(missing).containsExactly("eu-isoe-west-1");
    }

    /** Every country is an ISO 3166-1 code. */
    @Test
    void everyCountryIsACode()
    {
        assertThat(CloudRegions.all().values())
                .extracting(CloudRegions.Region::country)
                .isSubsetOf(Arrays.asList(Locale.getISOCountries()));
        assertThat(CloudRegions.country("CA-Central-1")).contains("CA");
        assertThat(CloudRegions.country("us-east-2")).contains("US");
    }

    /** A cloud's host tells its region, from the right; others don't. */
    @Test
    void readsARegionFromACloudsHost()
    {
        assertThat(CloudRegions.inHost("kms.ca-central-1.amazonaws.com"))
                .contains("ca-central-1");
        assertThat(CloudRegions.inHost(
                "db.abc.us-east-2.rds.amazonaws.com")).contains("us-east-2");
        // A bucket named as a region, in another.
        assertThat(CloudRegions.inHost(
                "ca-central-1.s3.us-east-2.amazonaws.com"))
                .contains("us-east-2");
        assertThat(CloudRegions.inHost("s3.amazonaws.com")).isEmpty();
        assertThat(CloudRegions.inHost("us-east-2.example.com")).isEmpty();
        // Another cloud's region name isn't AWS's.
        assertThat(CloudRegions.inHost("eastus.amazonaws.com")).isEmpty();
    }
}
