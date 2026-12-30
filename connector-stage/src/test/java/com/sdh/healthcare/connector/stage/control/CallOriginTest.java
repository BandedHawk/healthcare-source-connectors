/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.control;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link CallOrigin} and {@link NetworkRange}: a header is believed
 * from a named proxy only, and read from its end (DATA-BOUNDARY.md, B5).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class CallOriginTest
{

    /** The named proxies. */
    private static final List<NetworkRange> PROXIES = NetworkRange.all(
            List.of("10.20.0.0/16", "2001:db8:1::/48"), "proxies");

    /** Creates the tests; JUnit runs each test on a new instance. */
    CallOriginTest()
    {
    }

    /** From anywhere but a named proxy, the header is ignored. */
    @Test
    void ignoresTheHeaderOfAnyoneElse()
    {
        assertThat(client("10.9.0.7", "203.0.113.9")).isEqualTo("10.9.0.7");
        assertThat(client("192.0.2.1", "10.20.0.1, 203.0.113.9"))
                .isEqualTo("192.0.2.1");
        CallOrigin none = CallOrigin.of("10.20.0.5",
                List.of("203.0.113.9"), List.of());
        assertThat(none.client().getHostAddress()).isEqualTo("10.20.0.5");
    }

    /**
     * From a named proxy, the origin is the last address that isn't a
     * proxy's: what a caller put before it is not read.
     */
    @Test
    void readsANamedProxysHeaderFromItsEnd()
    {
        assertThat(client("10.20.0.5", "203.0.113.9"))
                .isEqualTo("203.0.113.9");
        assertThat(client("10.20.0.5", "198.51.100.1, 203.0.113.9"))
                .isEqualTo("203.0.113.9");
        assertThat(client("10.20.0.5", "198.51.100.1", "203.0.113.9,"
                + " 10.20.3.4")).isEqualTo("203.0.113.9");
        assertThat(client("10.20.0.5", "203.0.113.9:51000"))
                .isEqualTo("203.0.113.9");
        assertThat(client("2001:db8:1::5", "[2001:db8:9::1]:443"))
                .isEqualTo("2001:db8:9:0:0:0:0:1");
        assertThat(client("10.20.0.5", "::ffff:203.0.113.9"))
                .isEqualTo("203.0.113.9");
        assertThat(client("10.20.0.5")).isEqualTo("10.20.0.5");
        assertThat(client("10.20.0.5", "10.20.0.6")).isEqualTo("10.20.0.6");
    }

    /** What isn't an address tells nothing, and is in no network. */
    @Test
    void tellsNothingOfWhatIsNoAddress()
    {
        List<NetworkRange> all = NetworkRange.all(List.of("0.0.0.0/0",
                "::/0"), "networks");
        for (String wrong : List.of("unknown", "", "evil.example", "1",
                "203.0.113.9, unknown", "300.1.1.1", "203.0.113.9,"))
        {
            CallOrigin origin = CallOrigin.of("10.20.0.5", List.of(wrong),
                    PROXIES);
            assertThat(origin.client()).as(wrong).isNull();
            assertThat(origin.from(all)).as(wrong).isFalse();
        }
        assertThat(CallOrigin.of(null, List.of(), PROXIES).from(all))
                .isFalse();
    }

    /** Ranges hold their own addresses, and malformed ones are refused. */
    @Test
    void readsRanges()
    {
        NetworkRange range = NetworkRange.of("172.16.0.0/12");
        assertThat(range.contains(NetworkRange.address("172.31.255.255")))
                .isTrue();
        assertThat(range.contains(NetworkRange.address("172.32.0.0")))
                .isFalse();
        assertThat(range.contains(NetworkRange.address("::1"))).isFalse();
        assertThat(NetworkRange.of("192.0.2.7").contains(
                NetworkRange.address("192.0.2.8"))).isFalse();
        assertThat(NetworkRange.of("2001:db8::/33").contains(
                NetworkRange.address("2001:db8:8000::1"))).isFalse();
        for (String wrong : List.of("10.0.0.1/8", "10.0.0.0/33", "10/8",
                "10.0.0.0/", "10.0.0.0/-1", "example.com", "::/129",
                "::ffff:10.0.0.0/104", "10.0.0.0/8/8"))
        {
            assertThatThrownBy(() -> NetworkRange.all(List.of(wrong), "x.y"))
                    .as(wrong).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageStartingWith("x.y must list networks");
        }
    }

    /**
     * The origin a connection's headers tell.
     *
     * @param connection the connection's address
     * @param headers    its headers
     * @return the client's address
     */
    private static String client(String connection, String... headers)
    {
        return CallOrigin.of(connection, List.of(headers), PROXIES).client()
                .getHostAddress();
    }

    /**
     * A proxy that names itself as its own caller was reached from inside
     * itself: nothing before that is believed.
     */
    @Test
    void believesNothingBeforeAProxyThatNamesItself()
    {
        CallOrigin origin = CallOrigin.of("10.0.0.9",
                List.of("203.0.113.9, 10.0.0.9"),
                List.of(NetworkRange.of("10.0.0.0/16")));
        assertThat(origin.client()).isEqualTo(
                NetworkRange.address("10.0.0.9"));
    }
}
