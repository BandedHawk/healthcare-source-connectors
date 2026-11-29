/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.InetAddress;
import org.junit.jupiter.api.Test;

/**
 * A listener's address setting (NETWORK.md §2).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ListenAddressTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    ListenAddressTest()
    {
    }

    /**
     * Unset or blank binds every interface; an IPv4 or IPv6 address is
     * itself; a name that resolves to nothing is refused, naming the
     * setting.
     *
     * @throws Exception if an address can't be made
     */
    @Test
    void readsAnAddressOrNone() throws Exception
    {
        assertThat(ListenAddress.of(null, "s")).isNull();
        assertThat(ListenAddress.of("  ", "s")).isNull();
        assertThat(ListenAddress.of(" 10.0.4.7 ", "s"))
                .isEqualTo(InetAddress.getByName("10.0.4.7"));
        assertThat(ListenAddress.of("::1", "s"))
                .isEqualTo(InetAddress.getByName("::1"));
        assertThatThrownBy(() -> ListenAddress.of("no-such-host.invalid",
                "sdh.control.address"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("sdh.control.address names no address of this"
                        + " host's");
    }
}
