/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import java.net.InetAddress;
import java.net.UnknownHostException;

/**
 * The address a listener binds (NETWORK.md §2): the push intake's, the
 * control API's and its probes', and a stage's ready port. Unset, a
 * listener binds every interface, as before; set, only the one address,
 * for a host with more than one network.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ListenAddress
{

    /** Not made: a holder of static methods. */
    private ListenAddress()
    {
    }

    /**
     * A listener's address, from its setting: an IPv4 or IPv6 address, or
     * a name the host resolves once, as the listener opens.
     *
     * @param value   the setting's value; null or blank for every
     *                interface
     * @param setting the setting's name, for the message
     * @return the address; null for every interface
     * @throws IllegalArgumentException if the value names no address
     */
    public static InetAddress of(String value, String setting)
    {
        if (value == null || value.isBlank())
        {
            return null;
        }
        try
        {
            return InetAddress.getByName(value.strip());
        }
        catch (UnknownHostException | SecurityException unknown)
        {
            throw new IllegalArgumentException(setting
                    + " names no address of this host's");
        }
    }
}
