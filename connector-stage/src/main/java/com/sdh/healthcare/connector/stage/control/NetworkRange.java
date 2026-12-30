/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.control;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;

/**
 * A range of network addresses, in CIDR form ({@code 10.20.0.0/16},
 * {@code 2001:db8::/32}), or one address. Nothing here resolves a name.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class NetworkRange
{

    /** An IPv4 address in full: four numbers. */
    private static final Pattern IPV4 =
            Pattern.compile("[0-9]{1,3}(\\.[0-9]{1,3}){3}");

    /** What an IPv6 address may be written with. */
    private static final Pattern IPV6 =
            Pattern.compile("[0-9A-Fa-f:.]*:[0-9A-Fa-f:.]*");

    /** The first address, as bytes. */
    private final byte[] first;

    /** How many leading bits every address of the range shares. */
    private final int prefix;

    /**
     * Holds a range.
     *
     * @param first  its first address
     * @param prefix its prefix's length, in bits
     */
    private NetworkRange(byte[] first, int prefix)
    {
        this.first = first;
        this.prefix = prefix;
    }

    /**
     * Reads a range.
     *
     * @param text the range, or one address
     * @return it
     * @throws IllegalArgumentException if it isn't one, or has bits set
     *                                  past its prefix, which is more often
     *                                  a slip than meant
     */
    static NetworkRange of(String text)
    {
        String given = text.strip();
        int slash = given.indexOf('/');
        InetAddress address = address(slash < 0 ? given
                : given.substring(0, slash));
        if (address == null)
        {
            throw new IllegalArgumentException("Not a network");
        }
        byte[] bytes = address.getAddress();
        int bits = bytes.length * Byte.SIZE;
        int prefix = bits;
        if (slash >= 0)
        {
            String length = given.substring(slash + 1);
            prefix = length.matches("[0-9]{1,3}") ? Integer.parseInt(length)
                    : -1;
        }
        // An IPv4 address written as IPv6 is read as IPv4, whose prefix
        // is another length: refused rather than guessed at.
        if (prefix < 0 || prefix > bits
                || bytes.length == 4 && given.contains(":")
                || !Arrays.equals(bytes, masked(bytes, prefix)))
        {
            throw new IllegalArgumentException("Not a network");
        }
        return new NetworkRange(bytes, prefix);
    }

    /**
     * Reads a setting's ranges.
     *
     * @param values  the values; null for none
     * @param setting the setting's name, for the message
     * @return the ranges, blanks left out
     * @throws IllegalArgumentException if one isn't a range
     */
    static List<NetworkRange> all(List<String> values, String setting)
    {
        List<NetworkRange> ranges = new ArrayList<>();
        for (String value : values == null ? List.<String>of() : values)
        {
            if (value == null || value.isBlank())
            {
                continue;
            }
            try
            {
                ranges.add(of(value));
            }
            catch (IllegalArgumentException wrong)
            {
                throw new IllegalArgumentException(setting + " must list"
                        + " networks such as 10.20.0.0/16 or 2001:db8::/32,"
                        + " with no bits set past the prefix, or single"
                        + " addresses");
            }
        }
        return List.copyOf(ranges);
    }

    /**
     * Reads an address, never a name.
     *
     * @param text the address; an IPv6 zone is left out
     * @return it; null if it isn't one
     */
    static InetAddress address(String text)
    {
        if (text == null)
        {
            return null;
        }
        int zone = text.indexOf('%');
        String plain = zone < 0 ? text : text.substring(0, zone);
        if (!IPV4.matcher(plain).matches() && !IPV6.matcher(plain).matches())
        {
            return null;
        }
        try
        {
            return InetAddress.ofLiteral(plain);
        }
        catch (IllegalArgumentException wrong)
        {
            return null;
        }
    }

    /**
     * Whether an address is in the range.
     *
     * @param address the address
     * @return true if so
     */
    boolean contains(InetAddress address)
    {
        byte[] bytes = address.getAddress();
        return bytes.length == first.length
                && Arrays.equals(first, masked(bytes, prefix));
    }

    /**
     * Whether the range is every address of its kind.
     *
     * @return true for {@code 0.0.0.0/0} and {@code ::/0}
     */
    boolean everything()
    {
        return prefix == 0;
    }

    /**
     * An address with the bits past a prefix cleared.
     *
     * @param bytes  the address
     * @param prefix the prefix's length, in bits
     * @return a copy, cleared
     */
    private static byte[] masked(byte[] bytes, int prefix)
    {
        byte[] masked = bytes.clone();
        for (int bit = prefix; bit < masked.length * Byte.SIZE; bit++)
        {
            masked[bit / Byte.SIZE] &= (byte) ~(0x80 >> bit % Byte.SIZE);
        }
        return masked;
    }
}
