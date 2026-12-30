/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.control;

import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.stage.admin.AuditRecord;
import jakarta.servlet.http.HttpServletRequest;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Where a control API call comes from (DATA-BOUNDARY.md, B5): the address
 * of the connection itself, or, when that is a proxy the operator named
 * ({@code sdh.control.trusted-proxies}), the address the proxy says it
 * was called from, in {@code X-Forwarded-For}. From anywhere else the
 * header is ignored, since any caller can send one. The header is read
 * from its end, where each proxy adds the address it saw, past the named
 * proxies, to the first address that isn't one; what is before that is
 * the caller's own word and isn't read.
 *
 * <p>An address is a network's, not a person's or a country's: the
 * identity provider enforces where people sign in from.
 *
 * @param client where the call comes from; null if a named proxy gave
 *               something that isn't an address
 * @param peer   the connection's own address; null if there is none
 * @author Jonas Barnett
 * @since 0.1.0
 */
record CallOrigin(InetAddress client, InetAddress peer)
{

    /** The header a proxy adds the address it was called from to. */
    static final String HEADER = "X-Forwarded-For";

    /** What is audited for an address that can't be told. */
    static final String UNKNOWN = "unknown";

    /** The request attribute the origin is kept in. */
    private static final String KEPT = CallOrigin.class.getName();

    /**
     * Tells a request's origin, and keeps it with the request.
     *
     * @param request the request
     * @param proxies the proxies whose header is believed
     * @return it
     */
    static CallOrigin keep(HttpServletRequest request,
            List<NetworkRange> proxies)
    {
        CallOrigin origin = of(request.getRemoteAddr(), Collections.list(
                request.getHeaders(HEADER)), proxies);
        request.setAttribute(KEPT, origin);
        return origin;
    }

    /**
     * The origin kept with a request.
     *
     * @param request the request
     * @return it; one that tells nothing if none was kept
     */
    static CallOrigin of(HttpServletRequest request)
    {
        return request.getAttribute(KEPT) instanceof CallOrigin origin
                ? origin : new CallOrigin(null, null);
    }

    /**
     * Tells an origin.
     *
     * @param connection the connection's own address
     * @param headers    the {@code X-Forwarded-For} headers, in order
     * @param proxies    the proxies whose header is believed
     * @return it
     */
    static CallOrigin of(String connection, List<String> headers,
            List<NetworkRange> proxies)
    {
        InetAddress peer = NetworkRange.address(connection);
        if (peer == null || !in(peer, proxies))
        {
            return new CallOrigin(peer, peer);
        }
        List<String> hops = new ArrayList<>();
        headers.forEach(each -> hops.addAll(Arrays.asList(
                each.split(",", -1))));
        InetAddress client = peer;
        for (String hop : hops.reversed())
        {
            InetAddress teller = client;
            client = NetworkRange.address(bare(hop.strip()));
            // A proxy that names itself was called from inside itself, by a
            // port-forward: what stands before that is the caller's own.
            if (client == null || !in(client, proxies)
                    || client.equals(teller))
            {
                break;
            }
        }
        return new CallOrigin(client, peer);
    }

    /**
     * Whether the call comes from one of the networks. One whose origin
     * can't be told comes from none.
     *
     * @param networks the networks
     * @return true if so
     */
    boolean from(List<NetworkRange> networks)
    {
        return client != null && in(client, networks);
    }

    /**
     * Adds the origin to an audit event: the caller's address, and the
     * proxy's if it came through one.
     *
     * @param audit the event
     */
    void audit(AuditRecord audit)
    {
        audit.add(Attr.CLIENT_ADDRESS, text(client));
        if (proxied())
        {
            audit.add(Attr.PEER_ADDRESS, text(peer));
        }
    }

    /**
     * The origin as an event's first fields, for a call with no operator.
     *
     * @return them
     */
    Fields fields()
    {
        Fields fields = Fields.of(Attr.CLIENT_ADDRESS, text(client));
        return proxied() ? fields.with(Attr.PEER_ADDRESS, text(peer))
                : fields;
    }

    /**
     * Whether the call came through a named proxy.
     *
     * @return true if so
     */
    private boolean proxied()
    {
        return peer != null && !peer.equals(client);
    }

    /**
     * An address as audited.
     *
     * @param address the address; null if it can't be told
     * @return it, as text
     */
    private static String text(InetAddress address)
    {
        return address == null ? UNKNOWN : address.getHostAddress();
    }

    /**
     * An address without the port some proxies add to it, or the brackets
     * around an IPv6 one.
     *
     * @param hop the address, as in the header
     * @return the address alone
     */
    private static String bare(String hop)
    {
        if (hop.startsWith("["))
        {
            int end = hop.indexOf(']');
            return end < 0 ? hop : hop.substring(1, end);
        }
        int colon = hop.indexOf(':');
        return colon > 0 && colon == hop.lastIndexOf(':')
                ? hop.substring(0, colon) : hop;
    }

    /**
     * Whether an address is in one of the ranges.
     *
     * @param address the address
     * @param ranges  the ranges
     * @return true if so
     */
    private static boolean in(InetAddress address, List<NetworkRange> ranges)
    {
        return ranges.stream().anyMatch(each -> each.contains(address));
    }
}
