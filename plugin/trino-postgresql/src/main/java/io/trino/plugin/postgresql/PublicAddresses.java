/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.postgresql;

import com.google.common.collect.ImmutableList;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.util.Arrays;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static java.lang.Integer.parseInt;

/**
 * Classifies IP addresses as public (globally routable) or not, following the
 * IANA IPv4 and IPv6 Special-Purpose Address Registries.
 * <p>
 * The classification is conservative. Every block in the registries is
 * non-public, including the anycast, AS112 and AMT blocks that the registries
 * mark as globally reachable, because none of them hosts general-purpose
 * services. IPv6 addresses outside the 2000::/3 global unicast range, and
 * IPv6 addresses with a zone (scope), are never public. Addresses that
 * translate or tunnel to IPv4, such as NAT64, 6to4 and Teredo addresses, are
 * non-public, because the IPv4 address they reach is not visible here.
 * IPv4-mapped IPv6 addresses are classified by their IPv4 address.
 */
final class PublicAddresses
{
    private static final List<AddressPrefix> NON_PUBLIC_IPV4_PREFIXES = ImmutableList.of(
            AddressPrefix.parse("0.0.0.0/8"), // "This network"
            AddressPrefix.parse("10.0.0.0/8"), // Private-Use
            AddressPrefix.parse("100.64.0.0/10"), // Shared Address Space
            AddressPrefix.parse("127.0.0.0/8"), // Loopback
            AddressPrefix.parse("169.254.0.0/16"), // Link Local
            AddressPrefix.parse("172.16.0.0/12"), // Private-Use
            AddressPrefix.parse("192.0.0.0/24"), // IETF Protocol Assignments
            AddressPrefix.parse("192.0.2.0/24"), // Documentation (TEST-NET-1)
            AddressPrefix.parse("192.31.196.0/24"), // AS112-v4
            AddressPrefix.parse("192.52.193.0/24"), // AMT
            AddressPrefix.parse("192.88.99.0/24"), // Deprecated 6to4 Relay Anycast
            AddressPrefix.parse("192.168.0.0/16"), // Private-Use
            AddressPrefix.parse("192.175.48.0/24"), // Direct Delegation AS112 Service
            AddressPrefix.parse("198.18.0.0/15"), // Benchmarking
            AddressPrefix.parse("198.51.100.0/24"), // Documentation (TEST-NET-2)
            AddressPrefix.parse("203.0.113.0/24"), // Documentation (TEST-NET-3)
            AddressPrefix.parse("224.0.0.0/4"), // Multicast
            AddressPrefix.parse("240.0.0.0/4")); // Reserved, including Limited Broadcast

    // Everything outside this range is non-public: the unspecified, loopback,
    // IPv4-compatible, NAT64 (64:ff9b::/96, 64:ff9b:1::/48), discard-only,
    // dummy, SRv6 SID, unique-local, site-local, link-local and multicast blocks
    private static final AddressPrefix IPV6_GLOBAL_UNICAST = AddressPrefix.parse("2000::/3");

    private static final List<AddressPrefix> NON_PUBLIC_IPV6_PREFIXES = ImmutableList.of(
            AddressPrefix.parse("2001::/23"), // IETF Protocol Assignments, including Teredo and Benchmarking
            AddressPrefix.parse("2001:db8::/32"), // Documentation
            AddressPrefix.parse("2002::/16"), // 6to4
            AddressPrefix.parse("2620:4f:8000::/48"), // Direct Delegation AS112 Service
            AddressPrefix.parse("3fff::/20")); // Documentation

    private PublicAddresses() {}

    public static boolean isPublicAddress(InetAddress address)
    {
        if (address instanceof Inet6Address ipv6Address && (ipv6Address.getScopeId() != 0 || ipv6Address.getScopedInterface() != null)) {
            return false;
        }
        byte[] bytes = unmapIpv4(address.getAddress());
        if (bytes.length == 4) {
            return NON_PUBLIC_IPV4_PREFIXES.stream().noneMatch(prefix -> prefix.contains(bytes));
        }
        if (bytes.length == 16) {
            return IPV6_GLOBAL_UNICAST.contains(bytes) && NON_PUBLIC_IPV6_PREFIXES.stream().noneMatch(prefix -> prefix.contains(bytes));
        }
        return false;
    }

    // Returns the IPv4 address of an IPv4-mapped IPv6 address (::ffff:0:0/96), or the address unchanged
    private static byte[] unmapIpv4(byte[] address)
    {
        if (address.length != 16) {
            return address;
        }
        for (int i = 0; i < 10; i++) {
            if (address[i] != 0) {
                return address;
            }
        }
        if (address[10] != (byte) 0xFF || address[11] != (byte) 0xFF) {
            return address;
        }
        return Arrays.copyOfRange(address, 12, 16);
    }

    private static final class AddressPrefix
    {
        private final byte[] network;
        private final int length;

        private AddressPrefix(byte[] network, int length)
        {
            checkArgument(length >= 0 && length <= network.length * 8, "Invalid prefix length: %s", length);
            this.network = network.clone();
            this.length = length;
            for (int bit = length; bit < network.length * 8; bit++) {
                checkArgument((network[bit / 8] & (0x80 >>> (bit % 8))) == 0, "Prefix has host bits set");
            }
        }

        public static AddressPrefix parse(String prefix)
        {
            int slash = prefix.indexOf('/');
            checkArgument(slash > 0, "Invalid prefix: %s", prefix);
            byte[] network = InetAddress.ofLiteral(prefix.substring(0, slash)).getAddress();
            return new AddressPrefix(network, parseInt(prefix.substring(slash + 1)));
        }

        public boolean contains(byte[] address)
        {
            if (address.length != network.length) {
                return false;
            }
            int fullBytes = length / 8;
            for (int i = 0; i < fullBytes; i++) {
                if (address[i] != network[i]) {
                    return false;
                }
            }
            int remainingBits = length % 8;
            if (remainingBits == 0) {
                return true;
            }
            int mask = (0xFF << (8 - remainingBits)) & 0xFF;
            return (address[fullBytes] & mask) == (network[fullBytes] & mask);
        }
    }
}
