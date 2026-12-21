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

import com.google.common.base.CharMatcher;
import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.Resources;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Map;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.plugin.postgresql.PublicAddresses.isPublicAddress;
import static java.lang.System.arraycopy;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPublicAddresses
{
    @Test
    public void testVectors()
            throws IOException
    {
        Map<String, Boolean> vectors = loadVectors();
        assertThat(vectors).hasSize(152);
        assertThat(vectors).containsValues(true, false);
        vectors.forEach((address, expected) ->
                assertThat(isPublicAddress(InetAddress.ofLiteral(address)))
                        .describedAs(address)
                        .isEqualTo(expected));
    }

    @Test
    public void testVectorsAsIpv4MappedIpv6()
            throws IOException
    {
        // Every IPv4 vector has the same verdict as an IPv4-mapped IPv6 address that the JDK keeps as IPv6
        for (Map.Entry<String, Boolean> vector : loadVectors().entrySet()) {
            InetAddress address = InetAddress.ofLiteral(vector.getKey());
            if (address instanceof Inet4Address) {
                Inet6Address mapped = ipv4Mapped(address);
                assertThat(isPublicAddress(mapped))
                        .describedAs("%s mapped as %s", vector.getKey(), mapped)
                        .isEqualTo(vector.getValue());
            }
        }
    }

    @Test
    public void testZonedIpv6()
            throws IOException
    {
        // An IPv6 address with a zone is never public, whatever the address
        for (Map.Entry<String, Boolean> vector : loadVectors().entrySet()) {
            InetAddress address = InetAddress.ofLiteral(vector.getKey());
            if (address instanceof Inet6Address) {
                InetAddress zoned = Inet6Address.getByAddress(null, address.getAddress(), 1);
                assertThat(isPublicAddress(zoned))
                        .describedAs(zoned.toString())
                        .isFalse();
            }
        }
        assertThat(isPublicAddress(Inet6Address.getByAddress(null, InetAddress.ofLiteral("2606:4700:4700::1111").getAddress(), 1))).isFalse();
        assertThat(isPublicAddress(Inet6Address.getByAddress(null, InetAddress.ofLiteral("fe80::1").getAddress(), 1))).isFalse();
        assertThat(isPublicAddress(Inet6Address.getByAddress(null, InetAddress.ofLiteral("2606:4700:4700::1111").getAddress(), 0))).isTrue();
    }

    @Test
    public void testJdkIpv4MappedLiterals()
            throws UnknownHostException
    {
        // The JDK turns IPv4-mapped literals into IPv4 addresses
        assertThat(InetAddress.getByName("::ffff:10.0.0.1")).isInstanceOf(Inet4Address.class);
        assertThat(isPublicAddress(InetAddress.getByName("::ffff:10.0.0.1"))).isFalse();
        assertThat(isPublicAddress(InetAddress.getByName("::ffff:127.0.0.1"))).isFalse();
        assertThat(isPublicAddress(InetAddress.getByName("::ffff:8.8.8.8"))).isTrue();
    }

    @Test
    public void testAdditionalAddresses()
    {
        assertNotPublic(
                "0.0.0.1",
                "10.0.0.1",
                "100.100.100.100",
                "127.0.0.0",
                "172.20.1.1",
                "192.31.196.1",
                "192.52.193.1",
                "192.168.1.1",
                "192.175.48.1",
                "224.0.0.251",
                "254.255.255.255",
                "::1:0:0:0",
                "64:ff9b::",
                "64:ff9b::ffff:ffff",
                "2001:0:ffff:ffff:ffff:ffff:ffff:ffff",
                "2001:3::1",
                "2001:4:112::1",
                "2001:10::1",
                "2001:20::1",
                "2001:30::1",
                "2001:db8::1",
                "2620:4f:8000::1",
                "3fff::1",
                "4000::1",
                "e000::1",
                "fd12:3456:789a::1",
                "fec0::1");
        assertPublic(
                "1.0.0.0",
                "9.9.9.9",
                "2001:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
                "2606:4700:4700::1111",
                "2620:fe::fe",
                "3ffe:ffff:ffff:ffff:ffff:ffff:ffff:ffff");
    }

    private static Map<String, Boolean> loadVectors()
            throws IOException
    {
        List<String> lines = Resources.readLines(Resources.getResource("public-address-vectors.txt"), UTF_8);
        ImmutableMap.Builder<String, Boolean> vectors = ImmutableMap.builder();
        for (String line : lines) {
            if (line.isBlank() || line.startsWith("#")) {
                continue;
            }
            List<String> fields = Splitter.on(CharMatcher.whitespace()).omitEmptyStrings().splitToList(line);
            checkState(fields.size() == 2, "Invalid vector: %s", line);
            checkState(fields.get(1).equals("public") || fields.get(1).equals("refused"), "Invalid verdict: %s", line);
            vectors.put(fields.get(0), fields.get(1).equals("public"));
        }
        return vectors.buildOrThrow();
    }

    private static void assertNotPublic(String... addresses)
    {
        for (String address : addresses) {
            assertThat(isPublicAddress(InetAddress.ofLiteral(address)))
                    .describedAs(address)
                    .isFalse();
        }
    }

    private static void assertPublic(String... addresses)
    {
        for (String address : addresses) {
            assertThat(isPublicAddress(InetAddress.ofLiteral(address)))
                    .describedAs(address)
                    .isTrue();
        }
    }

    private static Inet6Address ipv4Mapped(InetAddress ipv4Address)
            throws UnknownHostException
    {
        byte[] bytes = new byte[16];
        bytes[10] = (byte) 0xFF;
        bytes[11] = (byte) 0xFF;
        arraycopy(ipv4Address.getAddress(), 0, bytes, 12, 4);
        Inet6Address address = Inet6Address.getByAddress(null, bytes, (NetworkInterface) null);
        checkState(address.getAddress().length == 16, "Expected an IPv6 address");
        return address;
    }
}
