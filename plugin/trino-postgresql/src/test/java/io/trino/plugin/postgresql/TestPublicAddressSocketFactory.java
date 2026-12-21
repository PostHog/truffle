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

import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

import javax.net.SocketFactory;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketTimeoutException;
import java.net.UnixDomainSocketAddress;
import java.util.ArrayList;
import java.util.List;

import static io.trino.plugin.postgresql.PublicAddressSocketFactory.REFUSED_CONNECTION_MESSAGE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPublicAddressSocketFactory
{
    private static final InetAddress LOOPBACK = InetAddress.ofLiteral("127.0.0.1");

    @Test
    public void testFactoryIsLoadableByTheDriver()
            throws ReflectiveOperationException
    {
        // The driver instantiates the socket factory by class name with a public constructor
        assertThat(PublicAddressSocketFactory.class.getConstructor().newInstance()).isInstanceOf(SocketFactory.class);
    }

    @Test
    public void testConnectRefusesLoopback()
            throws IOException
    {
        try (ServerSocket server = localServer()) {
            Socket socket = new PublicAddressSocketFactory().createSocket();
            assertRefused(() -> socket.connect(server.getLocalSocketAddress()));
            assertThat(socket.isClosed()).isTrue();
            assertThat(socket.isConnected()).isFalse();
            assertNoConnectionReached(server);
        }
    }

    @Test
    public void testConnectWithTimeoutRefusesLoopback()
            throws IOException
    {
        try (ServerSocket server = localServer()) {
            Socket socket = new PublicAddressSocketFactory().createSocket();
            assertRefused(() -> socket.connect(server.getLocalSocketAddress(), 10_000));
            assertThat(socket.isClosed()).isTrue();
            assertThat(socket.isConnected()).isFalse();
            assertNoConnectionReached(server);
        }
    }

    @Test
    public void testConnectRefusesBoundSocket()
            throws IOException
    {
        try (ServerSocket server = localServer()) {
            Socket socket = new PublicAddressSocketFactory().createSocket();
            socket.bind(new InetSocketAddress(LOOPBACK, 0));
            assertRefused(() -> socket.connect(server.getLocalSocketAddress(), 10_000));
            assertThat(socket.isClosed()).isTrue();
            assertNoConnectionReached(server);
        }
    }

    @Test
    public void testConnectRefusesUnresolvedAddress()
            throws IOException
    {
        try (ServerSocket server = localServer()) {
            // Refused even when the address policy allows everything
            for (SocketFactory factory : List.of(new PublicAddressSocketFactory(), new PublicAddressSocketFactory(_ -> true))) {
                Socket socket = factory.createSocket();
                assertRefused(() -> socket.connect(InetSocketAddress.createUnresolved("localhost", server.getLocalPort())));
                assertThat(socket.isClosed()).isTrue();

                Socket socketWithTimeout = factory.createSocket();
                assertRefused(() -> socketWithTimeout.connect(InetSocketAddress.createUnresolved("127.0.0.1", server.getLocalPort()), 10_000));
                assertThat(socketWithTimeout.isClosed()).isTrue();
            }
            assertNoConnectionReached(server);
        }
    }

    @Test
    public void testConnectRefusesNonInternetAddress()
            throws IOException
    {
        for (SocketAddress address : new SocketAddress[] {UnixDomainSocketAddress.of("/tmp/.s.PGSQL.5432"), null}) {
            Socket socket = new PublicAddressSocketFactory(_ -> true).createSocket();
            assertRefused(() -> socket.connect(address));
            assertThat(socket.isClosed()).isTrue();
        }
    }

    @Test
    public void testConnectRefusesNonPublicAddresses()
            throws IOException
    {
        for (String address : new String[] {"::1", "0.0.0.0", "::", "10.0.0.1", "100.64.0.1", "169.254.169.254", "172.16.0.1", "192.168.1.1", "fd00::1", "fe80::1", "64:ff9b::a00:1", "2002:a00:1::1"}) {
            SocketAddress endpoint = new InetSocketAddress(InetAddress.ofLiteral(address), 5432);

            Socket socket = new PublicAddressSocketFactory().createSocket();
            assertRefused(() -> socket.connect(endpoint));
            assertThat(socket.isClosed()).describedAs(address).isTrue();

            Socket socketWithTimeout = new PublicAddressSocketFactory().createSocket();
            assertRefused(() -> socketWithTimeout.connect(endpoint, 10_000));
            assertThat(socketWithTimeout.isClosed()).describedAs(address).isTrue();
        }
    }

    @Test
    public void testCreateSocketOverloadsRefuseLoopback()
            throws IOException
    {
        try (ServerSocket server = localServer()) {
            SocketFactory factory = new PublicAddressSocketFactory();
            int port = server.getLocalPort();
            assertRefused(() -> factory.createSocket("127.0.0.1", port));
            assertRefused(() -> factory.createSocket("127.0.0.1", port, LOOPBACK, 0));
            assertRefused(() -> factory.createSocket(LOOPBACK, port));
            assertRefused(() -> factory.createSocket(LOOPBACK, port, LOOPBACK, 0));
            // A null host is the loopback address
            assertRefused(() -> factory.createSocket((String) null, port));
            assertRefused(() -> factory.createSocket((InetAddress) null, port));
            assertNoConnectionReached(server);
        }
    }

    @Test
    public void testCreateSocketOverloadsRefuseNonPublicAddresses()
    {
        SocketFactory factory = new PublicAddressSocketFactory();
        for (String address : new String[] {"::1", "10.0.0.1", "169.254.169.254", "fd00::1"}) {
            InetAddress inetAddress = InetAddress.ofLiteral(address);
            assertRefused(() -> factory.createSocket(address, 5432));
            assertRefused(() -> factory.createSocket(address, 5432, null, 0));
            assertRefused(() -> factory.createSocket(inetAddress, 5432));
            assertRefused(() -> factory.createSocket(inetAddress, 5432, null, 0));
        }
    }

    @Test
    public void testControlPlainSocketReachesServer()
            throws IOException
    {
        // Confirms that assertNoConnectionReached would detect a connection
        try (ServerSocket server = localServer();
                Socket socket = new Socket(Proxy.NO_PROXY)) {
            socket.connect(server.getLocalSocketAddress(), 10_000);
            assertConnectionReached(server, socket);
        }
    }

    @Test
    public void testAllowedConnectUsesResolvedAddress()
            throws IOException
    {
        try (ServerSocket server = localServer()) {
            InetSocketAddress endpoint = (InetSocketAddress) server.getLocalSocketAddress();
            List<InetAddress> checked = new ArrayList<>();
            SocketFactory factory = new PublicAddressSocketFactory(address -> {
                checked.add(address);
                return true;
            });

            try (Socket socket = factory.createSocket()) {
                socket.connect(endpoint);
                assertConnectionReached(server, socket);
            }
            try (Socket socket = factory.createSocket()) {
                socket.connect(endpoint, 10_000);
                assertConnectionReached(server, socket);
            }
            try (Socket socket = factory.createSocket()) {
                socket.bind(new InetSocketAddress(LOOPBACK, 0));
                int localPort = socket.getLocalPort();
                socket.connect(endpoint, 10_000);
                assertThat(socket.getLocalPort()).isEqualTo(localPort);
                assertConnectionReached(server, socket);
            }
            // Each connection is checked exactly once, against the resolved address it then connects to
            assertThat(checked).hasSize(3).allSatisfy(address -> assertThat(address).isSameAs(endpoint.getAddress()));
        }
    }

    @Test
    public void testAllowedCreateSocketOverloads()
            throws IOException
    {
        try (ServerSocket server = localServer()) {
            SocketFactory factory = new PublicAddressSocketFactory(_ -> true);
            int port = server.getLocalPort();
            try (Socket socket = factory.createSocket("127.0.0.1", port)) {
                assertConnectionReached(server, socket);
            }
            try (Socket socket = factory.createSocket("127.0.0.1", port, LOOPBACK, 0)) {
                assertThat(socket.getLocalAddress()).isEqualTo(LOOPBACK);
                assertConnectionReached(server, socket);
            }
            try (Socket socket = factory.createSocket(LOOPBACK, port)) {
                assertConnectionReached(server, socket);
            }
            try (Socket socket = factory.createSocket(LOOPBACK, port, LOOPBACK, 0)) {
                assertThat(socket.getLocalAddress()).isEqualTo(LOOPBACK);
                assertConnectionReached(server, socket);
            }
        }
    }

    private static ServerSocket localServer()
            throws IOException
    {
        ServerSocket server = new ServerSocket(0, 50, LOOPBACK);
        server.setSoTimeout(500);
        return server;
    }

    private static void assertRefused(ThrowingCallable callable)
    {
        assertThatThrownBy(callable)
                .isExactlyInstanceOf(IOException.class)
                .hasMessage(REFUSED_CONNECTION_MESSAGE);
    }

    private static void assertNoConnectionReached(ServerSocket server)
    {
        // A connection would be pending, as the kernel completes the handshake before accept
        assertThatThrownBy(server::accept).isInstanceOf(SocketTimeoutException.class);
    }

    private static void assertConnectionReached(ServerSocket server, Socket socket)
            throws IOException
    {
        assertThat(socket.isConnected()).isTrue();
        try (Socket accepted = server.accept()) {
            assertThat(accepted.getPort()).isEqualTo(socket.getLocalPort());
        }
    }
}
