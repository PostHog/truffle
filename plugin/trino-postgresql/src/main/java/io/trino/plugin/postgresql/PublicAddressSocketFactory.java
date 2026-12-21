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

import com.google.common.annotations.VisibleForTesting;
import io.airlift.log.Logger;

import javax.net.SocketFactory;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.Socket;
import java.net.SocketAddress;
import java.util.Optional;
import java.util.function.Predicate;

import static java.util.Objects.requireNonNull;

/**
 * Socket factory for the PostgreSQL JDBC driver that only connects to public
 * (globally routable) IP addresses.
 * <p>
 * The driver resolves the host name itself and passes the resolved address to
 * {@link Socket#connect(SocketAddress, int)} of a socket from this factory. The
 * check runs there, against the address the socket is about to connect to, so
 * a host name that later resolves to a private, loopback, link-local or other
 * non-public address is refused on every connection attempt. An allowed
 * connection uses that same resolved address, without another lookup.
 * <p>
 * The driver instantiates this class by name, so it must stay public, with a
 * public no-argument constructor.
 */
public final class PublicAddressSocketFactory
        extends SocketFactory
{
    private static final Logger log = Logger.get(PublicAddressSocketFactory.class);

    @VisibleForTesting
    static final String REFUSED_CONNECTION_MESSAGE = "Connection to non-public IP address is not allowed";

    private final Predicate<InetAddress> addressPolicy;

    public PublicAddressSocketFactory()
    {
        this(PublicAddresses::isPublicAddress);
    }

    @VisibleForTesting
    PublicAddressSocketFactory(Predicate<InetAddress> addressPolicy)
    {
        this.addressPolicy = requireNonNull(addressPolicy, "addressPolicy is null");
    }

    @Override
    public Socket createSocket()
    {
        return new PublicAddressSocket(addressPolicy);
    }

    @Override
    public Socket createSocket(String host, int port)
            throws IOException
    {
        return connect(new InetSocketAddress(InetAddress.getByName(host), port), Optional.empty());
    }

    @Override
    public Socket createSocket(String host, int port, InetAddress localHost, int localPort)
            throws IOException
    {
        return connect(new InetSocketAddress(InetAddress.getByName(host), port), Optional.of(new InetSocketAddress(localHost, localPort)));
    }

    @Override
    public Socket createSocket(InetAddress host, int port)
            throws IOException
    {
        return connect(new InetSocketAddress(host, port), Optional.empty());
    }

    @Override
    public Socket createSocket(InetAddress address, int port, InetAddress localAddress, int localPort)
            throws IOException
    {
        return connect(new InetSocketAddress(address, port), Optional.of(new InetSocketAddress(localAddress, localPort)));
    }

    private Socket connect(InetSocketAddress endpoint, Optional<InetSocketAddress> localAddress)
            throws IOException
    {
        Socket socket = createSocket();
        try {
            if (localAddress.isPresent()) {
                socket.bind(localAddress.get());
            }
            socket.connect(endpoint);
            return socket;
        }
        catch (IOException | RuntimeException e) {
            try {
                socket.close();
            }
            catch (IOException closeException) {
                e.addSuppressed(closeException);
            }
            throw e;
        }
    }

    private static final class PublicAddressSocket
            extends Socket
    {
        private final Predicate<InetAddress> addressPolicy;

        public PublicAddressSocket(Predicate<InetAddress> addressPolicy)
        {
            // Always connect directly, as the default socket would use a SOCKS proxy from the JVM configuration
            super(Proxy.NO_PROXY);
            this.addressPolicy = requireNonNull(addressPolicy, "addressPolicy is null");
        }

        @Override
        public void connect(SocketAddress endpoint)
                throws IOException
        {
            connect(endpoint, 0);
        }

        @Override
        public void connect(SocketAddress endpoint, int timeout)
                throws IOException
        {
            if (!(endpoint instanceof InetSocketAddress address) || address.isUnresolved() || address.getAddress() == null) {
                throw refuse("unresolved address");
            }
            if (!addressPolicy.test(address.getAddress())) {
                throw refuse("non-public address");
            }
            super.connect(address, timeout);
        }

        private IOException refuse(String reason)
        {
            // Do not log the address, which may reveal the internal network to whoever controls the host name
            log.warn("Refused PostgreSQL connection to %s", reason);
            IOException exception = new IOException(REFUSED_CONNECTION_MESSAGE);
            try {
                close();
            }
            catch (IOException e) {
                exception.addSuppressed(e);
            }
            return exception;
        }
    }
}
