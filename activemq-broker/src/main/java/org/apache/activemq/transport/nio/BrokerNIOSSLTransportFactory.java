/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.transport.nio;

import java.io.IOException;
import java.net.Socket;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;

import javax.net.ServerSocketFactory;
import javax.net.ssl.SSLEngine;

import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.tcp.TcpTransport;
import org.apache.activemq.transport.tcp.TcpTransport.InitBuffer;
import org.apache.activemq.transport.tcp.TcpTransportServer;
import org.apache.activemq.wireformat.WireFormat;

/**
 * The NIO SSL transport factory used by the broker in place of the
 * {@link NIOSSLTransportFactory}, the connections accepted by the transport
 * servers it binds and the transports it creates for the connections detected
 * by the auto transports use the {@link BrokerNIOSSLTransport} which processes
 * the TLS handshake updates triggered by clients.
 *
 * @see <a href="https://activemq.apache.org/security-advisories.data/CVE-2026-39304-announcement.txt">CVE-2026-39304</a>
 */
public class BrokerNIOSSLTransportFactory extends NIOSSLTransportFactory {

    /**
     * Returns the transport factory the broker uses in place of the given one, the
     * {@link NIOSSLTransportFactory} is replaced by a {@link BrokerNIOSSLTransportFactory}
     * and any other transport factory is returned as is.
     *
     * @param transportFactory the transport factory found for a location
     * @return the transport factory the broker uses for the location
     */
    public static TransportFactory forBroker(TransportFactory transportFactory) {
        if (transportFactory != null && transportFactory.getClass() == NIOSSLTransportFactory.class) {
            return new BrokerNIOSSLTransportFactory();
        }
        return transportFactory;
    }

    @Override
    protected TcpTransportServer createTcpTransportServer(URI location, ServerSocketFactory serverSocketFactory) throws IOException, URISyntaxException {
        return new BrokerNIOSSLTransportServer(context, this, location, serverSocketFactory);
    }

    @Override
    public TcpTransport createTransport(WireFormat wireFormat, Socket socket,
            SSLEngine engine, InitBuffer initBuffer, ByteBuffer inputBuffer)
            throws IOException {
        return new BrokerNIOSSLTransport(wireFormat, socket, engine, initBuffer, inputBuffer);
    }
}
