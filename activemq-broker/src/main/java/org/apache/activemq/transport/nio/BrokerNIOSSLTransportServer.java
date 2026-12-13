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

import javax.net.ServerSocketFactory;
import javax.net.ssl.SSLContext;

import org.apache.activemq.transport.Transport;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.apache.activemq.wireformat.WireFormat;

/**
 * The NIO SSL transport server used by the broker, the connections it accepts use
 * the {@link BrokerNIOSSLTransport} which processes the TLS handshake updates
 * triggered by clients.
 *
 * @see <a href="https://activemq.apache.org/security-advisories.data/CVE-2026-39304-announcement.txt">CVE-2026-39304</a>
 */
public class BrokerNIOSSLTransportServer extends NIOSSLTransportServer {

    private final SSLContext context;

    public BrokerNIOSSLTransportServer(SSLContext context, TcpTransportFactory transportFactory, URI location, ServerSocketFactory serverSocketFactory) throws IOException, URISyntaxException {
        super(context, transportFactory, location, serverSocketFactory);

        this.context = context;
    }

    @Override
    protected Transport createTransport(Socket socket, WireFormat format) throws IOException {
        NIOSSLTransport transport = new BrokerNIOSSLTransport(format, socket, null, null, null);
        if (context != null) {
            transport.setSslContext(context);
        }

        transport.setNeedClientAuth(isNeedClientAuth());
        transport.setWantClientAuth(isWantClientAuth());

        return transport;
    }
}
