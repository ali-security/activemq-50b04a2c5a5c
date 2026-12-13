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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import java.net.Socket;
import java.net.URI;

import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.proxy.ProxyConnector;
import org.apache.activemq.transport.Transport;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.TransportFactorySupport;
import org.apache.activemq.transport.TransportServer;
import org.apache.activemq.transport.auto.AutoTcpTransportServer;
import org.apache.activemq.transport.auto.nio.AutoNioSslTransportFactory;
import org.apache.activemq.transport.tcp.SslTransportFactory;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.junit.Test;

/**
 * Verifies every NIO SSL connection the broker accepts (nio+ssl and the OpenWire
 * connections detected by auto+nio+ssl, through a transport connector or a proxy
 * connector) uses the {@link BrokerNIOSSLTransport} which processes the TLS handshake
 * updates (TLSv1.3 KeyUpdates and TLSv1.2 renegotiations) triggered by clients.
 */
public class BrokerNIOSSLTransportFactoryTest {

    @Test
    public void testForBrokerReplacesOnlyTheNioSslTransportFactory() throws Exception {
        assertEquals(BrokerNIOSSLTransportFactory.class,
                BrokerNIOSSLTransportFactory.forBroker(new NIOSSLTransportFactory()).getClass());

        TransportFactory autoNioSsl = new AutoNioSslTransportFactory();
        assertSame(autoNioSsl, BrokerNIOSSLTransportFactory.forBroker(autoNioSsl));
        TransportFactory nio = new NIOTransportFactory();
        assertSame(nio, BrokerNIOSSLTransportFactory.forBroker(nio));
        TransportFactory ssl = new SslTransportFactory();
        assertSame(ssl, BrokerNIOSSLTransportFactory.forBroker(ssl));
        TransportFactory tcp = new TcpTransportFactory();
        assertSame(tcp, BrokerNIOSSLTransportFactory.forBroker(tcp));
        assertNull(BrokerNIOSSLTransportFactory.forBroker(null));
    }

    @Test
    public void testNioSslConnectorAcceptsBrokerTransports() throws Exception {
        TransportServer server = TransportFactorySupport.bind(null, new URI("nio+ssl://localhost:0"));
        try {
            assertEquals(BrokerNIOSSLTransportServer.class, server.getClass());
            assertAcceptsBrokerTransport((BrokerNIOSSLTransportServer) server);
        } finally {
            server.stop();
        }
    }

    @Test
    public void testNioSslProxyConnectorAcceptsBrokerTransports() throws Exception {
        ProxyConnector proxyConnector = new ProxyConnector();
        proxyConnector.setBind(new URI("nio+ssl://localhost:0"));
        TransportServer server = proxyConnector.getServer();
        try {
            assertEquals(BrokerNIOSSLTransportServer.class, server.getClass());
            assertAcceptsBrokerTransport((BrokerNIOSSLTransportServer) server);
        } finally {
            server.stop();
        }
    }

    @Test
    public void testAutoNioSslConnectorDetectsBrokerTransports() throws Exception {
        TransportServer server = TransportFactorySupport.bind(null, new URI("auto+nio+ssl://localhost:0"));
        try {
            assertTrue(server instanceof AutoTcpTransportServer);
            // OpenWire is detected with the default scheme
            TransportFactory detected = ((AutoTcpTransportServer) server).findTransportFactory("", null);
            assertEquals(BrokerNIOSSLTransportFactory.class, detected.getClass());

            Socket socket = new Socket();
            try {
                Transport transport = ((TcpTransportFactory) detected).createTransport(
                        new OpenWireFormat(), socket, null, null, null);
                assertEquals(BrokerNIOSSLTransport.class, transport.getClass());
            } finally {
                socket.close();
            }
        } finally {
            server.stop();
        }
    }

    @Test
    public void testAutoSslConnectorIsUnchanged() throws Exception {
        TransportServer server = TransportFactorySupport.bind(null, new URI("auto+ssl://localhost:0"));
        try {
            TransportFactory detected = ((AutoTcpTransportServer) server).findTransportFactory("", null);
            assertEquals(SslTransportFactory.class, detected.getClass());
        } finally {
            server.stop();
        }
    }

    private static void assertAcceptsBrokerTransport(BrokerNIOSSLTransportServer server) throws Exception {
        Socket socket = new Socket();
        try {
            Transport transport = server.createTransport(socket, new OpenWireFormat());
            assertEquals(BrokerNIOSSLTransport.class, transport.getClass());
        } finally {
            socket.close();
        }
    }
}
