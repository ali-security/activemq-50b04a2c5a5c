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
package org.apache.activemq.transport.auto;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

import junit.framework.Test;
import junit.textui.TestRunner;

import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.TransportBrokerTestSupport;
import org.apache.activemq.transport.nio.BrokerNIOSSLTransport;
import org.apache.activemq.util.ByteSequence;
import org.apache.activemq.util.Wait;

public class AutoNIOSslTransportBrokerTest extends TransportBrokerTestSupport {

    public static final String KEYSTORE_TYPE = "jks";
    public static final String PASSWORD = "password";
    public static final String SERVER_KEYSTORE = "src/test/resources/server.keystore";
    public static final String TRUST_KEYSTORE = "src/test/resources/client.keystore";

    @Override
    protected String getBindLocation() {
        return "auto+nio+ssl://localhost:0?transport.soWriteTimeout=20000";
    }

    @Override
    protected URI getBindURI() throws URISyntaxException {
        String uri = "auto+nio+ssl://localhost:0?soWriteTimeout=20000";
        uri = enabledProtocols != null ? uri + "&socket.enabledProtocols=" + enabledProtocols : uri;
        return new URI(uri);
    }

    @Override
    protected void setUp() throws Exception {
        System.setProperty("javax.net.ssl.trustStore", TRUST_KEYSTORE);
        System.setProperty("javax.net.ssl.trustStorePassword", PASSWORD);
        System.setProperty("javax.net.ssl.trustStoreType", KEYSTORE_TYPE);
        System.setProperty("javax.net.ssl.keyStore", SERVER_KEYSTORE);
        System.setProperty("javax.net.ssl.keyStorePassword", PASSWORD);
        System.setProperty("javax.net.ssl.keyStoreType", KEYSTORE_TYPE);

        maxWait = 10000;
        super.setUp();
    }

    public void testSslHandshakeRenegotiationTlsv12() throws Exception {
        testSslHandshakeRenegotiation("TLSv1.2");
    }

    public void testSslHandshakeRenegotiationTlsv13() throws Exception {
        testSslHandshakeRenegotiation("TLSv1.3");
    }

    // A client can trigger a TLSv1.2 renegotiation before it sends the bytes used to detect
    // the protocol, the handshake update has to be processed while the protocol is detected
    // so the connection does not hang until the protocol detection times out
    public void testSslHandshakeRenegotiationBeforeProtocolDetection() throws Exception {
        // The broker tracks the connections with the connector it started
        final TransportConnector brokerConnector = broker.getTransportConnectorByScheme(getBindURI().getScheme());
        int port = brokerConnector.getServer().getConnectURI().getPort();
        final SSLSocket socket = (SSLSocket) SSLSocketFactory.getDefault().createSocket("localhost", port);
        try {
            socket.setEnabledProtocols(new String[] {"TLSv1.2"});
            socket.startHandshake();
            assertEquals("TLSv1.2", socket.getSession().getProtocol());
            assertEquals(0, brokerConnector.getConnections().size());

            final CountDownLatch renegotiated = new CountDownLatch(1);
            socket.addHandshakeCompletedListener(event -> renegotiated.countDown());

            // trigger the renegotiation before sending any data
            socket.startHandshake();

            // Read the connection like any client does, the client processes the handshake
            // messages the broker sends back during the renegotiation while it reads
            Thread reader = new Thread(() -> {
                try {
                    InputStream in = socket.getInputStream();
                    while (in.read() != -1) {
                    }
                } catch (IOException ignored) {
                }
            }, "AutoNIOSslTransportBrokerTest client reader");
            reader.setDaemon(true);
            reader.start();

            assertTrue("The renegotiation should complete before the protocol is detected",
                    renegotiated.await(10, TimeUnit.SECONDS));

            // Send the OpenWire WireFormatInfo so the broker can detect the protocol
            OpenWireFormat wireFormat = (OpenWireFormat) new OpenWireFormatFactory().createWireFormat();
            ByteSequence data = wireFormat.marshal(wireFormat.getPreferedWireFormatInfo());
            assertTrue(data.getLength() >= 8);
            OutputStream out = socket.getOutputStream();
            out.write(data.getData(), data.getOffset(), data.getLength());
            out.flush();

            assertTrue("The protocol of the connection should be detected", Wait.waitFor(
                    () -> brokerConnector.getConnections().size() == 1, 10000, 10));

            // The detected connection processes the handshake updates triggered by the client
            assertNotNull(brokerConnector.getConnections().get(0).getTransport().narrow(BrokerNIOSSLTransport.class));
        } finally {
            socket.close();
        }
    }

    public static Test suite() {
        return suite(AutoNIOSslTransportBrokerTest.class);
    }

    public static void main(String[] args) {
        TestRunner.run(suite());
    }

}
