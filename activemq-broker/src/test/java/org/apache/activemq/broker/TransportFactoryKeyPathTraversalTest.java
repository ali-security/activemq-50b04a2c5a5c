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
package org.apache.activemq.broker;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.activemq.broker.FactoryFinderPathTraversalTest.EscapedFactory;
import org.apache.activemq.broker.FactoryFinderPathTraversalTest.NotAFactory;
import org.apache.activemq.broker.jmx.BrokerView;
import org.apache.activemq.command.DiscoveryEvent;
import org.apache.activemq.network.DiscoveryNetworkConnector;
import org.apache.activemq.network.MulticastNetworkConnector;
import org.apache.activemq.network.NetworkBridgeFactory;
import org.apache.activemq.network.NetworkConnector;
import org.apache.activemq.proxy.ProxyConnector;
import org.apache.activemq.transport.LogWriter;
import org.apache.activemq.transport.TransportAcceptListener;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.TransportFactorySupport;
import org.apache.activemq.transport.TransportLoggerFactory;
import org.apache.activemq.transport.TransportServer;
import org.apache.activemq.transport.discovery.DiscoveryAgent;
import org.apache.activemq.transport.discovery.DiscoveryListener;
import org.apache.activemq.transport.logwriters.DefaultLogWriter;
import org.apache.activemq.util.DefaultTestAppender;
import org.apache.activemq.util.LogWriterFinder;
import org.apache.log4j.Logger;
import org.apache.log4j.spi.LoggingEvent;
import org.junit.Before;
import org.junit.Test;

/**
 * Verifies the transport locations the broker hands to the {@link TransportFactory} can not use
 * their factory keys (the wireFormat option) to escape the META-INF/services directories, and that
 * the log writer lookup can not escape its directory or create classes of the wrong type.
 */
public class TransportFactoryKeyPathTraversalTest {

    // META-INF/services/org/apache/activemq/test-escape is outside of every FactoryFinder
    // directory and maps to a class implementing WireFormatFactory, from the wireformat
    // directory it is only reachable with a path traversal key
    private static final String ESCAPING_WIRE_FORMAT = "../test-escape";
    private static final String ENCODED_ESCAPING_WIRE_FORMAT = "..%2Ftest-escape";

    private static final String SEPARATORS = "Provided key may not contain path separators";
    private static final String ESCAPES = "Provided key escapes the FactoryFinder configured directory";

    private static final String LOG_WRITERS_PATH = "META-INF/services/org/apache/activemq/transport/logwriters/";

    @Before
    public void setUp() {
        EscapedFactory.INSTANCES.set(0);
        NotAFactory.INSTANCES.set(0);
    }

    @Test
    public void testValidateFactoryKeys() throws Exception {
        assertInvalidLocation("tcp://localhost:61616?wireFormat=" + ESCAPING_WIRE_FORMAT, SEPARATORS);
        assertInvalidLocation("tcp://localhost:61616?wireFormat=" + ENCODED_ESCAPING_WIRE_FORMAT, SEPARATORS);
        assertInvalidLocation("tcp://localhost:61616?wireFormat=..%5Ctest-escape", SEPARATORS);
        assertInvalidLocation("tcp://localhost:61616?wireFormat=..", ESCAPES);

        // the keys of every nested location are validated as well
        assertInvalidLocation("failover:(tcp://localhost:61616?wireFormat=" + ESCAPING_WIRE_FORMAT + ")", SEPARATORS);
        assertInvalidLocation("static:(tcp://localhost:61616,failover:(tcp://localhost:61617?wireFormat="
                + ENCODED_ESCAPING_WIRE_FORMAT + "))?useExponentialBackOff=false", SEPARATORS);
        assertInvalidLocation("failover:(tcp://localhost:61616)?wireFormat=..", ESCAPES);
        assertInvalidLocation("vm:(broker:(tcp://localhost:61616?wireFormat=" + ESCAPING_WIRE_FORMAT + "))", SEPARATORS);

        // prefixed wireFormat options become the wireFormat option of the nested locations
        assertInvalidLocation("failover:(tcp://localhost:61616)?nested.wireFormat=" + ENCODED_ESCAPING_WIRE_FORMAT, SEPARATORS);
        assertInvalidLocation("static:(tcp://localhost:61616)?discovered.wireFormat=" + ENCODED_ESCAPING_WIRE_FORMAT, SEPARATORS);
        assertInvalidLocation("static:(failover:(tcp://localhost:61616)?nested.wireFormat=..)", ESCAPES);

        // the keys of valid locations are accepted
        TransportFactorySupport.validateFactoryKeys(new URI("tcp://localhost:61616?wireFormat=default&wireFormat.maxFrameSize=1048576"));
        TransportFactorySupport.validateFactoryKeys(new URI("failover:(tcp://localhost:61616,tcp://localhost:61617?wireFormat=default)?randomize=false"));
        TransportFactorySupport.validateFactoryKeys(new URI("static:(tcp://localhost:61616)?discovered.wireFormat.maxInactivityDuration=0"));
        TransportFactorySupport.validateFactoryKeys(new URI("vm://localhost?marshal=true&wireFormat=default"));
        TransportFactorySupport.validateFactoryKeys(new URI("vm:(broker:(tcp://localhost:61616)?persistent=false)?marshal=false"));
        TransportFactorySupport.validateFactoryKeys(new URI("auto+nio://0.0.0.0:0?auto.protocols=default,stomp"));
        TransportFactorySupport.validateFactoryKeys(new URI("failover:(tcp://localhost:61616)?nested.wireFormat=default&nested.wireFormat.tightEncodingEnabled=false"));

        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    // BrokerViewMBean.addConnector and every transport connector the broker binds
    @Test
    public void testAddConnectorPathTraversal() throws Exception {
        BrokerService brokerService = new BrokerService();
        brokerService.setPersistent(false);
        brokerService.setUseJmx(false);
        try {
            try {
                new BrokerView(brokerService, null).addConnector("tcp://localhost:0?wireFormat=" + ESCAPING_WIRE_FORMAT);
                fail("should have failed to add the connector");
            } catch (IOException e) {
                assertInstantiationCause(e, SEPARATORS);
            }

            try {
                TransportFactorySupport.bind(brokerService, new URI("tcp://localhost:0?wireFormat=" + ENCODED_ESCAPING_WIRE_FORMAT));
                fail("should have failed to bind");
            } catch (IOException e) {
                assertInstantiationCause(e, SEPARATORS);
            }
            assertTrue(brokerService.getTransportConnectors().isEmpty());
        } finally {
            brokerService.stop();
        }

        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    // URIs advertised by a discovery agent (for example multicast) are connected by the network connector
    @Test
    public void testDiscoveredUriPathTraversal() throws Exception {
        final List<DiscoveryEvent> failed = new ArrayList<DiscoveryEvent>();

        DiscoveryNetworkConnector connector = new DiscoveryNetworkConnector();
        connector.setBrokerService(new BrokerService());
        connector.setLocalUri(new URI("vm://localhost"));
        connector.setDiscoveryAgent(new RecordingDiscoveryAgent(failed));
        connector.onServiceAdd(new DiscoveryEvent("tcp://localhost:61616?wireFormat=" + ESCAPING_WIRE_FORMAT));
        assertEquals(1, failed.size());

        // the discovered options of the network connector URI are added to every discovered URI
        connector = new DiscoveryNetworkConnector(
                new URI("static:(tcp://localhost:61616)?discovered.wireFormat=" + ENCODED_ESCAPING_WIRE_FORMAT));
        connector.setBrokerService(new BrokerService());
        connector.setLocalUri(new URI("vm://localhost"));
        connector.setDiscoveryAgent(new RecordingDiscoveryAgent(failed));
        connector.onServiceAdd(new DiscoveryEvent("tcp://localhost:61616"));
        assertEquals(2, failed.size());

        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    // BrokerViewMBean.addNetworkConnector creates a network connector from the given URI
    @Test
    public void testAddNetworkConnectorPathTraversal() throws Exception {
        BrokerService brokerService = new BrokerService();
        brokerService.setPersistent(false);
        brokerService.setUseJmx(false);
        NetworkConnector connector = brokerService.addNetworkConnector(
                "static:(tcp://localhost:61616?wireFormat=" + ENCODED_ESCAPING_WIRE_FORMAT + ")");
        try {
            connector.start();
            assertEquals(0, EscapedFactory.INSTANCES.get());
        } finally {
            connector.stop();
            brokerService.stop();
        }
    }

    @Test
    public void testNetworkBridgeLocalTransportPathTraversal() throws Exception {
        try {
            NetworkBridgeFactory.createLocalAsyncTransport(new URI("tcp://localhost:61616?wireFormat=" + ESCAPING_WIRE_FORMAT));
            fail("should have failed to connect");
        } catch (IOException e) {
            assertInstantiationCause(e, SEPARATORS);
        }

        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    @Test
    public void testMulticastNetworkConnectorPathTraversal() throws Exception {
        MulticastNetworkConnector connector = new MulticastNetworkConnector(
                new URI("tcp://localhost:61616?wireFormat=" + ESCAPING_WIRE_FORMAT));
        connector.setLocalUri(new URI("vm://localhost"));
        try {
            connector.start();
            fail("should have failed to start");
        } catch (IOException e) {
            assertInstantiationCause(e, SEPARATORS);
        } finally {
            connector.stop();
        }

        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    @Test
    public void testProxyConnectorPathTraversal() throws Exception {
        ProxyConnector proxy = new ProxyConnector();
        proxy.setBind(new URI("tcp://localhost:0?wireFormat=" + ESCAPING_WIRE_FORMAT));
        try {
            proxy.getServer();
            fail("should have failed to bind");
        } catch (IOException e) {
            assertInstantiationCause(e, SEPARATORS);
        }

        // the remote location is connected for every accepted connection
        final List<Throwable> acceptErrors = new ArrayList<Throwable>();
        final DefaultTestAppender appender = new DefaultTestAppender() {
            @Override
            public void doAppend(LoggingEvent event) {
                if (event.getThrowableInformation() != null) {
                    acceptErrors.add(event.getThrowableInformation().getThrowable());
                }
            }
        };
        final Logger logger = Logger.getLogger(ProxyConnector.class);
        logger.addAppender(appender);

        final AtomicReference<TransportAcceptListener> acceptListener = new AtomicReference<TransportAcceptListener>();
        proxy = new ProxyConnector();
        proxy.setName("test-proxy");
        proxy.setServer(acceptingServer(acceptListener));
        proxy.setRemote(new URI("tcp://localhost:61616?wireFormat=" + ENCODED_ESCAPING_WIRE_FORMAT));
        try {
            proxy.start();
            assertNotNull(acceptListener.get());
            acceptListener.get().onAccept(null);

            // the local location is added to the remote failover transport
            proxy.setRemote(new URI("failover:(tcp://localhost:61616)"));
            proxy.setLocalUri(new URI("tcp://localhost:61617?wireFormat=" + ESCAPING_WIRE_FORMAT));
            acceptListener.get().onAccept(null);
        } finally {
            logger.removeAppender(appender);
            proxy.stop();
        }

        assertEquals(2, acceptErrors.size());
        assertInstantiationCause(acceptErrors.get(0), SEPARATORS);
        assertInstantiationCause(acceptErrors.get(1), SEPARATORS);
        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    @Test
    public void testVmTransportPathTraversal() throws Exception {
        BrokerService brokerService = new BrokerService();
        brokerService.setBrokerName("factoryKeyTest");
        brokerService.setPersistent(false);
        brokerService.setUseJmx(false);
        brokerService.setAdvisorySupport(false);
        brokerService.start();
        try {
            TransportFactory.connect(new URI("vm://factoryKeyTest?create=false&marshal=true&wireFormat=" + ESCAPING_WIRE_FORMAT));
            fail("should have failed to connect");
        } catch (IOException e) {
            assertInstantiationCause(e, SEPARATORS);
        } finally {
            brokerService.stop();
        }

        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    @Test
    public void testLogWriterPathTraversal() throws Exception {
        LogWriterFinder finder = new LogWriterFinder(LOG_WRITERS_PATH);
        assertLogWriterFails(finder, "../../test-escape", SEPARATORS);
        assertLogWriterFails(finder, "..\\..\\test-escape", SEPARATORS);
        assertLogWriterFails(finder, "..", ESCAPES);

        // the logWriterName transport option is looked up by the TransportLoggerFactory
        try {
            TransportLoggerFactory.getInstance().createTransportLogger(null, "../../test-escape", false, false, 1099);
            fail("should have failed to create the log writer");
        } catch (IOException e) {
            assertInstantiationCause(e, SEPARATORS);
        }

        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    @Test
    public void testLogWriterInterfaceMismatch() throws Exception {
        LogWriterFinder finder = new LogWriterFinder(LOG_WRITERS_PATH);
        // test-invalid is inside of the log writers directory but does not map to a LogWriter
        try {
            finder.newInstance("test-invalid");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertTrue("Unexpected message: " + e.getMessage(), e.getMessage().contains(
                    NotAFactory.class.getName() + " is not assignable to interface " + LogWriter.class.getName()));
        }

        // the class of the wrong type must never be instantiated
        assertEquals(0, NotAFactory.INSTANCES.get());

        // valid log writers still work
        assertTrue(finder.newInstance("default") instanceof DefaultLogWriter);
    }

    private static void assertInvalidLocation(String location, String expectedReason) throws Exception {
        try {
            TransportFactorySupport.validateFactoryKeys(new URI(location));
            fail("should have rejected " + location);
        } catch (IOException e) {
            assertInstantiationCause(e, expectedReason);
        }
    }

    private static void assertLogWriterFails(LogWriterFinder finder, String logWriterName, String expectedReason) throws Exception {
        try {
            finder.newInstance(logWriterName);
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals(expectedReason, e.getMessage());
        }
    }

    private static void assertInstantiationCause(Throwable e, String expectedReason) {
        Throwable cause = e.getCause();
        assertTrue("Unexpected cause: " + cause, cause instanceof InstantiationException);
        assertEquals(expectedReason, cause.getMessage());
    }

    private static TransportServer acceptingServer(final AtomicReference<TransportAcceptListener> acceptListener) {
        return (TransportServer) Proxy.newProxyInstance(TransportServer.class.getClassLoader(),
                new Class<?>[] {TransportServer.class}, new InvocationHandler() {
                    @Override
                    public Object invoke(Object proxy, Method method, Object[] args) {
                        switch (method.getName()) {
                            case "setAcceptListener":
                                acceptListener.set((TransportAcceptListener) args[0]);
                                return null;
                            case "equals":
                                return proxy == args[0];
                            case "hashCode":
                                return System.identityHashCode(proxy);
                            case "toString":
                                return "test-server";
                            default:
                                return null;
                        }
                    }
                });
    }

    private static class RecordingDiscoveryAgent implements DiscoveryAgent {
        private final List<DiscoveryEvent> failed;

        RecordingDiscoveryAgent(List<DiscoveryEvent> failed) {
            this.failed = failed;
        }

        @Override
        public void setDiscoveryListener(DiscoveryListener listener) {
        }

        @Override
        public void registerService(String name) {
        }

        @Override
        public void serviceFailed(DiscoveryEvent event) {
            failed.add(event);
        }

        @Override
        public void start() {
        }

        @Override
        public void stop() {
        }
    }
}
