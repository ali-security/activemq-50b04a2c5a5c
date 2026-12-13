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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.net.URI;
import java.util.concurrent.atomic.AtomicInteger;

import javax.net.ServerSocketFactory;

import org.apache.activemq.broker.region.group.CachedMessageGroupMapFactory;
import org.apache.activemq.broker.region.group.GroupFactoryFinder;
import org.apache.activemq.broker.region.group.MessageGroupHashBucketFactory;
import org.apache.activemq.broker.region.group.MessageGroupMap;
import org.apache.activemq.broker.region.group.MessageGroupMapFactory;
import org.apache.activemq.broker.region.group.SimpleMessageGroupMapFactory;
import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.auto.AutoTcpTransportServer;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.apache.activemq.wireformat.WireFormat;
import org.apache.activemq.wireformat.WireFormatFactory;
import org.junit.Before;
import org.junit.Test;

/**
 * Verifies the broker side FactoryFinder lookups can not be used to escape their
 * META-INF/services directory or to instantiate classes of the wrong type.
 */
public class FactoryFinderPathTraversalTest {

    // META-INF/services/org/apache/activemq/test-escape is outside of every
    // FactoryFinder directory and maps to a class implementing every factory type
    private static final String ESCAPING_KEY = "../test-escape";

    // META-INF/services/org/apache/activemq/{broker,groups}/test-invalid are inside
    // the FactoryFinder directories but map to a class of the wrong type
    private static final String INVALID_TYPE_KEY = "test-invalid";

    @Before
    public void setUp() {
        EscapedFactory.INSTANCES.set(0);
        NotAFactory.INSTANCES.set(0);
    }

    @Test
    public void testBrokerFactoryPathTraversal() throws Exception {
        assertLoadFails(new Lookup() {
            @Override
            public Object lookup() throws Exception {
                return BrokerFactory.createBrokerFactoryHandler(ESCAPING_KEY);
            }
        }, "Provided key may not contain path separators");

        assertLoadFails(new Lookup() {
            @Override
            public Object lookup() throws Exception {
                return BrokerFactory.createBrokerFactoryHandler("..\\test-escape");
            }
        }, "Provided key may not contain path separators");

        assertLoadFails(new Lookup() {
            @Override
            public Object lookup() throws Exception {
                return BrokerFactory.createBrokerFactoryHandler("..");
            }
        }, "Provided key escapes the FactoryFinder configured directory");

        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    @Test
    public void testBrokerFactoryInterfaceMismatch() throws Exception {
        assertLoadFails(new Lookup() {
            @Override
            public Object lookup() throws Exception {
                return BrokerFactory.createBrokerFactoryHandler(INVALID_TYPE_KEY);
            }
        }, NotAFactory.class.getName() + " is not assignable to interface " + BrokerFactoryHandler.class.getName());

        // the class of the wrong type must never be instantiated
        assertEquals(0, NotAFactory.INSTANCES.get());
    }

    @Test
    public void testBrokerFactoryValidKey() throws Exception {
        assertTrue(BrokerFactory.createBrokerFactoryHandler("broker") instanceof DefaultBrokerFactory);
        assertTrue(BrokerFactory.createBrokerFactoryHandler("properties") instanceof PropertiesBrokerFactory);
    }

    @Test
    public void testGroupFactoryFinderPathTraversal() throws Exception {
        assertLoadFails(new Lookup() {
            @Override
            public Object lookup() throws Exception {
                return GroupFactoryFinder.createMessageGroupMapFactory(ESCAPING_KEY);
            }
        }, "Provided key may not contain path separators");

        assertLoadFails(new Lookup() {
            @Override
            public Object lookup() throws Exception {
                return GroupFactoryFinder.createMessageGroupMapFactory(ESCAPING_KEY + "?cacheSize=10");
            }
        }, "Provided key may not contain path separators");

        assertLoadFails(new Lookup() {
            @Override
            public Object lookup() throws Exception {
                return GroupFactoryFinder.createMessageGroupMapFactory("..");
            }
        }, "Provided key escapes the FactoryFinder configured directory");

        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    @Test
    public void testGroupFactoryFinderInterfaceMismatch() throws Exception {
        assertLoadFails(new Lookup() {
            @Override
            public Object lookup() throws Exception {
                return GroupFactoryFinder.createMessageGroupMapFactory(INVALID_TYPE_KEY);
            }
        }, NotAFactory.class.getName() + " is not assignable to interface " + MessageGroupMapFactory.class.getName());

        // the class of the wrong type must never be instantiated
        assertEquals(0, NotAFactory.INSTANCES.get());
    }

    @Test
    public void testGroupFactoryFinderValidKey() throws Exception {
        assertTrue(GroupFactoryFinder.createMessageGroupMapFactory("simple") instanceof SimpleMessageGroupMapFactory);
        assertTrue(GroupFactoryFinder.createMessageGroupMapFactory("bucket") instanceof MessageGroupHashBucketFactory);
        MessageGroupMapFactory cached = GroupFactoryFinder.createMessageGroupMapFactory("cached?cacheSize=10");
        assertTrue(cached instanceof CachedMessageGroupMapFactory);
        assertEquals(10, ((CachedMessageGroupMapFactory) cached).getCacheSize());
    }

    @Test
    public void testAutoTransportPathTraversal() throws Exception {
        final AutoTcpTransportServer server = new AutoTcpTransportServer(new TcpTransportFactory(),
                new URI("auto://localhost:0"), ServerSocketFactory.getDefault(), null, null);

        assertLoadFails(new Lookup() {
            @Override
            public Object lookup() throws Exception {
                return server.findWireFormatFactory(ESCAPING_KEY, null);
            }
        }, "Provided key may not contain path separators");

        assertLoadFails(new Lookup() {
            @Override
            public Object lookup() throws Exception {
                return server.findWireFormatFactory("..", null);
            }
        }, "Provided key escapes the FactoryFinder configured directory");

        assertLoadFails(new Lookup() {
            @Override
            public Object lookup() throws Exception {
                return server.findTransportFactory(ESCAPING_KEY, null);
            }
        }, "Provided key may not contain path separators");

        assertLoadFails(new Lookup() {
            @Override
            public Object lookup() throws Exception {
                return server.findTransportFactory("..", null);
            }
        }, "Provided key escapes the FactoryFinder configured directory");

        assertEquals(0, EscapedFactory.INSTANCES.get());

        // valid keys still work
        assertTrue(server.findWireFormatFactory("default", null) instanceof OpenWireFormatFactory);
        assertTrue(server.findTransportFactory("tcp", null) instanceof TcpTransportFactory);
    }

    private static void assertLoadFails(Lookup lookup, String expectedReason) throws Exception {
        try {
            lookup.lookup();
            fail("should have failed to load the factory");
        } catch (IOException e) {
            Throwable cause = e.getCause();
            assertTrue("Unexpected cause: " + cause, cause instanceof InstantiationException);
            assertTrue("Unexpected message: " + cause.getMessage(), cause.getMessage().contains(expectedReason));
        }
    }

    private interface Lookup {
        Object lookup() throws Exception;
    }

    /**
     * Implements every factory type so only the path check can stop it from being created.
     */
    public static class EscapedFactory implements BrokerFactoryHandler, MessageGroupMapFactory, WireFormatFactory {
        public static final AtomicInteger INSTANCES = new AtomicInteger();

        public EscapedFactory() {
            INSTANCES.incrementAndGet();
        }

        @Override
        public BrokerService createBroker(URI brokerURI) throws Exception {
            return null;
        }

        @Override
        public MessageGroupMap createMessageGroupMap() {
            return null;
        }

        @Override
        public WireFormat createWireFormat() {
            return null;
        }
    }

    /**
     * Does not implement any factory type.
     */
    public static class NotAFactory {
        public static final AtomicInteger INSTANCES = new AtomicInteger();

        public NotAFactory() {
            INSTANCES.incrementAndGet();
        }
    }
}
