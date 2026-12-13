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
package org.apache.activemq.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.activemq.broker.region.group.MessageGroupMapFactory;
import org.apache.activemq.broker.region.group.SimpleMessageGroupMapFactory;
import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.nio.NIOTransportFactory;
import org.apache.activemq.transport.tcp.SslTransportFactory;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.apache.activemq.util.FactoryFinder.ObjectFactory;
import org.junit.Test;

public class TypedFactoryFinderTest {

    private static final String TRANSPORT_FACTORY_PATH = "META-INF/services/org/apache/activemq/transport/";
    private static final String WIREFORMAT_FACTORY_PATH = "META-INF/services/org/apache/activemq/wireformat/";
    private static final String GROUPS_FACTORY_PATH = "META-INF/services/org/apache/activemq/groups/";

    // Test path traversal attempts will throw an error
    @Test
    public void testPathTraversal() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance("../../tcp");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not contain path separators",
                    e.getMessage());
        }
    }

    // Test path traversal attempts will throw an error
    @Test
    public void testPathTraversal2() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance("..");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key escapes the FactoryFinder configured directory",
                    e.getMessage());
        }
    }

    @Test
    public void testPathTraversal3() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        // test backslashes as well
        try {
            finder.newInstance("..\\..\\tcp");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not contain path separators",
                    e.getMessage());
        }
    }

    // Verify interface check works to verify that
    // any classes loaded will implement/extend the required type
    @Test
    public void testInterfaceMismatch() throws Exception {
        // use wrong interface type, WIREFORMAT_FACTORY_PATH should be of type WireFormatFactory
        // and not TransportFactory
        TypedFactoryFinder<TransportFactory> factory = new TypedFactoryFinder<>(WIREFORMAT_FACTORY_PATH,
                TransportFactory.class);
        assertEquals(TransportFactory.class, factory.getRequiredType());
        // This is a valid impl in the wireformat directory, but it isn't a TransportFactory type
        try {
            factory.newInstance("default");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertTrue(e.getMessage().contains("OpenWireFormatFactory is not assignable to class " +
                    TransportFactory.class.getName()));
        }
    }

    // Test that impls of the required type are not filtered
    @Test
    public void testAllowAll() throws Exception {
        TypedFactoryFinder<TransportFactory> finder = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH,
                TransportFactory.class);
        assertEquals(TransportFactory.class, finder.getRequiredType());
        assertTrue(finder.newInstance("tcp") instanceof TcpTransportFactory);
        assertTrue(finder.newInstance("ssl") instanceof SslTransportFactory);
        assertTrue(finder.newInstance("nio") instanceof NIOTransportFactory);
        // should not contain backslashes, even on Windows
        assertFalse(finder.resolvePath("tcp").contains("\\"));
        assertEquals(TRANSPORT_FACTORY_PATH + "tcp", finder.resolvePath("tcp"));

        try {
            // abc is allowed because it does not escape the directory but
            // we should not be able to find it
            finder.newInstance("abc");
            fail("should have failed instantiation");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("Could not find factory class for resource"));
        }
    }

    @Test
    public void testBackslashReplace() throws Exception {
        // Forward slashes are usually used but this test uses backslashes to
        // test that resolvePath() will replace any backslashes
        String backslashPath = GROUPS_FACTORY_PATH.replace("/", "\\");
        TypedFactoryFinder<MessageGroupMapFactory> finder = new TypedFactoryFinder<>(backslashPath,
                MessageGroupMapFactory.class);
        assertTrue(finder.newInstance("simple") instanceof SimpleMessageGroupMapFactory);
        // should not contain backslashes
        assertFalse(finder.resolvePath("simple").contains("\\"));
    }

    // A custom ObjectFactory (like the OSGi one) must only be handed the resolved path
    // and the object it creates must still be of the required type
    @Test
    public void testCustomObjectFactory() throws Exception {
        final List<String> paths = new ArrayList<>();
        final ObjectFactory original = FactoryFinder.getObjectFactory();
        FactoryFinder.setObjectFactory(new ObjectFactory() {
            @Override
            public Object create(String path) {
                paths.add(path);
                return path.endsWith("/default") ? new OpenWireFormatFactory() : new TcpTransportFactory();
            }
        });
        try {
            TypedFactoryFinder<TransportFactory> finder = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH,
                    TransportFactory.class);
            assertNotNull(finder.newInstance("tcp"));
            assertEquals(TRANSPORT_FACTORY_PATH + "tcp", paths.get(0));

            try {
                finder.newInstance("../../tcp");
                fail("should have failed instantiation");
            } catch (InstantiationException e) {
                assertEquals("Provided key may not contain path separators", e.getMessage());
            }

            try {
                finder.newInstance("..");
                fail("should have failed instantiation");
            } catch (InstantiationException e) {
                assertEquals("Provided key escapes the FactoryFinder configured directory", e.getMessage());
            }
            // the object factory was never asked for an escaping path
            assertEquals(1, paths.size());

            try {
                finder.newInstance("default");
                fail("should have failed instantiation");
            } catch (InstantiationException e) {
                assertTrue(e.getMessage().contains("OpenWireFormatFactory is not assignable to class " +
                        TransportFactory.class.getName()));
            }
        } finally {
            FactoryFinder.setObjectFactory(original);
        }
    }
}
