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
package org.apache.activemq.util.osgi;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Collections;

import org.apache.activemq.broker.BrokerFactory;
import org.apache.activemq.broker.BrokerFactoryHandler;
import org.apache.activemq.broker.DefaultBrokerFactory;
import org.apache.activemq.broker.FactoryFinderPathTraversalTest.EscapedFactory;
import org.apache.activemq.broker.FactoryFinderPathTraversalTest.NotAFactory;
import org.apache.activemq.broker.region.group.GroupFactoryFinder;
import org.apache.activemq.broker.region.group.MessageGroupMapFactory;
import org.apache.activemq.broker.region.group.SimpleMessageGroupMapFactory;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.apache.activemq.util.FactoryFinder;
import org.apache.activemq.util.FactoryFinder.ObjectFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.osgi.framework.Bundle;
import org.osgi.framework.BundleContext;
import org.osgi.framework.wiring.BundleWiring;

/**
 * Verifies the OSGi {@link ObjectFactory} can not be used to escape the
 * FactoryFinder directories or to instantiate classes of the wrong type.
 */
public class ActivatorTest {

    private static final String BROKER_PATH = "META-INF/services/org/apache/activemq/broker/";
    private static final String TRANSPORT_PATH = "META-INF/services/org/apache/activemq/transport/";

    private ObjectFactory originalObjectFactory;
    private BundleContext bundleContext;
    private Activator activator;

    @Before
    public void setUp() throws Exception {
        EscapedFactory.INSTANCES.set(0);
        NotAFactory.INSTANCES.set(0);
        originalObjectFactory = FactoryFinder.getObjectFactory();

        final ClassLoader loader = ActivatorTest.class.getClassLoader();
        final BundleWiring wiring = proxy(BundleWiring.class, new InvocationHandler() {
            @Override
            public Object invoke(Object proxy, Method method, Object[] args) {
                if (method.getName().equals("getCapabilities") || method.getName().equals("getRequiredWires")) {
                    return Collections.emptyList();
                }
                return handleObjectMethod(proxy, method, args);
            }
        });
        final Bundle bundle = proxy(Bundle.class, new InvocationHandler() {
            @Override
            public Object invoke(Object proxy, Method method, Object[] args) throws Exception {
                switch (method.getName()) {
                    case "getBundleId":
                        return 1L;
                    case "getState":
                        return Bundle.ACTIVE;
                    case "adapt":
                        return wiring;
                    case "getResource":
                        return loader.getResource((String) args[0]);
                    case "loadClass":
                        return loader.loadClass((String) args[0]);
                    default:
                        return handleObjectMethod(proxy, method, args);
                }
            }
        });
        bundleContext = proxy(BundleContext.class, new InvocationHandler() {
            @Override
            public Object invoke(Object proxy, Method method, Object[] args) {
                switch (method.getName()) {
                    case "getBundle":
                        return bundle;
                    case "getBundles":
                        return new Bundle[] {bundle};
                    default:
                        return handleObjectMethod(proxy, method, args);
                }
            }
        });

        activator = new Activator();
        activator.start(bundleContext);
        // the activator replaces the default object factory
        assertTrue(FactoryFinder.getObjectFactory() == activator);
    }

    @After
    public void tearDown() throws Exception {
        try {
            activator.stop(bundleContext);
        } finally {
            FactoryFinder.setObjectFactory(originalObjectFactory);
        }
    }

    @Test
    public void testPathTraversal() throws Exception {
        assertCreateFails(BROKER_PATH + "../test-escape", BrokerFactoryHandler.class,
                "Provided key escapes the FactoryFinder configured directory");
        assertCreateFails(BROKER_PATH + "..\\test-escape", BrokerFactoryHandler.class,
                "Provided key escapes the FactoryFinder configured directory");

        // legacy create used by the FactoryFinder without a required type
        try {
            activator.create(TRANSPORT_PATH + "../test-escape");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key escapes the FactoryFinder configured directory", e.getMessage());
        }

        // the broker lookups never hand an escaping path to the object factory
        try {
            BrokerFactory.createBrokerFactoryHandler("../test-escape");
            fail("should have failed instantiation");
        } catch (IOException e) {
            assertTrue(e.getCause() instanceof InstantiationException);
            assertEquals("Provided key may not contain path separators", e.getCause().getMessage());
        }
        try {
            GroupFactoryFinder.createMessageGroupMapFactory("..");
            fail("should have failed instantiation");
        } catch (IOException e) {
            assertTrue(e.getCause() instanceof InstantiationException);
            assertEquals("Provided key escapes the FactoryFinder configured directory", e.getCause().getMessage());
        }

        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    @Test
    public void testInterfaceMismatch() throws Exception {
        assertCreateFails(BROKER_PATH + "test-invalid", BrokerFactoryHandler.class,
                NotAFactory.class.getName() + " is not assignable to interface " + BrokerFactoryHandler.class.getName());

        try {
            BrokerFactory.createBrokerFactoryHandler("test-invalid");
            fail("should have failed instantiation");
        } catch (IOException e) {
            assertTrue(e.getCause() instanceof InstantiationException);
            assertTrue(e.getCause().getMessage().contains(NotAFactory.class.getName() + " is not assignable to interface "
                    + BrokerFactoryHandler.class.getName()));
        }

        // the class of the wrong type must never be instantiated
        assertEquals(0, NotAFactory.INSTANCES.get());
    }

    @Test
    public void testCachedClassIsValidatedAgain() throws Exception {
        assertTrue(activator.create(BROKER_PATH + "broker", BrokerFactoryHandler.class) instanceof DefaultBrokerFactory);

        // the class is cached for this path now but must still be of the required type
        assertCreateFails(BROKER_PATH + "broker", MessageGroupMapFactory.class,
                DefaultBrokerFactory.class.getName() + " is not assignable to interface "
                        + MessageGroupMapFactory.class.getName());
    }

    @Test
    public void testValidKeys() throws Exception {
        assertTrue(BrokerFactory.createBrokerFactoryHandler("broker") instanceof DefaultBrokerFactory);
        assertTrue(GroupFactoryFinder.createMessageGroupMapFactory("simple") instanceof SimpleMessageGroupMapFactory);
        // the legacy create without a required type still works for valid paths
        assertTrue(activator.create(TRANSPORT_PATH + "tcp") instanceof TcpTransportFactory);
    }

    private void assertCreateFails(String path, Class<?> requiredType, String expectedReason) throws Exception {
        try {
            activator.create(path, requiredType);
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertTrue("Unexpected message: " + e.getMessage(), e.getMessage().contains(expectedReason));
        }
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(ActivatorTest.class.getClassLoader(), new Class<?>[] {type}, handler));
    }

    private static Object handleObjectMethod(Object proxy, Method method, Object[] args) {
        switch (method.getName()) {
            case "equals":
                return proxy == args[0];
            case "hashCode":
                return System.identityHashCode(proxy);
            case "toString":
                return "test-" + method.getDeclaringClass().getSimpleName();
            default:
                return null;
        }
    }
}
