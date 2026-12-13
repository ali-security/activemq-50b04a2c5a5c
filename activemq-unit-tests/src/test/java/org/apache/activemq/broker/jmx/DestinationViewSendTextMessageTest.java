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
package org.apache.activemq.broker.jmx;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

import java.io.IOException;

import javax.jms.Connection;
import javax.jms.Message;
import javax.jms.MessageConsumer;
import javax.jms.Session;
import javax.jms.TextMessage;
import javax.management.MBeanServer;
import javax.management.MBeanServerInvocationHandler;
import javax.management.MalformedObjectNameException;
import javax.management.ObjectName;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.Broker;
import org.apache.activemq.broker.BrokerRegistry;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.region.DestinationInterceptor;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.command.ActiveMQQueue;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Verifies that {@link DestinationView#sendTextMessage} connects to the broker
 * using the broker VM connector URI rather than a vm:// URL built from the
 * broker name, so a broker name carrying VM transport options (for example
 * brokerConfig) can't be used to create and configure a new broker.
 */
public class DestinationViewSendTextMessageTest {

    private static final String BROKER_NAME = "destinationViewBroker";
    private static final String ROGUE_BROKER_NAME = "rogueBroker";
    private static final String QUEUE_NAME = "DestinationViewSendTextMessageTest";

    // A broker name that evaded the BrokerService validation. Concatenated into a
    // vm:// URL it makes the VM transport create a broker from the given brokerConfig.
    private static final String TAINTED_BROKER_NAME =
        ROGUE_BROKER_NAME + "?brokerConfig=broker:()/" + ROGUE_BROKER_NAME + "?persistent=false";

    private BrokerService brokerService;
    private MBeanServer mbeanServer;

    @Before
    public void setUp() throws Exception {
        brokerService = new BrokerService() {
            @Override
            protected Broker createRegionBroker(DestinationInterceptor destinationInterceptor) throws IOException {
                RegionBroker regionBroker;
                try {
                    regionBroker = new ManagedRegionBroker(this, getManagementContext(), getBrokerObjectName(),
                        getTaskRunnerFactory(), getConsumerSystemUsage(), destinationFactory, destinationInterceptor,
                        getScheduler(), getExecutor()) {
                        @Override
                        public String getBrokerName() {
                            return TAINTED_BROKER_NAME;
                        }
                    };
                } catch (MalformedObjectNameException e) {
                    throw new IOException(e);
                }
                destinationFactory.setRegionBroker(regionBroker);
                regionBroker.setKeepDurableSubsActive(isKeepDurableSubsActive());
                regionBroker.getDestinationStatistics().setEnabled(isEnableStatistics());
                regionBroker.setAllowTempAutoCreationOnSend(isAllowTempAutoCreationOnSend());
                return regionBroker;
            }
        };
        brokerService.setBrokerName(BROKER_NAME);
        brokerService.setPersistent(false);
        brokerService.setUseJmx(true);
        brokerService.getManagementContext().setCreateConnector(false);
        brokerService.start();
        brokerService.waitUntilStarted();

        mbeanServer = brokerService.getManagementContext().getMBeanServer();
    }

    @After
    public void tearDown() throws Exception {
        BrokerService rogueBroker = BrokerRegistry.getInstance().lookup(ROGUE_BROKER_NAME);
        if (rogueBroker != null) {
            rogueBroker.stop();
            rogueBroker.waitUntilStopped();
        }
        if (brokerService != null) {
            brokerService.stop();
            brokerService.waitUntilStopped();
        }
    }

    @Test(timeout = 60000)
    public void testSendTextMessageDoesNotUseBrokerNameAsVmUrl() throws Exception {
        brokerService.getAdminView().addQueue(QUEUE_NAME);
        ObjectName queueViewMBeanName = BrokerMBeanSupport.createDestinationName(
            brokerService.getBrokerObjectName(), new ActiveMQQueue(QUEUE_NAME));
        QueueViewMBean queueView = MBeanServerInvocationHandler.newProxyInstance(
            mbeanServer, queueViewMBeanName, QueueViewMBean.class, true);

        String messageId = queueView.sendTextMessage("message 1");
        assertNotNull(messageId);

        // The brokerConfig in the broker name must not have been used to create a broker
        assertNull("A broker was created from the broker name",
            BrokerRegistry.getInstance().lookup(ROGUE_BROKER_NAME));
        // and the message must have been sent to this broker
        assertEquals(1, queueView.getQueueSize());

        Connection connection = new ActiveMQConnectionFactory(brokerService.getVmConnectorURI()).createConnection();
        try {
            connection.start();
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageConsumer consumer = session.createConsumer(new ActiveMQQueue(QUEUE_NAME));
            Message message = consumer.receive(5000);
            assertNotNull(message);
            assertEquals(messageId, message.getJMSMessageID());
            assertEquals("message 1", ((TextMessage) message).getText());
        } finally {
            connection.close();
        }
    }
}
