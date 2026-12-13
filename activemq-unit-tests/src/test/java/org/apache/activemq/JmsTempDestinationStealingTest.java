/*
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
package org.apache.activemq;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Enumeration;
import java.util.List;

import javax.jms.Connection;
import javax.jms.InvalidDestinationException;
import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.MessageConsumer;
import javax.jms.MessageProducer;
import javax.jms.Queue;
import javax.jms.QueueBrowser;
import javax.jms.Session;
import javax.jms.TextMessage;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.region.Subscription;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQTempQueue;
import org.apache.activemq.command.ActiveMQTempTopic;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

/**
 * Verifies that the broker, and not only the client, keeps a temporary destination
 * private to the connection that created it when allowTempDestinationStealing is not
 * enabled, including for consumers that reach it through composite or wildcard
 * destinations which satisfy the client side ownership check.
 */
@RunWith(Parameterized.class)
public class JmsTempDestinationStealingTest {

    @Parameters(name = "topic={0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][] {
                {false},
                {true},
        });
    }

    private final boolean topic;
    private final List<Connection> connections = new ArrayList<Connection>();
    private BrokerService brokerService;
    private ActiveMQConnectionFactory factory;

    public JmsTempDestinationStealingTest(boolean topic) {
        this.topic = topic;
    }

    @Before
    public void setUp() throws Exception {
        // default broker configuration, allowTempDestinationStealing is not enabled
        brokerService = new BrokerService();
        brokerService.setPersistent(false);
        brokerService.setUseJmx(false);
        brokerService.start();
        brokerService.waitUntilStarted();

        factory = new ActiveMQConnectionFactory("vm://localhost?create=false");
        factory.setAlwaysSyncSend(true);
    }

    @After
    public void tearDown() throws Exception {
        for (Connection connection : connections) {
            try {
                connection.close();
            } catch (Throwable ignore) {
            }
        }
        connections.clear();
        brokerService.stop();
        brokerService.waitUntilStopped();
    }

    @Test
    public void testCompositeConsumerCannotSubscribeToTempDestinationOfOtherConnection() throws Exception {
        ActiveMQConnection victim = createConnection(true);
        Session victimSession = victim.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination victimDest = createTempDestination(victimSession);
        MessageConsumer victimConsumer = victimSession.createConsumer(victimDest);

        // naming its own temp destination in the composite satisfies the client side check
        ActiveMQConnection attacker = createConnection(false);
        Session attackerSession = attacker.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination attackerDest = createTempDestination(attackerSession);
        try {
            attackerSession.createConsumer(
                    tempDestination(victimDest.getPhysicalName() + "," + attackerDest.getPhysicalName()));
            fail("Subscribing to a temporary destination of another connection should fail");
        } catch (InvalidDestinationException expected) {
            assertTrue(expected.getMessage().contains("created by another connection is not permitted"));
        }

        assertOnlyOwnerSubscribed(victimDest, victim);
        assertTrue(brokerService.getDestination(attackerDest).getConsumers().isEmpty());
        sendAndReceive(victimSession, victimDest, victimConsumer, 5);
    }

    @Test
    public void testWildcardConsumerDoesNotReceiveTempDestinationMessagesOfOtherConnection() throws Exception {
        ActiveMQConnection victim = createConnection(true);
        Session victimSession = victim.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination existingDest = createTempDestination(victimSession);
        MessageConsumer existingConsumer = victimSession.createConsumer(existingDest);

        // a wildcard matching every temporary destination, combined with the attacker's own
        // temp destination so that the client side check is satisfied
        ActiveMQConnection attacker = createConnection(false);
        Session attackerSession = attacker.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination attackerDest = createTempDestination(attackerSession);
        MessageConsumer attackerConsumer = attackerSession.createConsumer(
                tempDestination(">," + attackerDest.getPhysicalName()));

        // the wildcard subscription must neither attach to, nor prevent the creation of,
        // a temporary destination created afterwards by another connection
        ActiveMQDestination newDest = createTempDestination(victimSession);
        MessageConsumer newConsumer = victimSession.createConsumer(newDest);

        assertOnlyOwnerSubscribed(existingDest, victim);
        assertOnlyOwnerSubscribed(newDest, victim);

        sendAndReceive(victimSession, existingDest, existingConsumer, 5);
        sendAndReceive(victimSession, newDest, newConsumer, 5);
        assertNull("Received a message sent to a temporary destination of another connection",
                attackerConsumer.receive(1000));
    }

    @Test
    public void testConsumerOnPredictedTempDestinationDoesNotReceiveMessagesOfOtherConnection() throws Exception {
        ActiveMQConnection victim = createConnection(true);
        Session victimSession = victim.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination knownDest = createTempDestination(victimSession);

        // temp destination names are <connectionId>:<sequence>, so the name of the next
        // temp destination of the other connection can be predicted and subscribed to
        // before that destination exists
        String knownName = knownDest.getPhysicalName();
        int separator = knownName.lastIndexOf(':');
        String predictedName = knownName.substring(0, separator + 1)
                + (Long.parseLong(knownName.substring(separator + 1)) + 1);

        ActiveMQConnection attacker = createConnection(false);
        Session attackerSession = attacker.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination attackerDest = createTempDestination(attackerSession);
        MessageConsumer attackerConsumer = attackerSession.createConsumer(
                tempDestination(predictedName + "," + attackerDest.getPhysicalName()));

        ActiveMQDestination predictedDest = createTempDestination(victimSession);
        assertEquals(predictedName, predictedDest.getPhysicalName());
        MessageConsumer victimConsumer = victimSession.createConsumer(predictedDest);

        assertOnlyOwnerSubscribed(predictedDest, victim);
        sendAndReceive(victimSession, predictedDest, victimConsumer, 5);
        assertNull("Received a message sent to a temporary destination of another connection",
                attackerConsumer.receive(1000));
    }

    @Test
    public void testCompositeBrowserCannotBrowseTempQueueOfOtherConnection() throws Exception {
        Assume.assumeFalse("queue browsers only apply to queues", topic);

        ActiveMQConnection victim = createConnection(true);
        Session victimSession = victim.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination victimDest = createTempDestination(victimSession);
        MessageProducer producer = victimSession.createProducer(victimDest);
        producer.send(victimSession.createTextMessage("secret"));

        ActiveMQConnection attacker = createConnection(false);
        Session attackerSession = attacker.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination attackerDest = createTempDestination(attackerSession);
        QueueBrowser browser = attackerSession.createBrowser(
                (Queue) tempDestination(victimDest.getPhysicalName() + "," + attackerDest.getPhysicalName()));
        try {
            Enumeration<?> browsed = browser.getEnumeration();
            fail("Browsing a temporary queue of another connection should fail, browsed: "
                    + browsed.hasMoreElements());
        } catch (InvalidDestinationException expected) {
            assertTrue(expected.getMessage().contains("created by another connection is not permitted"));
        }

        assertTrue(brokerService.getDestination(victimDest).getConsumers().isEmpty());
        MessageConsumer victimConsumer = victimSession.createConsumer(victimDest);
        Message message = victimConsumer.receive(2000);
        assertNotNull(message);
        assertEquals("secret", ((TextMessage) message).getText());
    }

    private ActiveMQConnection createConnection(boolean watchTopicAdvisories) throws JMSException {
        ActiveMQConnection connection = (ActiveMQConnection) factory.createConnection();
        connections.add(connection);
        connection.setWatchTopicAdvisories(watchTopicAdvisories);
        connection.start();
        return connection;
    }

    private ActiveMQDestination createTempDestination(Session session) throws JMSException {
        return (ActiveMQDestination) (topic ? session.createTemporaryTopic() : session.createTemporaryQueue());
    }

    private ActiveMQDestination tempDestination(String physicalName) {
        return topic ? new ActiveMQTempTopic(physicalName) : new ActiveMQTempQueue(physicalName);
    }

    private void assertOnlyOwnerSubscribed(ActiveMQDestination tempDest, ActiveMQConnection owner) throws Exception {
        List<Subscription> consumers = brokerService.getDestination(tempDest).getConsumers();
        assertEquals("Consumers of " + tempDest + ": " + consumers, 1, consumers.size());
        assertEquals(owner.getConnectionInfo().getConnectionId().getValue(),
                consumers.get(0).getConsumerInfo().getConsumerId().getConnectionId());
    }

    private void sendAndReceive(Session session, ActiveMQDestination dest, MessageConsumer consumer, int count)
            throws JMSException {
        MessageProducer producer = session.createProducer(dest);
        for (int i = 0; i < count; i++) {
            producer.send(session.createTextMessage("msg-" + i));
        }
        producer.close();
        for (int i = 0; i < count; i++) {
            Message message = consumer.receive(2000);
            assertNotNull("Message " + i + " not received by the owner of " + dest, message);
            assertEquals("msg-" + i, ((TextMessage) message).getText());
        }
    }
}
