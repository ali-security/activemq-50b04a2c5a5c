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
package org.apache.activemq.transport;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.BrokerServiceAware;
import org.apache.activemq.broker.SslContext;
import org.apache.activemq.transport.nio.BrokerNIOSSLTransportFactory;
import org.apache.activemq.util.IOExceptionSupport;
import org.apache.activemq.util.TypedFactoryFinder;
import org.apache.activemq.util.URISupport;
import org.apache.activemq.util.URISupport.CompositeData;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.Map;

/**
 * @author <a href="http://hiramchirino.com">Hiram Chirino</a>
 */
public class TransportFactorySupport {

    private static final String WIRE_FORMAT_OPTION = "wireFormat";

    public static TransportServer bind(BrokerService brokerService, URI location) throws IOException {
        validateFactoryKeys(location);
        // The broker accepts the NIO SSL connections with the BrokerNIOSSLTransport which
        // processes the TLS handshake updates triggered by clients (CVE-2026-39304)
        TransportFactory tf = BrokerNIOSSLTransportFactory.forBroker(TransportFactory.findTransportFactory(location));
        if( brokerService!=null && tf instanceof BrokerServiceAware) {
            ((BrokerServiceAware)tf).setBrokerService(brokerService);
        }
        try {
            if( brokerService!=null ) {
                SslContext.setCurrentSslContext(brokerService.getSslContext());
            }
            return tf.doBind(location);
        } finally {
            SslContext.setCurrentSslContext(null);
        }
    }

    /**
     * Validates the keys a {@link TransportFactory} looks up in its META-INF/services
     * directories, the transport scheme and the wireFormat option, of the given location
     * and of every location nested inside of it (composite locations like
     * <code>failover:(...)</code> or <code>static:(...)</code>) so the location can not be
     * used to escape those directories once it is handed to the {@link TransportFactory}.
     *
     * @param location the transport location to validate
     * @throws IOException if a factory key of the location is not valid
     *
     * @see <a href="https://activemq.apache.org/security-advisories.data/CVE-2026-33227-announcement.txt">CVE-2026-33227</a>
     */
    public static void validateFactoryKeys(URI location) throws IOException {
        final Deque<URI> pending = new ArrayDeque<URI>();
        pending.add(location);
        while (!pending.isEmpty()) {
            final URI uri = pending.poll();
            final String scheme = uri.getScheme();
            if (scheme != null) {
                try {
                    TypedFactoryFinder.validateKey(scheme);
                } catch (InstantiationException e) {
                    throw IOExceptionSupport.create("Transport scheme NOT recognized: [" + scheme + "]", e);
                }
            }

            final Map<String, String> options;
            try {
                if (URISupport.isCompositeURI(uri)) {
                    final CompositeData data = URISupport.parseComposite(uri);
                    options = data.getParameters();
                    Collections.addAll(pending, data.getComponents());
                } else {
                    options = URISupport.parseParameters(uri);
                }
            } catch (URISyntaxException | IllegalArgumentException e) {
                // The TransportFactory can not parse these options either so they are
                // never used to look up a factory, leave it to report the error
                continue;
            }
            validateWireFormatOption(options);
        }
    }

    /**
     * Validates the wireFormat option a {@link TransportFactory} uses as the key to look up
     * the WireFormatFactory in its META-INF/services directory. Prefixed wireFormat options
     * (like <code>nested.wireFormat</code> or <code>discovered.wireFormat</code>) are
     * validated as well, they become the wireFormat option of the nested locations.
     *
     * @param options the transport options
     * @throws IOException if the wireFormat option is not valid
     *
     * @see <a href="https://activemq.apache.org/security-advisories.data/CVE-2026-33227-announcement.txt">CVE-2026-33227</a>
     */
    public static void validateWireFormatOption(Map<String, String> options) throws IOException {
        for (Map.Entry<String, String> option : options.entrySet()) {
            final String key = option.getKey();
            final String wireFormat = option.getValue();
            if (wireFormat != null && key != null
                    && (key.equals(WIRE_FORMAT_OPTION) || key.endsWith("." + WIRE_FORMAT_OPTION))) {
                try {
                    TypedFactoryFinder.validateKey(wireFormat);
                } catch (InstantiationException e) {
                    throw IOExceptionSupport.create("Could not create wire format factory for: " + wireFormat + ", reason: " + e, e);
                }
            }
        }
    }

}
