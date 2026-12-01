package com.trading.marketdataservice.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.simp.config.MessageBrokerRegistry;
import org.springframework.web.socket.config.annotation.EnableWebSocketMessageBroker;
import org.springframework.web.socket.config.annotation.StompEndpointRegistry;
import org.springframework.web.socket.config.annotation.WebSocketMessageBrokerConfigurer;

/**
 * Enables STOMP over WebSocket. Clients connect to /ws and subscribe to
 * /topic/prices/{SYMBOL} to receive live price updates.
 * 1. xlient connects to ws endpoint
 * 2.cliend subsribes to /topic/prices/{symbol}
 * 3.server publishes price updates to that topic
 * 4. client receives updates in real time
 */
@Configuration
@EnableWebSocketMessageBroker
public class WebSocketConfig implements WebSocketMessageBrokerConfigurer {

    @Override
    public void configureMessageBroker(MessageBrokerRegistry registry) {
        registry.enableSimpleBroker("/topic");               // server -> client destinations, broadcast to all subscribers
        registry.setApplicationDestinationPrefixes("/app");  // client -> server destinations
    }

    @Override
    public void registerStompEndpoints(StompEndpointRegistry registry) {
        registry.addEndpoint("/ws")
                .setAllowedOriginPatterns("*")
                .withSockJS();
                 // dev only: allow any frontend origin, websocket endpoint- clients connect here
    }
}
