package com.trading.notificationservice.service;

import java.util.Map;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import lombok.extern.slf4j.Slf4j;

/**
 * Listens to events from other services and notifies the user.
 *
 * user.registered -> welcome message           (sent by user-service)
 * order.executed  -> "your order went through" (sent by order-service)
 * order.failed    -> "your order failed: why"  (sent by order-service)
 *
 * For now "notify" = write the message to the log.
 * Later this can be swapped for saving to a DB / email / websocket push.
 */
@Service
@Slf4j
public class NotificationService {

    @KafkaListener(topics = "user.registered", groupId = "notification-service")
    public void handleUserRegistered(@Payload Map<String, Object> payload) {
        log.info("Received user.registered event: {}", payload);

        try {
            String userId = payload.get("userId").toString();
            String firstName = valueOr(payload, "firstName", "there");
            String balance = valueOr(payload, "walletBalance", "0");

            notify(userId, "Welcome " + firstName
                    + "! Your account is ready with a wallet balance of " + balance + ".");

        } catch (Exception e) {
            // don't crash the listener because of one bad message
            log.error("Failed to process user.registered payload {}: {}", payload, e.getMessage());
        }
    }

    @KafkaListener(topics = "order.executed", groupId = "notification-service")
    public void handleOrderExecuted(@Payload Map<String, Object> payload) {
        log.info("Received order.executed event: {}", payload);

        try {
            String userId = payload.get("userId").toString();
            String type = payload.get("type").toString();          // "BUY" / "SELL"
            String symbol = payload.get("symbol").toString();
            Object quantity = payload.get("quantity");
            Object price = payload.get("price");
            Object total = payload.getOrDefault("totalAmount", "-");

            String verb = "BUY".equals(type) ? "Bought" : "Sold";

            notify(userId, verb + " " + quantity + " x " + symbol
                    + " at " + price + " (total " + total + ").");

        } catch (Exception e) {
            log.error("Failed to process order.executed payload {}: {}", payload, e.getMessage());
        }
    }

    @KafkaListener(topics = "order.failed", groupId = "notification-service")
    public void handleOrderFailed(@Payload Map<String, Object> payload) {
        log.info("Received order.failed event: {}", payload);

        try {
            String userId = payload.get("userId").toString();
            String type = payload.get("type").toString();
            String symbol = payload.get("symbol").toString();
            String quantity = payload.get("quantity").toString();
            String reason = valueOr(payload, "failureReason", "unknown error");

            notify(userId, "Your " + type + " order for " + quantity + " x " + symbol
                    + " failed: " + reason);

        } catch (Exception e) {
            log.error("Failed to process order.failed payload {}: {}", payload, e.getMessage());
        }
    }

    // the single place where a notification is "delivered" - only logs for now
    private void notify(String userId, String message) {
        log.info("NOTIFY user {}: {}", userId, message);
    }

    // read an optional field from the event, with a default if it's missing
    private String valueOr(Map<String, Object> payload, String key, String fallback) {
        Object value = payload.get(key);
        return value != null ? value.toString() : fallback;
    }
}
