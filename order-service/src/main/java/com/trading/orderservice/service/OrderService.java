package com.trading.orderservice.service;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.trading.orderservice.client.MarketDataClient;
import com.trading.orderservice.client.UserServiceClient;
import com.trading.orderservice.dto.OrderRequest;
import com.trading.orderservice.entity.Order;
import com.trading.orderservice.entity.OrderStatus;
import com.trading.orderservice.entity.OrderType;
import com.trading.orderservice.repository.OrderRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;

    private final MarketDataClient marketDataClient;

    private final UserServiceClient userServiceClient;

    private static final String ORDER_EXECUTED_TOPIC = "order.executed";

    private static final String ORDER_FAILED_TOPIC = "order.failed";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    /**
     * place a but or sell order
     * flow:
     * 1. get current price from market
     * 2. calculate total amount
     * 3.
     * execute
     * 4.
     * publish order event to kafka
     */

    public Order placeOrder(OrderRequest request) {
        log.info("Placing {} order: {} x {} for user: {}",
                request.getType(), request.getQuantity(), request.getSymbol(), request.getUserId());

        Map<String, Object> priceData = marketDataClient
                .getStockPrice(request.getSymbol());

        BigDecimal currentPrice = new BigDecimal(
                priceData.get("price").toString());

        BigDecimal totalAmount = currentPrice.multiply(BigDecimal.valueOf(request.getQuantity()));

        Order order = new Order();
        order.setUserId(request.getUserId());
        order.setSymbol(request.getSymbol());
        order.setType(request.getType());
        order.setQuantity(request.getQuantity());
        order.setPrice(currentPrice);
        order.setTotalAmount(totalAmount);
        order.setStatus(OrderStatus.PENDING);

        Order savedOrder = orderRepository.save(order);
        log.info("Order Created:{}", savedOrder.getId());

        try {
            if (request.getType() == OrderType.BUY) {
                userServiceClient.deductFunds(
                        request.getUserId(), totalAmount);
            } else {
                userServiceClient.creditFunds(
                        request.getUserId(), totalAmount);
            }

            savedOrder.setStatus(OrderStatus.EXECUTED);
            savedOrder.setExecutedAt(LocalDateTime.now());
            orderRepository.save(savedOrder);

            log.info("Order EXECUTED: {} {} x {} at {}",
                    request.getType(), request.getQuantity(),
                    request.getSymbol(), currentPrice);

            // 4. tell other services (portfolio, notification) what happened
            publishOrderEvent(ORDER_EXECUTED_TOPIC, savedOrder, null);
        } catch (Exception e) {
            // e.g. insufficient funds, or user-service is down
            log.error("Order FAILED: {} - {}", savedOrder.getId(), e.getMessage());
            savedOrder.setStatus(OrderStatus.FAILED);
            savedOrder.setFailureReason(e.getMessage());
            orderRepository.save(savedOrder);

            publishOrderEvent(ORDER_FAILED_TOPIC, savedOrder, e.getMessage());
        }

        return savedOrder;
    }

    /**
     * Get one order by its id.
     * Throws if the id doesn't exist (controller then checks it belongs to the user).
     */
    public Order getOrder(String orderId) {
        return orderRepository.findById(orderId)
                .orElseThrow(() -> new RuntimeException("Order not found: " + orderId));
    }

    /**
     * Get all orders of one user, newest first.
     */
    public List<Order> getUserOrders(String userId) {
        return orderRepository.findByUserIdOrderByCreatedAtDesc(userId);
    }

    /**
     * Sends the order result to Kafka.
     * EXECUTED -> topic "order.executed" (portfolio-service updates holdings)
     * FAILED -> topic "order.failed" (notification-service tells the user)
     */
    private void publishOrderEvent(String topic, Order order, String reason) {
        Map<String, Object> orderEvent = new HashMap<>();
        orderEvent.put("orderId", order.getId());
        orderEvent.put("userId", order.getUserId());
        orderEvent.put("symbol", order.getSymbol());
        orderEvent.put("type", order.getType().name()); // "BUY" / "SELL"
        orderEvent.put("status", order.getStatus().name()); // "EXECUTED" / "FAILED"
        orderEvent.put("quantity", order.getQuantity());
        orderEvent.put("price", order.getPrice());
        orderEvent.put("totalAmount", order.getTotalAmount());
        if(reason != null) orderEvent.put("failureReason", reason);
        orderEvent.put("timestamp", LocalDateTime.now().toString());

        // key = userId -> all events of one user go to the same partition, in order
        kafkaTemplate.send(topic, order.getUserId(), orderEvent);
        log.info("Published {} event for order {}", topic, order.getId());
    }

}
