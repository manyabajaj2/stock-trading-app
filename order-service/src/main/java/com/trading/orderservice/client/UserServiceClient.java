package com.trading.orderservice.client;

import java.math.BigDecimal;
import java.util.Map;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;

/**
 * Feign client that calls user-service over HTTP.
 * Used to check the wallet balance and to take / give money when an order executes.
 */
@FeignClient(name = "user-service", url = "${user.service.url}")
public interface UserServiceClient {

    // GET http://localhost:8081/api/v1/users/{userId}  -> user details incl. walletBalance
    @GetMapping("/api/v1/users/{userId}")
    Map<String, Object> getUserById(@PathVariable String userId);

    // POST http://localhost:8081/api/v1/users/{userId}/funds/deduct?amount=19262.25  (BUY)
    @PostMapping("/api/v1/users/{userId}/funds/deduct")
    Map<String, Object> deductFunds(@PathVariable String userId,
                                    @RequestParam BigDecimal amount);

    // POST http://localhost:8081/api/v1/users/{userId}/funds/credit?amount=19262.25  (SELL)
    @PostMapping("/api/v1/users/{userId}/funds/credit")
    Map<String, Object> creditFunds(@PathVariable String userId,
                                    @RequestParam BigDecimal amount);
}
