package com.trading.orderservice.client;

import java.util.Map;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;

/**
 * Feign client that calls market-data-service over HTTP.
 * Spring creates the implementation at startup - we only declare the method.
 */
@FeignClient(name = "market-data-service", url = "${market.service.url}")
public interface MarketDataClient {

    // calls GET http://localhost:8082/api/v1/market/stocks/{symbol}
    @GetMapping("/api/v1/market/stocks/{symbol}")
    Map<String, Object> getStockPrice(@PathVariable("symbol") String symbol);
}
