package com.trading.portfolioservice.client;

import java.util.Map;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;

/**
 * Feign client that calls market-data-service over HTTP.
 * Used to get the live price (for profit/loss) and the company name of a stock.
 */
@FeignClient(name = "market-data-service", url = "${market.service.url}")
public interface MarketDataClient {

    // calls GET http://localhost:8082/api/v1/market/stocks/{symbol}
    // returns {"symbol":"TCS","companyName":"Tata Consultancy Services","price":3852.45, ...}
    @GetMapping("/api/v1/market/stocks/{symbol}")
    Map<String, Object> getStockPrice(@PathVariable("symbol") String symbol);

    
}
