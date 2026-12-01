package com.trading.marketdataservice.service;

import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.trading.marketdataservice.dto.StockPrice;
import com.trading.marketdataservice.entity.Stock;
import com.trading.marketdataservice.repository.StockRepository;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import jakarta.annotation.PostConstruct;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
@RequiredArgsConstructor

public class MarketDataService {
    private final StockRepository stockRepository;

    private final Random random = new Random();

    private final RedisTemplate<String, Object> redisTemplate;

    private static final String PRICE_KEY_PREFIX = "stock:price:";

    private static final String PRICE_UPDATED_TOPIC = "stock.price.updated";

    private final SimpMessagingTemplate messagingTemplate;

    private final KafkaTemplate<String, Object> kafkaTemplate;

    private final Map<String, StockPrice> stockPrices = new ConcurrentHashMap<>();

    // runs after startup is complete (after DataInitializer has seeded the DB)
    @PostConstruct
    public void initializePrices() {
        log.info("Loading stock data...");

        List<Stock> stocks = stockRepository.findByActiveTrue();
        if (stocks.isEmpty()) {
            log.warn("No active stocks found");
            return;
        }
        stocks.forEach(stock -> {
            StockPrice stockPrice = new StockPrice();
            stockPrice.setSymbol(stock.getSymbol());
            stockPrice.setCompanyName(stock.getCompanyName());
            stockPrice.setPrice(stock.getInitialPrice());
            stockPrice.setOpen(stock.getInitialPrice());
            stockPrice.setHigh(stock.getInitialPrice());
            stockPrice.setLow(stock.getInitialPrice());
            stockPrice.setChange(BigDecimal.ZERO);
            stockPrice.setChangePercent(BigDecimal.ZERO);
            stockPrice.setVolume(0L);
            stockPrice.setTimestamp(LocalDateTime.now());

            stockPrices.put(stock.getSymbol(), stockPrice);

            log.info("Loaded Stock: {} at {}", stock.getSymbol(), stock.getInitialPrice());
        });

        log.info("Initialized {} stocks", stockPrices.size());
    }

    // price updates every 2 sec//
    @Scheduled(fixedRateString = "${market.price-update-interval}")
    public void updatePrices() {
        if (stockPrices.isEmpty()) {
            log.warn("no stocks loaded");
            return;
        }

        stockPrices.forEach((String symbol, StockPrice currentPrice) -> {
            BigDecimal oldPrice = currentPrice.getPrice();

            double priceMovement = (random.nextDouble() - 0.5) * 0.5;

            BigDecimal priceChange = oldPrice.multiply(BigDecimal.valueOf(priceMovement / 100))
                    .setScale(2, RoundingMode.HALF_UP);

            BigDecimal newPrice = oldPrice.add(priceChange).setScale(2, RoundingMode.HALF_UP);

            // prevent negative price
            if (newPrice.compareTo(BigDecimal.valueOf(1)) < 0) {
                newPrice = BigDecimal.valueOf(1);
            }

            BigDecimal changeAmount = newPrice
                    .subtract(currentPrice.getOpen())
                    .setScale(2, RoundingMode.HALF_UP);

            BigDecimal changePercent = changeAmount
                    .divide(currentPrice.getOpen(), 4, RoundingMode.HALF_UP)
                    .multiply(BigDecimal.valueOf(100))
                    .setScale(2, RoundingMode.HALF_UP);

            // update high and low
            BigDecimal newHigh = newPrice.compareTo(currentPrice.getHigh()) > 0
                    ? newPrice : currentPrice.getHigh();

            BigDecimal newLow = newPrice.compareTo(currentPrice.getLow()) < 0
                    ? newPrice : currentPrice.getLow();

            currentPrice.setPrice(newPrice);
            currentPrice.setChange(changeAmount);
            currentPrice.setChangePercent(changePercent);
            currentPrice.setHigh(newHigh);
            currentPrice.setLow(newLow);
            currentPrice.setTimestamp(LocalDateTime.now());

            // 1. cache in redis
            redisTemplate.opsForValue().set(PRICE_KEY_PREFIX + symbol, currentPrice);

            // 2. broadcast via websocket to all clients subscribed to this stock
            messagingTemplate.convertAndSend("/topic/prices/" + symbol, currentPrice);

            // 3. publish to kafka
            Map<String, Object> priceUpdatedEvent = new HashMap<>();
            priceUpdatedEvent.put("symbol", symbol);
            priceUpdatedEvent.put("price", newPrice);
            priceUpdatedEvent.put("timestamp", LocalDateTime.now().toString());

            kafkaTemplate.send(PRICE_UPDATED_TOPIC, symbol, priceUpdatedEvent);
        });

        log.debug("Prices updated for {} stocks", stockPrices.size());
    }

    // get current price from redis, falling back to the in-memory map
        public StockPrice getPrice(String symbol) {
            String key = symbol.toUpperCase();

            Object cached = redisTemplate.opsForValue().get(PRICE_KEY_PREFIX + key);
            if (cached instanceof StockPrice cachedPrice) {
                return cachedPrice;
            }

            // fallback
            StockPrice price = stockPrices.get(key);
            if (price == null) {
                throw new RuntimeException("Stock not found: " + symbol);
            }
            return price;
        }

    // get all active stock prices
    public List<StockPrice> getAllPrices() {
        return stockPrices.values().stream().toList();
    }

    // get all stocks
    public List<Stock> getAllStocks() {
        return stockRepository.findByActiveTrue();
    }
}
