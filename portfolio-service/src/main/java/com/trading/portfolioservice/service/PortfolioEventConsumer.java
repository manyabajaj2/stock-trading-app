package com.trading.portfolioservice.service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Map;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.trading.portfolioservice.client.MarketDataClient;
import com.trading.portfolioservice.entity.Holding;
import com.trading.portfolioservice.repository.HoldingRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Listens to "order.executed" events sent by order-service
 * and updates the user's holdings.
 *
 * BUY  -> add shares (create the holding if it's the first time), recalculate average price
 * SELL -> remove shares, delete the holding when quantity reaches 0
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class PortfolioEventConsumer {

    private final HoldingRepository holdingRepository;

    private final MarketDataClient marketDataClient;

    @KafkaListener(topics = "order.executed", groupId = "portfolio-service")
    @Transactional
    public void consumeOrderExecuted(@Payload   Map<String, Object> payload) {
        log.info("Received order.executed event: {}", payload);

        try {
            // 1. read the values out of the event
            String userId = payload.get("userId").toString();
            String symbol = payload.get("symbol").toString();
            String type = payload.get("type").toString();                         // "BUY" / "SELL"
            int quantity = Integer.parseInt(payload.get("quantity").toString());
            BigDecimal price = new BigDecimal(payload.get("price").toString());

            log.info("Updating portfolio - user {} {} x {} at {}", userId, symbol, quantity, price);

            // 2. update the holding
            if ("BUY".equals(type)) {
                handleBuy(userId, symbol, quantity, price);
            } else if ("SELL".equals(type)) {
                handleSell(userId, symbol, quantity);
            } else {
                log.warn("Unknown order type: {}", type);
            }

        } catch (Exception e) {
            // don't crash the listener because of one bad message
            log.error("Failed to process order.executed payload {}: {}", payload, e.getMessage());
        }
    }

    /**
     * BUY: e.g. own 10 TCS (invested 38000), buy 5 more for 20000
     * -> quantity 15, invested 58000, average 58000 / 15 = 3866.67
     */
    private void handleBuy(String userId, String symbol, int quantity, BigDecimal price) {
        Holding holding = holdingRepository.findByUserIdAndSymbol(userId, symbol)
                .orElseGet(() -> createNewHolding(userId, symbol));   // first time buying this stock

        int newQuantity = holding.getQuantity() + quantity;
        BigDecimal newInvested = holding.getTotalInvested().add(price.multiply(BigDecimal.valueOf(quantity)));
        BigDecimal newAverage = newInvested.divide(BigDecimal.valueOf(newQuantity), 2, RoundingMode.HALF_UP);

        holding.setQuantity(newQuantity);
        holding.setTotalInvested(newInvested);
        holding.setAverageBuyPrice(newAverage);
        holdingRepository.save(holding);

        log.info("BUY applied: user {} now holds {} x {} @ avg {}", userId, newQuantity, symbol, newAverage);
    }

    /**
     * SELL: e.g. own 15 TCS @ avg 3866.67, sell 4
     * -> quantity 11, average stays 3866.67, invested = 3866.67 x 11
     */
    private void handleSell(String userId, String symbol, int quantity) {
        Holding holding = holdingRepository.findByUserIdAndSymbol(userId, symbol).orElse(null);

        if (holding == null) {
            log.warn("SELL ignored(Holding not found): user {} has no holding of {}", userId, symbol);
            return;
        }

        int newQuantity = holding.getQuantity() - quantity;

        if (newQuantity < 0) {
            // trying to sell more than owned -> don't touch the db, never store a negative quantity
            log.error("SELL rejected - insufficient balance: user {} owns {} x {} but tried to sell {}",
                    userId, holding.getQuantity(), symbol, quantity);
            return;
        }

        if (newQuantity == 0) {
            // sold everything -> remove the row
            holdingRepository.delete(holding);
            log.info("SELL applied: user {} sold all {}, holding removed", userId, symbol);
            return;
        }

        // selling doesn't change the average buy price, only how many shares are left
        BigDecimal newInvested = holding.getAverageBuyPrice()
                .multiply(BigDecimal.valueOf(newQuantity))
                .setScale(2, RoundingMode.HALF_UP);

        holding.setQuantity(newQuantity);
        holding.setTotalInvested(newInvested);
        holdingRepository.save(holding);

        log.info("SELL applied: user {} now holds {} x {}", userId, newQuantity, symbol);
    }

    // new empty holding; company name fetched from market-data-service
    private Holding createNewHolding(String userId, String symbol) {
        String companyName = symbol;   // fallback if market-data-service is down
        try {
            Map<String, Object> priceData = marketDataClient.getStockPrice(symbol);
            if (priceData.get("companyName") != null) {
                companyName = priceData.get("companyName").toString();
            }
        } catch (Exception e) {
            log.warn("Could not fetch company name for {}: {}", symbol, e.getMessage());
        }

        Holding holding = new Holding();
        holding.setUserId(userId);
        holding.setSymbol(symbol);
        holding.setCompanyName(companyName);
        holding.setQuantity(0);
        holding.setTotalInvested(BigDecimal.ZERO);
        holding.setAverageBuyPrice(BigDecimal.ZERO);
        return holding;
    }
}
