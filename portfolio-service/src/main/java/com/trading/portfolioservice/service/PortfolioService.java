package com.trading.portfolioservice.service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.stereotype.Service;

import com.trading.portfolioservice.client.MarketDataClient;
import com.trading.portfolioservice.entity.Holding;
import com.trading.portfolioservice.repository.HoldingRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
@RequiredArgsConstructor
public class PortfolioService {

    private final HoldingRepository holdingRepository;

    private final MarketDataClient marketDataClient;

    // all holdings of a user (plain list, used by InternalPortfolioController)
    public List<Holding> getHoldings(String userId) {
        return holdingRepository.findByUserId(userId);
    }

    /**
     * Full portfolio of a user with live prices and profit/loss.
     * Returns one Map with:
     *  - holdings: list of items (one per stock)
     *  - totalInvested, currentValue, totalPnl, totalPnlPercent
     */
    public Map<String, Object> getPortfolio(String userId) {
        List<Holding> holdings = holdingRepository.findByUserId(userId);

        List<Map<String, Object>> portfolioItems = new ArrayList<>();

        BigDecimal totalInvested = BigDecimal.ZERO;
        BigDecimal currentValue = BigDecimal.ZERO;

        for (Holding holding : holdings) {
            try {
                // get current market price
                Map<String, Object> priceData = marketDataClient
                        .getStockPrice(holding.getSymbol());

                BigDecimal currentPrice = new BigDecimal(
                        priceData.get("price").toString());

                // value now = price x quantity
                BigDecimal holdingValue = currentPrice.multiply(BigDecimal.valueOf(holding.getQuantity()));

                BigDecimal invested = holding.getTotalInvested();
                BigDecimal pnl = holdingValue.subtract(invested);   // profit (+) or loss (-)

                // pnl % = pnl / invested x 100 (guard against divide by zero)
                BigDecimal pnlPercent = invested.compareTo(BigDecimal.ZERO) == 0
                        ? BigDecimal.ZERO
                        : pnl.divide(invested, 4, RoundingMode.HALF_UP)
                                .multiply(BigDecimal.valueOf(100))
                                .setScale(2, RoundingMode.HALF_UP);

                Map<String, Object> item = new HashMap<>();
                item.put("symbol", holding.getSymbol());
                item.put("isProfit", pnl.compareTo(BigDecimal.ZERO) > 0);
                item.put("quantity", holding.getQuantity());
                item.put("averageBuyPrice", holding.getAverageBuyPrice());
                item.put("currentPrice", currentPrice);
                item.put("invested", invested);
                item.put("currentValue", holdingValue);
                item.put("pnl", pnl);
                item.put("pnlPercent", pnlPercent);
                portfolioItems.add(item);

                // add to the grand totals
                totalInvested = totalInvested.add(invested);
                currentValue = currentValue.add(holdingValue);

            } catch (Exception e) {
                // market-data-service down or symbol unknown -> skip this stock, keep the rest
                log.error("Could not get price for {}: {}", holding.getSymbol(), e.getMessage());
            }
        }

        BigDecimal totalPnl = currentValue.subtract(totalInvested);
        BigDecimal totalPnlPercent = totalInvested.compareTo(BigDecimal.ZERO) == 0
                ? BigDecimal.ZERO
                : totalPnl.divide(totalInvested, 4, RoundingMode.HALF_UP)
                        .multiply(BigDecimal.valueOf(100))
                        .setScale(2, RoundingMode.HALF_UP);

        Map<String, Object> portfolio = new HashMap<>();
        portfolio.put("userId", userId);
        portfolio.put("holdings", portfolioItems);
        portfolio.put("totalInvested", totalInvested);
        portfolio.put("currentValue", currentValue);
        portfolio.put("totalPnl", totalPnl);
        portfolio.put("totalPnlPercent", totalPnlPercent);
        portfolio.put("isProfit", totalPnl.compareTo(BigDecimal.ZERO));
        return portfolio;
    }

    // one holding of a user, e.g. how many TCS shares they own
    public Holding getHolding(String userId, String symbol) {
        return holdingRepository.findByUserIdAndSymbol(userId, symbol)
                .orElseThrow(() -> new RuntimeException("No holding for " + symbol));
    }
}
