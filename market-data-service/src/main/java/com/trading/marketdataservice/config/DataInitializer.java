package com.trading.marketdataservice.config;

import com.trading.marketdataservice.entity.Stock;
import com.trading.marketdataservice.repository.StockRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.List;

/**
 * Seeds the stocks table with a starter list on application startup.
 * Runs only when the table is empty, so restarts don't create duplicates.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class DataInitializer implements CommandLineRunner {

    private final StockRepository stockRepository;

    @Override
    public void run(String... args) {
        if (stockRepository.count() > 0) {
            log.info("Stocks already present, skipping seed");
            return;
        }

        List<Stock> stocks = List.of(
                stock("RELIANCE", "Reliance Industries Ltd", "2900.00"),
                stock("TCS", "Tata Consultancy Services Ltd", "4100.00"),
                stock("INFY", "Infosys Ltd", "1800.00"),
                stock("HDFCBANK", "HDFC Bank Ltd", "1700.00"),
                stock("ICICIBANK", "ICICI Bank Ltd", "1250.00"),
                stock("SBIN", "State Bank of India", "820.00"),
                stock("ITC", "ITC Ltd", "470.00"),
                stock("WIPRO", "Wipro Ltd", "560.00"));

        stockRepository.saveAll(stocks);
        log.info("Seeded {} stocks", stocks.size());
    }

    private Stock stock(String symbol, String companyName, String initialPrice) {
        return new Stock(symbol, companyName, new BigDecimal(initialPrice), "NSE", "INR", true);
    }
}
