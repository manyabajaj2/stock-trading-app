package com.trading.portfolioservice.repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;

import com.trading.portfolioservice.entity.Holding;

public interface HoldingRepository extends JpaRepository<Holding, String> {

    // all stocks one user owns
    List<Holding> findByUserId(String userId);

    // one stock of one user (used when a BUY/SELL event arrives)
    Optional<Holding> findByUserIdAndSymbol(String userId, String symbol);
}
