package com.trading.portfolioservice.entity;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import org.hibernate.annotations.UpdateTimestamp;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * One row = how many shares of ONE stock ONE user owns.
 * e.g. user abc-123 owns 10 TCS bought at an average of 3800.00
 *
 * BUY  -> quantity goes up, averagePrice is recalculated
 * SELL -> quantity goes down, row deleted when it reaches 0
 */
@Entity
@Table(name = "holdings",
       uniqueConstraints = @UniqueConstraint(columnNames = {"user_id", "symbol"}))  // real DB column names
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Holding {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private String id;

    @Column(name = "user_id", nullable = false)
    private String userId;

    @Column(nullable = false)
    private String symbol;

    // e.g. "Tata Consultancy Services" - shown in the UI next to the symbol
    @Column(nullable = false)
    private String companyName;

    @Column(nullable = false)
    private int quantity;

    // average buy price per share (used to calculate profit / loss)
    @Column(precision = 15, scale = 2)
    private BigDecimal averageBuyPrice;

    // total money spent = averagePrice x quantity
    @Column(precision = 15, scale = 2)
    private BigDecimal totalInvested;

    @UpdateTimestamp
    private LocalDateTime updatedAt;
}
