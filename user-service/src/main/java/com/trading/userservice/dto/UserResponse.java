package com.trading.userservice.dto;

import com.trading.userservice.entity.UserStatus;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class UserResponse {

    private String id;

    private String email;

    private String firstname;

    private String lastname;

    private BigDecimal walletBalance;

    private UserStatus status;

    private LocalDateTime createdAt;
}