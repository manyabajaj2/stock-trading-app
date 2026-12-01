package com.trading.userservice.config;

import org.springframework.context.annotation.Configuration;

@Configuration 
public class BCryptConfig{
    @Bean
    public BCryptPasswordEncoder  passwordEncoder(){
        return new BCryptPasswordEncoder();
    }
}