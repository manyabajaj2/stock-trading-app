package com.trading.apigateway.filter;

import java.nio.charset.StandardCharsets;
import java.util.List;

import javax.crypto.SecretKey;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.factory.AbstractGatewayFilterFactory;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

/**
 * Per-route JWT check ("a guard on the door").
 * It only runs on routes that list it in application.yaml:
 *
 * filters:
 * - JwtAuthFilter
 *
 * Routes without it (register, login) are open to everyone.
 *
 * On a guarded route:
 * token valid -> add "X-User-Id" (and "X-User-Email") and forward to the
 * service
 * token missing / invalid / expired / refresh token -> 401, the service is
 * never called
 *
 * Any X-User-Id the client sends itself is removed first,
 * otherwise anyone could pretend to be another user.
 */
@Component
@Slf4j
public class JwtAuthFilter extends AbstractGatewayFilterFactory<JwtAuthFilter.Config> {

    public static final String USER_ID_HEADER = "X-User-Id";
    public static final String USER_EMAIL_HEADER = "X-User-Email";
    private static final String BEARER_PREFIX = "Bearer ";

    private final SecretKey signingKey;

    // must be the SAME secret user-service signs tokens with
    public JwtAuthFilter(@Value("${jwt.secret}") String jwtSecret) {
        super(Config.class);
        this.signingKey = Keys.hmacShaKeyFor(jwtSecret.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Per-route settings. Nothing to configure yet - this is the place to add
     * options later (e.g. a required role) and set them per route in the yaml.
     */
    public static class Config {
    }

    @Override
    public GatewayFilter apply(Config config) {
        return (exchange, chain) -> {
            ServerHttpRequest request = exchange.getRequest();
            String path = request.getPath().toString();

            // skip JWT for public endpoints
            if (isPublicEndpoint(path)) {
                log.debug("Public endpoint - skipping JWT: {}", path);
                return chain.filter(exchange);
            }
            
            if (!request.getHeaders().containsHeader("Authorization")) {
                log.warn("Missing Authorization header: {}", path);

                return reject(exchange, "Authorization header missing");
            }

            String authHeader = request.getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
            if (authHeader == null || !authHeader.startsWith(BEARER_PREFIX)) {
                return reject(exchange, "malformed Authorization header");
            }

            String token = authHeader.substring(BEARER_PREFIX.length()).trim();

            Claims claims;
            try {
                // checks the signature AND the expiry date, throws if either is bad
                claims = Jwts.parser()
                        .verifyWith(signingKey)
                        .build()
                        .parseSignedClaims(token)
                        .getPayload();
            } catch (JwtException | IllegalArgumentException e) {
                log.warn("Rejected token for {} {}: {}", request.getMethod(), path, e.getMessage());
                return reject(exchange, "Invalid or expired token");
            }

            // refresh tokens are only for getting a new access token, not for calling APIs
            if (!"access".equals(claims.get("type", String.class))) {
                return reject(exchange, "Access token required");
            }

            String userId = claims.getSubject();
            if (userId == null || userId.isBlank()) {
                return reject(exchange, "Token has no user id");
            }

            String email = claims.get("email", String.class);
            log.debug("Authenticated user {} for {} {}", userId, request.getMethod(), path);

            // requests are read-only in WebFlux -> build a copy with the trusted headers
            ServerHttpRequest authenticatedRequest = request.mutate()
                    .headers(headers -> {
                        headers.remove(USER_ID_HEADER); // drop anything the client sent
                        headers.remove(USER_EMAIL_HEADER);
                        headers.set(USER_ID_HEADER, userId);
                        if (email != null) {
                            headers.set(USER_EMAIL_HEADER, email);
                        }
                    })
                    .build();

            return chain.filter(exchange.mutate().request(authenticatedRequest).build());
        };
    }

    // answer 401 with a small JSON body and stop - the request is not forwarded
    private Mono<Void> reject(ServerWebExchange exchange, String message) {
        ServerHttpResponse response = exchange.getResponse();
        response.setStatusCode(HttpStatus.UNAUTHORIZED);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);

        String body = "{\"status\":401,\"error\":\"Unauthorized\",\"message\":\"" + message + "\"}";
        DataBuffer buffer = response.bufferFactory().wrap(body.getBytes(StandardCharsets.UTF_8));
        return response.writeWith(Mono.just(buffer));
    }

    // paths that never need a token (prefix match)
    private static final List<String> PUBLIC_ENDPOINTS = List.of(
            "/api/v1/users/register",   // register
            "/api/v1/users/login",      // login
            "/actuator/health",         // health check
            "/ws"                       // websocket (live prices, market-data-service)
    );

    // true if the path starts with one of the public endpoints
    private boolean isPublicEndpoint(String path) {
        return PUBLIC_ENDPOINTS.stream().anyMatch(path::startsWith);
    }
}
