package com.openshop.apigateway.filter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;

import java.net.URI;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import static org.springframework.cloud.gateway.support.ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR;

@Component
public class GlobalLoggingFilter implements GlobalFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GlobalLoggingFilter.class);

    private static final String HEADER_USERNAME = "X-User-Name";
    private static final String HEADER_USER_ID = "X-User-Id";
    private static final String HEADER_USER_ROLE = "X-User-Role";
    private static final String HEADER_FORWARDED_FOR = "X-Forwarded-For";
    private static final String HEADER_REAL_IP = "X-Real-IP";
    private static final String AUTH_PATH_SEGMENT = "/api/auth/";

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        ServerHttpRequest request = exchange.getRequest();
        long startTime = System.currentTimeMillis();

        Route route = exchange.getAttribute(GATEWAY_ROUTE_ATTR);
        String routeId = route != null ? route.getId() : "UNKNOWN";
        URI targetUri = route != null ? route.getUri() : null;
        String serviceTarget = targetUri != null ? targetUri.getHost() + ":" + targetUri.getPort() : "UNKNOWN";

        String method = request.getMethod().name();
        String path = request.getURI().getPath();
        String query = request.getURI().getQuery();
        String fullPath = query != null ? path + "?" + query : path;
        String clientIp = resolveClientIp(request);
        String username = request.getHeaders().getFirst(HEADER_USERNAME);
        String userId = request.getHeaders().getFirst(HEADER_USER_ID);
        String userRole = request.getHeaders().getFirst(HEADER_USER_ROLE);
        boolean isAuthRequest = path.contains(AUTH_PATH_SEGMENT);

        log.info("REQUEST route={} method={} path={} client={} service={} user={} userId={} role={}",
                routeId, method, fullPath, clientIp, serviceTarget,
                username != null ? username : (isAuthRequest ? "AUTH" : "PUBLIC"),
                userId, userRole);

        return chain.filter(exchange).then(Mono.fromRunnable(() -> {
            long durationMs = System.currentTimeMillis() - startTime;
            int statusCode = exchange.getResponse().getStatusCode() != null
                    ? exchange.getResponse().getStatusCode().value()
                    : 0;

            log.info("RESPONSE route={} status={} durationMs={} service={} user={}",
                    routeId, statusCode, durationMs, serviceTarget,
                    username != null ? username : (isAuthRequest ? "AUTH" : "PUBLIC"));
        }));
    }

    private String resolveClientIp(ServerHttpRequest request) {
        HttpHeaders headers = request.getHeaders();

        String forwardedFor = headers.getFirst(HEADER_FORWARDED_FOR);
        if (forwardedFor != null && !forwardedFor.isBlank()) {
            return forwardedFor.split(",")[0].trim();
        }

        String realIp = headers.getFirst(HEADER_REAL_IP);
        if (realIp != null && !realIp.isBlank()) {
            return realIp;
        }

        return request.getRemoteAddress() != null
                ? request.getRemoteAddress().getAddress().getHostAddress()
                : "UNKNOWN";
    }

    @Override
    public int getOrder() {
        return -1;
    }
}
