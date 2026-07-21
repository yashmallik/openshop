package com.openshop.orderservice.controller;

import com.openshop.orderservice.dto.CreateOrderRequest;
import com.openshop.orderservice.dto.OrderResponseDTO;
import com.openshop.orderservice.mapper.OrderMapper;
import com.openshop.orderservice.model.Order;
import com.openshop.orderservice.service.OrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@Slf4j
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private static final String ROLE_ADMIN = "ADMIN";
    private static final String CANCELLATION_REASON_USER_REQUESTED = "User requested cancellation";

    private final OrderService orderService;

    @PostMapping
    public ResponseEntity<Object> createOrder(
            @RequestHeader("X-User-Id") Long userId,
            @RequestHeader(value = "X-Idempotency-Key", required = false) String idempotencyKey,
            @RequestBody(required = false) CreateOrderRequest request) {

        Order order = orderService.createOrder(userId, idempotencyKey, request);
        if (order == null) {
            return ResponseEntity.badRequest().body("Cart is empty. Cannot checkout.");
        }
        return ResponseEntity.ok(order);
    }

    @GetMapping("/user")
    public ResponseEntity<List<Order>> getOrdersByUserId(@RequestHeader("X-User-Id") Long userId) {
        return ResponseEntity.ok(orderService.getOrdersByUserId(userId));
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<OrderResponseDTO> getOrderById(
            @RequestHeader("X-User-Id") Long userId,
            @RequestHeader(value = "X-User-Role", required = false) String role,
            @PathVariable UUID orderId) {

        Order order = orderService.getOrderById(orderId);

        boolean isAdmin = ROLE_ADMIN.equalsIgnoreCase(role);
        if (!isAdmin && !order.getUserId().equals(userId)) {
            return ResponseEntity.status(403).build();
        }

        return ResponseEntity.ok(OrderMapper.toResponseDTO(order));
    }

    @PostMapping("/{orderId}/cancel")
    public ResponseEntity<Object> cancelOrder(
            @PathVariable UUID orderId,
            @RequestHeader("X-User-Id") Long userId) {

        try {
            Order cancelledOrder = orderService.cancelOrder(orderId, userId, CANCELLATION_REASON_USER_REQUESTED);
            return ResponseEntity.ok(cancelledOrder);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(e.getMessage());
        }
    }
}
