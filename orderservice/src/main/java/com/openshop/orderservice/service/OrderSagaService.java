package com.openshop.orderservice.service;

import com.openshop.events.constants.KafkaTopics;
import com.openshop.events.inventory.InventoryRestoreRequestEvent;
import com.openshop.events.order.OrderInventoryReserveRequestEvent;
import com.openshop.events.order.OrderNotificationRequestEvent;
import com.openshop.events.order.OrderShippingRequestEvent;
import com.openshop.events.payment.PaymentRefundRequestEvent;
import com.openshop.orderservice.dto.CreateOrderRequest;
import com.openshop.orderservice.model.Order;
import com.openshop.orderservice.model.OrderStatus;
import com.openshop.orderservice.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderSagaService {

    private static final String NOTIFICATION_TYPE_ORDER_CONFIRMED = "ORDER_CONFIRMED";
    private static final String NOTIFICATION_TYPE_ORDER_CANCELLED = "ORDER_CANCELLED";
    private static final String NOTIFICATION_TYPE_REFUND_FAILED = "REFUND_FAILED";

    private static final String REFUND_REASON_INVENTORY_FAILED = "INVENTORY_FAILED";
    private static final String REFUND_REASON_SHIPPING_FAILED = "SHIPPING_FAILED";
    private static final String REFUND_REASON_USER_CANCELLED = "USER_CANCELLED";

    private static final String ADMIN_NOTIFICATION_EMAIL = "admin@openshop.com";
    private static final String DEFAULT_CUSTOMER_EMAIL = "customer@example.com";

    private static final String DEFAULT_SHIPPING_ADDRESS = "Customer Address";
    private static final String DEFAULT_CITY = "City";
    private static final String DEFAULT_STATE = "State";
    private static final String DEFAULT_ZIP_CODE = "000000";
    private static final String DEFAULT_COUNTRY = "Country";
    private static final String DEFAULT_PHONE_NUMBER = "0000000000";

    private static final Set<OrderStatus> NON_CANCELLABLE_TERMINAL_STATUSES =
            EnumSet.of(OrderStatus.CANCELLED, OrderStatus.REFUNDED, OrderStatus.FAILED);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final OrderRepository orderRepository;

    // In-memory cache for delivery params pending inventory reservation.
    // Keyed by orderId; entry removed once shipping request is dispatched.
    private final Map<UUID, CreateOrderRequest> deliveryParamsCache = new ConcurrentHashMap<>();

    public void storeDeliveryParams(UUID orderId, CreateOrderRequest deliveryParams) {
        if (deliveryParams != null) {
            deliveryParamsCache.put(orderId, deliveryParams);
        }
    }

    @Transactional
    public void processPaymentSuccess(UUID orderId, String transactionId) {
        Order order = findOrderOrThrow(orderId);
        order.setStatus(OrderStatus.PAYMENT_COMPLETED);
        orderRepository.save(order);

        OrderInventoryReserveRequestEvent inventoryRequest = OrderInventoryReserveRequestEvent.builder()
                .orderId(order.getId())
                .userId(order.getUserId())
                .items(order.getItems().stream()
                        .map(item -> OrderInventoryReserveRequestEvent.InventoryItem.builder()
                                .productId(item.getProductId())
                                .quantity(item.getQuantity())
                                .build())
                        .collect(Collectors.toList()))
                .correlationId(order.getId().toString())
                .timestamp(System.currentTimeMillis())
                .build();

        kafkaTemplate.send(KafkaTopics.ORDER_INVENTORY_RESERVE_REQUEST, orderId.toString(), inventoryRequest);
    }

    @Transactional
    public void processInventoryReserveSuccess(UUID orderId) {
        Order order = findOrderOrThrow(orderId);
        order.setStatus(OrderStatus.INVENTORY_RESERVED);
        orderRepository.save(order);

        CreateOrderRequest deliveryParams = deliveryParamsCache.remove(orderId);
        OrderShippingRequestEvent shippingRequest = buildShippingRequest(order, deliveryParams);
        kafkaTemplate.send(KafkaTopics.ORDER_SHIPPING_REQUEST, orderId.toString(), shippingRequest);
    }

    @Transactional
    public void processShippingSuccess(UUID orderId, String shipmentId, String trackingNumber) {
        Order order = findOrderOrThrow(orderId);
        order.setStatus(OrderStatus.CONFIRMED);
        orderRepository.save(order);

        OrderNotificationRequestEvent notification = buildNotificationEvent(
                order,
                DEFAULT_CUSTOMER_EMAIL,
                NOTIFICATION_TYPE_ORDER_CONFIRMED,
                OrderStatus.CONFIRMED.name(),
                "Your order has been confirmed and shipped. Tracking: " + trackingNumber);

        kafkaTemplate.send(KafkaTopics.ORDER_NOTIFICATION_REQUEST, orderId.toString(), notification);
    }

    @Transactional
    public void processPaymentFailure(UUID orderId, String transactionId) {
        Order order = findOrderOrThrow(orderId);
        order.setStatus(OrderStatus.FAILED);
        orderRepository.save(order);
        deliveryParamsCache.remove(orderId);
    }

    @Transactional
    public void processInventoryReserveFailure(UUID orderId, String reason) {
        Order order = findOrderOrThrow(orderId);

        kafkaTemplate.send(KafkaTopics.PAYMENT_REFUND_REQUEST, orderId.toString(),
                buildRefundRequest(order, REFUND_REASON_INVENTORY_FAILED));

        order.setStatus(OrderStatus.OUT_OF_STOCK);
        orderRepository.save(order);
        deliveryParamsCache.remove(orderId);
    }

    @Transactional
    public void processShippingFailure(UUID orderId, String reason) {
        Order order = findOrderOrThrow(orderId);

        kafkaTemplate.send(KafkaTopics.ORDER_INVENTORY_RESTORE_REQUEST, orderId.toString(),
                buildInventoryRestoreRequest(order, REFUND_REASON_SHIPPING_FAILED));

        kafkaTemplate.send(KafkaTopics.PAYMENT_REFUND_REQUEST, orderId.toString(),
                buildRefundRequest(order, REFUND_REASON_SHIPPING_FAILED));

        order.setStatus(OrderStatus.FAILED);
        orderRepository.save(order);
    }

    @Transactional
    public void processPaymentRefundSuccess(UUID orderId, String transactionId) {
        Order order = findOrderOrThrow(orderId);
        order.setStatus(OrderStatus.REFUNDED);
        orderRepository.save(order);
    }

    @Transactional
    public void processPaymentRefundFailure(UUID orderId, String reason) {
        Order order = findOrderOrThrow(orderId);
        order.setStatus(OrderStatus.REFUND_FAILED);
        orderRepository.save(order);

        String urgentMessage = "URGENT: Payment refund failed for order " + orderId + ". Reason: " + reason + ". Manual intervention required.";
        OrderNotificationRequestEvent notification = buildNotificationEvent(
                order, ADMIN_NOTIFICATION_EMAIL, NOTIFICATION_TYPE_REFUND_FAILED,
                OrderStatus.REFUND_FAILED.name(), urgentMessage);

        kafkaTemplate.send(KafkaTopics.ORDER_NOTIFICATION_REQUEST, orderId.toString(), notification);
        log.error("Refund failed for orderId: {} — manual intervention required. Reason: {}", orderId, reason);
    }

    @Transactional
    public void cancelOrder(UUID orderId, Long userId, String reason) {
        Order order = findOrderOrThrow(orderId);

        if (!order.getUserId().equals(userId)) {
            throw new IllegalArgumentException("Unauthorized: Order does not belong to user " + userId);
        }

        OrderStatus currentStatus = order.getStatus();

        if (NON_CANCELLABLE_TERMINAL_STATUSES.contains(currentStatus)) {
            throw new IllegalArgumentException("Order " + orderId + " is already in " + currentStatus + " status and cannot be cancelled");
        }
        if (currentStatus == OrderStatus.CONFIRMED) {
            throw new IllegalArgumentException("Order " + orderId + " has been confirmed/shipped and cannot be cancelled. Please contact support.");
        }

        if (currentStatus == OrderStatus.INVENTORY_RESERVED) {
            kafkaTemplate.send(KafkaTopics.ORDER_INVENTORY_RESTORE_REQUEST, orderId.toString(),
                    buildInventoryRestoreRequest(order, REFUND_REASON_USER_CANCELLED));
        }

        if (currentStatus == OrderStatus.INVENTORY_RESERVED || currentStatus == OrderStatus.PAYMENT_COMPLETED) {
            kafkaTemplate.send(KafkaTopics.PAYMENT_REFUND_REQUEST, orderId.toString(),
                    buildRefundRequest(order, REFUND_REASON_USER_CANCELLED));
        }

        order.setStatus(OrderStatus.CANCELLED);
        orderRepository.save(order);

        String cancellationMessage = buildCancellationMessage(reason);
        OrderNotificationRequestEvent notification = buildNotificationEvent(
                order, DEFAULT_CUSTOMER_EMAIL, NOTIFICATION_TYPE_ORDER_CANCELLED,
                OrderStatus.CANCELLED.name(), cancellationMessage);

        kafkaTemplate.send(KafkaTopics.ORDER_NOTIFICATION_REQUEST, orderId.toString(), notification);
    }

    private Order findOrderOrThrow(UUID orderId) {
        return orderRepository.findById(orderId)
                .orElseThrow(() -> new IllegalArgumentException("Order not found: " + orderId));
    }

    private InventoryRestoreRequestEvent buildInventoryRestoreRequest(Order order, String reason) {
        return InventoryRestoreRequestEvent.builder()
                .orderId(order.getId())
                .userId(order.getUserId())
                .items(order.getItems().stream()
                        .map(item -> InventoryRestoreRequestEvent.RestoreItem.builder()
                                .productId(item.getProductId())
                                .quantity(item.getQuantity())
                                .build())
                        .collect(Collectors.toList()))
                .reason(reason)
                .correlationId(order.getId().toString())
                .timestamp(System.currentTimeMillis())
                .build();
    }

    private PaymentRefundRequestEvent buildRefundRequest(Order order, String reason) {
        return PaymentRefundRequestEvent.builder()
                .orderId(order.getId())
                .userId(order.getUserId())
                .transactionId("txn-" + order.getId())
                .amount(order.getTotalPrice())
                .reason(reason)
                .correlationId(order.getId().toString())
                .timestamp(System.currentTimeMillis())
                .build();
    }

    private OrderShippingRequestEvent buildShippingRequest(Order order, CreateOrderRequest deliveryParams) {
        String shippingAddress = resolveDeliveryField(deliveryParams != null ? deliveryParams.getShippingAddress() : null, DEFAULT_SHIPPING_ADDRESS);
        String city = resolveDeliveryField(deliveryParams != null ? deliveryParams.getCity() : null, DEFAULT_CITY);
        String state = resolveDeliveryField(deliveryParams != null ? deliveryParams.getState() : null, DEFAULT_STATE);
        String zipCode = resolveDeliveryField(deliveryParams != null ? deliveryParams.getZipCode() : null, DEFAULT_ZIP_CODE);
        String country = resolveDeliveryField(deliveryParams != null ? deliveryParams.getCountry() : null, DEFAULT_COUNTRY);
        String phoneNumber = resolveDeliveryField(deliveryParams != null ? deliveryParams.getPhoneNumber() : null, DEFAULT_PHONE_NUMBER);

        return OrderShippingRequestEvent.builder()
                .orderId(order.getId())
                .userId(order.getUserId())
                .orderAmount(order.getTotalPrice())
                .shippingAddress(shippingAddress)
                .city(city)
                .state(state)
                .zipCode(zipCode)
                .country(country)
                .phoneNumber(phoneNumber)
                .correlationId(order.getId().toString())
                .timestamp(System.currentTimeMillis())
                .build();
    }

    private OrderNotificationRequestEvent buildNotificationEvent(
            Order order, String recipientEmail, String notificationType, String orderStatus, String message) {
        return OrderNotificationRequestEvent.builder()
                .orderId(order.getId())
                .userId(order.getUserId())
                .userEmail(recipientEmail)
                .notificationType(notificationType)
                .orderStatus(orderStatus)
                .orderAmount(order.getTotalPrice())
                .message(message)
                .correlationId(order.getId().toString())
                .timestamp(System.currentTimeMillis())
                .build();
    }

    private String resolveDeliveryField(String providedValue, String defaultValue) {
        return providedValue != null ? providedValue : defaultValue;
    }

    private String buildCancellationMessage(String reason) {
        String reasonSuffix = reason != null ? "Reason: " + reason + " " : "";
        return "Your order has been cancelled. " + reasonSuffix + "Refund will be processed within 5-7 business days.";
    }
}
