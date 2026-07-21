package com.openshop.orderservice.service;

import com.openshop.events.constants.KafkaTopics;
import com.openshop.events.payment.PaymentResponseEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentEventsConsumer {

    private static final String STATUS_SUCCESS = "SUCCESS";
    private static final String STATUS_FAILED = "FAILED";
    private static final String STATUS_REFUNDED = "REFUNDED";
    private static final String STATUS_REFUND_FAILED = "REFUND_FAILED";

    private final OrderSagaService orderSagaService;

    @KafkaListener(topics = KafkaTopics.PAYMENT_ORDER_RESPONSE, groupId = "order-service-group")
    public void consumePaymentEvent(PaymentResponseEvent event) {
        log.info("Received payment event for orderId {} with status {}", event.getOrderId(), event.getStatus());

        switch (event.getStatus()) {
            case STATUS_SUCCESS ->
                    orderSagaService.processPaymentSuccess(event.getOrderId(), event.getTransactionId());
            case STATUS_FAILED ->
                    orderSagaService.processPaymentFailure(event.getOrderId(), event.getTransactionId());
            case STATUS_REFUNDED ->
                    orderSagaService.processPaymentRefundSuccess(event.getOrderId(), event.getTransactionId());
            case STATUS_REFUND_FAILED ->
                    orderSagaService.processPaymentRefundFailure(event.getOrderId(), event.getFailureReason());
            default ->
                    log.warn("Unknown payment status {} for orderId {}", event.getStatus(), event.getOrderId());
        }
    }
}
