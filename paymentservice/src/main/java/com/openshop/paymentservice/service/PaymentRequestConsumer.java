package com.openshop.paymentservice.service;

import com.openshop.events.constants.KafkaTopics;
import com.openshop.events.order.OrderPaymentRequestEvent;
import com.openshop.events.payment.PaymentResponseEvent;
import com.openshop.paymentservice.model.PaymentStatus;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentRequestConsumer {

    private static final String PAYMENT_METHOD_CARD = "CARD";

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final PaymentService paymentService;

    @KafkaListener(topics = KafkaTopics.ORDER_PAYMENT_REQUEST, groupId = "payment-service-group")
    public void consumePaymentRequest(OrderPaymentRequestEvent event) {
        log.info("Received payment request for orderId: {}", event.getOrderId());

        try {
            boolean paymentSucceeded = paymentService.processPayment(
                    event.getOrderId(), event.getUserId(), event.getAmount());

            PaymentStatus resultStatus = paymentSucceeded ? PaymentStatus.SUCCESS : PaymentStatus.FAILED;
            String failureReason = paymentSucceeded ? null : "Payment processing failed";

            publishPaymentResponse(event, resultStatus, failureReason);

        } catch (Exception e) {
            log.error("Error processing payment for orderId: {}", event.getOrderId(), e);
            publishPaymentResponse(event, PaymentStatus.FAILED, "Payment processing error: " + e.getMessage());
        }
    }

    private void publishPaymentResponse(OrderPaymentRequestEvent event, PaymentStatus status, String failureReason) {
        PaymentResponseEvent response = PaymentResponseEvent.builder()
                .orderId(event.getOrderId())
                .userId(event.getUserId())
                .transactionId("txn-" + event.getOrderId())
                .status(status.name())
                .amount(event.getAmount())
                .paymentMethod(PAYMENT_METHOD_CARD)
                .failureReason(failureReason)
                .correlationId(event.getCorrelationId())
                .timestamp(System.currentTimeMillis())
                .build();

        kafkaTemplate.send(KafkaTopics.PAYMENT_ORDER_RESPONSE, event.getOrderId().toString(), response);
    }
}
