package com.openshop.paymentservice.service;

import com.openshop.events.constants.KafkaTopics;
import com.openshop.events.payment.PaymentRefundRequestEvent;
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
public class PaymentRefundConsumer {

    private static final String PAYMENT_METHOD_CARD = "CARD";

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final PaymentService paymentService;

    @KafkaListener(topics = KafkaTopics.PAYMENT_REFUND_REQUEST, groupId = "payment-service-group")
    public void consumeRefundRequest(PaymentRefundRequestEvent event) {
        log.info("Received refund request for orderId: {}", event.getOrderId());

        try {
            boolean refundSucceeded = paymentService.refundPayment(
                    event.getOrderId(), event.getUserId(), event.getAmount());

            PaymentStatus resultStatus = refundSucceeded ? PaymentStatus.REFUNDED : PaymentStatus.REFUND_FAILED;
            String failureReason = refundSucceeded ? null : "Technical failure during refund";

            publishRefundResponse(event, resultStatus, failureReason);

        } catch (Exception e) {
            log.error("Error processing refund for orderId: {}", event.getOrderId(), e);
            publishRefundResponse(event, PaymentStatus.REFUND_FAILED, "Refund processing error: " + e.getMessage());
        }
    }

    private void publishRefundResponse(PaymentRefundRequestEvent event, PaymentStatus status, String failureReason) {
        PaymentResponseEvent response = PaymentResponseEvent.builder()
                .orderId(event.getOrderId())
                .userId(event.getUserId())
                .transactionId(event.getTransactionId())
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
