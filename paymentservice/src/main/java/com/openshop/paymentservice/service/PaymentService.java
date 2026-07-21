package com.openshop.paymentservice.service;

import com.openshop.events.constants.KafkaTopics;
import com.openshop.events.payment.PaymentResponseEvent;
import com.openshop.paymentservice.dto.PaymentRequest;
import com.openshop.paymentservice.dto.PaymentWebhookDTO;
import com.openshop.paymentservice.model.Payment;
import com.openshop.paymentservice.model.PaymentStatus;
import com.openshop.paymentservice.repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.Optional;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentService {

    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Transactional
    public Payment initiatePayment(PaymentRequest paymentRequest, String idempotencyKey) {
        Optional<Payment> existing = paymentRepository.findByIdempotencyKey(idempotencyKey);
        if (existing.isPresent()) {
            log.info("Duplicate payment request for idempotency key: {}", idempotencyKey);
            return existing.get();
        }

        Payment payment = Payment.builder()
                .orderId(paymentRequest.getOrderId())
                .userId(paymentRequest.getUserId())
                .amount(paymentRequest.getAmount())
                .transactionId(UUID.randomUUID().toString())
                .status(PaymentStatus.INITIATED)
                .idempotencyKey(idempotencyKey)
                .timestamp(LocalDateTime.now())
                .build();

        return paymentRepository.save(payment);
    }

    public Optional<Payment> getPaymentStatus(UUID orderId) {
        return paymentRepository.findByOrderId(orderId);
    }

    public boolean processPayment(UUID orderId, Long userId, Double amount) {
        Payment payment = Payment.builder()
                .orderId(orderId)
                .userId(userId)
                .amount(amount)
                .transactionId("txn-" + orderId)
                .status(PaymentStatus.SUCCESS)
                .timestamp(LocalDateTime.now())
                .build();

        paymentRepository.save(payment);
        return true;
    }

    public void processPaymentWebhook(PaymentWebhookDTO webhookDTO) {
        PaymentStatus incomingStatus = PaymentStatus.valueOf(webhookDTO.getStatus());

        if (incomingStatus != PaymentStatus.SUCCESS && incomingStatus != PaymentStatus.FAILED) {
            log.warn("Unhandled webhook status {} for orderId: {}", incomingStatus, webhookDTO.getOrderId());
            return;
        }

        paymentRepository.findByOrderId(webhookDTO.getOrderId()).ifPresent(payment -> {
            payment.setStatus(incomingStatus);
            paymentRepository.save(payment);
        });

        PaymentResponseEvent responseEvent = buildPaymentResponseEvent(webhookDTO, incomingStatus);
        kafkaTemplate.send(KafkaTopics.PAYMENT_ORDER_RESPONSE, webhookDTO.getOrderId().toString(), responseEvent);
    }

    public boolean refundPayment(UUID orderId, Long userId, Double amount) {
        Optional<Payment> paymentOptional = paymentRepository.findByOrderId(orderId);

        if (paymentOptional.isEmpty()) {
            log.error("Payment not found for orderId: {}", orderId);
            return false;
        }

        Payment payment = paymentOptional.get();

        if (payment.getStatus() != PaymentStatus.SUCCESS) {
            log.warn("Cannot refund orderId: {} — current status: {}", orderId, payment.getStatus());
            return false;
        }

        payment.setStatus(PaymentStatus.REFUNDED);
        paymentRepository.save(payment);
        return true;
    }

    private PaymentResponseEvent buildPaymentResponseEvent(PaymentWebhookDTO webhookDTO, PaymentStatus status) {
        return PaymentResponseEvent.builder()
                .orderId(webhookDTO.getOrderId())
                .userId(null)
                .transactionId(webhookDTO.getTransactionId())
                .status(status.name())
                .amount(webhookDTO.getAmount())
                .paymentMethod(webhookDTO.getPaymentMethod())
                .failureReason(status == PaymentStatus.FAILED ? "Payment gateway reported failure" : null)
                .correlationId(webhookDTO.getOrderId().toString())
                .timestamp(System.currentTimeMillis())
                .build();
    }
}
