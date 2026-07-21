package com.openshop.shippingservice.service;

import com.openshop.events.constants.KafkaTopics;
import com.openshop.events.order.OrderShippingRequestEvent;
import com.openshop.events.shipping.ShippingResponseEvent;
import com.openshop.shippingservice.model.Shipment;
import com.openshop.shippingservice.repository.ShipmentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

@Slf4j
@Component
@RequiredArgsConstructor
public class ShippingRequestConsumer {

    private static final String SHIPMENT_STATUS_CREATED = "CREATED";
    private static final String RESPONSE_STATUS_SUCCESS = "SUCCESS";
    private static final String RESPONSE_STATUS_FAILED = "FAILED";

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ShipmentRepository shipmentRepository;

    @KafkaListener(topics = KafkaTopics.ORDER_SHIPPING_REQUEST, groupId = "shipping-service-group")
    public void consumeShippingRequest(OrderShippingRequestEvent event) {
        log.info("Received shipping request for orderId: {}", event.getOrderId());

        try {
            String trackingNumber = "TRACK-" + System.currentTimeMillis();

            Shipment savedShipment = shipmentRepository.save(Shipment.builder()
                    .orderId(event.getOrderId())
                    .userId(event.getUserId())
                    .address(event.getShippingAddress())
                    .trackingNumber(trackingNumber)
                    .status(SHIPMENT_STATUS_CREATED)
                    .createdAt(LocalDateTime.now())
                    .build());

            publishShippingResponse(event, savedShipment.getId(), RESPONSE_STATUS_SUCCESS, trackingNumber, null);

        } catch (Exception e) {
            log.error("Error processing shipping request for orderId: {}", event.getOrderId(), e);
            publishShippingResponse(event, null, RESPONSE_STATUS_FAILED, null, "Shipping processing error: " + e.getMessage());
        }
    }

    private void publishShippingResponse(OrderShippingRequestEvent event, java.util.UUID shipmentId,
                                         String status, String trackingNumber, String failureReason) {
        ShippingResponseEvent response = ShippingResponseEvent.builder()
                .orderId(event.getOrderId())
                .userId(event.getUserId())
                .shipmentId(shipmentId)
                .status(status)
                .trackingNumber(trackingNumber)
                .failureReason(failureReason)
                .correlationId(event.getCorrelationId())
                .timestamp(System.currentTimeMillis())
                .build();

        kafkaTemplate.send(KafkaTopics.SHIPPING_ORDER_RESPONSE, event.getOrderId().toString(), response);
    }
}
