package com.openshop.inventoryservice.service;

import com.openshop.events.constants.KafkaTopics;
import com.openshop.events.inventory.InventoryReserveResponseEvent;
import com.openshop.events.inventory.InventoryRestoreRequestEvent;
import com.openshop.events.order.OrderInventoryReserveRequestEvent;
import com.openshop.inventoryservice.model.InventoryReservation;
import com.openshop.inventoryservice.repository.InventoryReservationRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

@Slf4j
@Component
@RequiredArgsConstructor
public class InventoryRequestConsumer {

    private static final String STATUS_RESERVED = "RESERVED";
    private static final String STATUS_FAILED = "FAILED";
    private static final String STATUS_SUCCESS = "SUCCESS";

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final InventoryService inventoryService;
    private final InventoryReservationRepository reservationRepository;

    @Transactional
    @KafkaListener(topics = KafkaTopics.ORDER_INVENTORY_RESERVE_REQUEST, groupId = "inventory-service-group")
    public void consumeInventoryReserveRequest(OrderInventoryReserveRequestEvent event) {
        log.info("Received inventory reserve request for orderId: {}", event.getOrderId());

        Optional<InventoryReservation> existingReservation = reservationRepository.findByCorrelationId(event.getCorrelationId());
        if (existingReservation.isPresent()) {
            log.info("Duplicate reserve request for correlationId: {}", event.getCorrelationId());
            publishCachedReserveResponse(event, existingReservation.get());
            return;
        }

        List<InventoryReserveResponseEvent.ReservedItem> reservedItems = new ArrayList<>();
        List<OrderInventoryReserveRequestEvent.InventoryItem> successfullyReservedItems = new ArrayList<>();
        String failureReason = null;

        for (OrderInventoryReserveRequestEvent.InventoryItem item : event.getItems()) {
            try {
                boolean reserved = inventoryService.reduceInventory(item.getProductId(), item.getQuantity());
                reservedItems.add(buildReservedItem(item, reserved));

                if (!reserved) {
                    failureReason = "Insufficient inventory for product: " + item.getProductId();
                    rollbackReservedItems(successfullyReservedItems);
                    break;
                }
                successfullyReservedItems.add(item);

            } catch (Exception e) {
                log.error("Error reserving inventory for product: {}", item.getProductId(), e);
                reservedItems.add(buildReservedItem(item, false));
                failureReason = "Error reserving inventory: " + e.getMessage();
                rollbackReservedItems(successfullyReservedItems);
                break;
            }
        }

        boolean allReserved = failureReason == null;

        saveReservationRecord(event, allReserved, successfullyReservedItems.size());

        InventoryReserveResponseEvent response = buildReserveResponse(event, reservedItems, allReserved, failureReason);
        kafkaTemplate.send(KafkaTopics.INVENTORY_ORDER_RESERVE_RESPONSE, event.getOrderId().toString(), response);
    }

    @KafkaListener(topics = KafkaTopics.ORDER_INVENTORY_RESTORE_REQUEST, groupId = "inventory-service-group")
    public void consumeInventoryRestoreRequest(InventoryRestoreRequestEvent event) {
        log.info("Received inventory restore request for orderId: {}", event.getOrderId());

        try {
            for (InventoryRestoreRequestEvent.RestoreItem item : event.getItems()) {
                inventoryService.increaseInventory(item.getProductId().toString(), item.getQuantity());
            }
        } catch (Exception e) {
            log.error("CRITICAL: Error restoring inventory for orderId: {} - manual intervention required", event.getOrderId(), e);
        }
    }

    private void rollbackReservedItems(List<OrderInventoryReserveRequestEvent.InventoryItem> successfullyReservedItems) {
        for (OrderInventoryReserveRequestEvent.InventoryItem item : successfullyReservedItems) {
            try {
                inventoryService.increaseInventory(item.getProductId().toString(), item.getQuantity());
            } catch (Exception e) {
                log.error("CRITICAL: Failed to rollback inventory for product: {} — manual intervention required", item.getProductId(), e);
            }
        }
    }

    private void saveReservationRecord(OrderInventoryReserveRequestEvent event, boolean allReserved, int reservedItemCount) {
        InventoryReservation reservation = InventoryReservation.builder()
                .orderId(event.getOrderId())
                .correlationId(event.getCorrelationId())
                .status(allReserved ? STATUS_RESERVED : STATUS_FAILED)
                .details("Reserved " + reservedItemCount + " items")
                .build();
        reservationRepository.save(reservation);
    }

    private void publishCachedReserveResponse(OrderInventoryReserveRequestEvent event, InventoryReservation reservation) {
        String cachedStatus = reservation.getStatus();
        InventoryReserveResponseEvent response = InventoryReserveResponseEvent.builder()
                .orderId(event.getOrderId())
                .userId(event.getUserId())
                .status(cachedStatus)
                .failureReason(STATUS_FAILED.equals(cachedStatus) ? "Previously failed" : null)
                .reservedItems(new ArrayList<>())
                .correlationId(event.getCorrelationId())
                .timestamp(System.currentTimeMillis())
                .build();
        kafkaTemplate.send(KafkaTopics.INVENTORY_ORDER_RESERVE_RESPONSE, event.getOrderId().toString(), response);
    }

    private InventoryReserveResponseEvent buildReserveResponse(
            OrderInventoryReserveRequestEvent event,
            List<InventoryReserveResponseEvent.ReservedItem> reservedItems,
            boolean allReserved,
            String failureReason) {
        return InventoryReserveResponseEvent.builder()
                .orderId(event.getOrderId())
                .userId(event.getUserId())
                .status(allReserved ? STATUS_SUCCESS : STATUS_FAILED)
                .failureReason(failureReason)
                .reservedItems(reservedItems)
                .correlationId(event.getCorrelationId())
                .timestamp(System.currentTimeMillis())
                .build();
    }

    private InventoryReserveResponseEvent.ReservedItem buildReservedItem(
            OrderInventoryReserveRequestEvent.InventoryItem item, boolean reserved) {
        return InventoryReserveResponseEvent.ReservedItem.builder()
                .productId(item.getProductId())
                .quantity(item.getQuantity())
                .reserved(reserved)
                .build();
    }
}
