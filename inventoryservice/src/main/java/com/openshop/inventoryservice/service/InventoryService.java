package com.openshop.inventoryservice.service;

import com.openshop.inventoryservice.client.ProductClient;
import com.openshop.inventoryservice.dto.InventoryRequest;
import com.openshop.inventoryservice.dto.ProductResponse;
import com.openshop.inventoryservice.model.Inventory;
import com.openshop.inventoryservice.repository.InventoryRepository;
import jakarta.transaction.Transactional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class InventoryService {

    private static final String ROLE_SELLER = "SELLER";
    private static final String PRODUCT_STATUS_ACTIVE = "ACTIVE";
    private static final String SERVICE_NAME = "inventory-service";

    private final InventoryRepository inventoryRepository;
    private final ProductClient productClient;

    public Optional<Inventory> getByProductId(UUID productId) {
        return inventoryRepository.findByProductId(productId);
    }

    public Inventory createInventory(InventoryRequest req, boolean skipProductValidation, Long userId) {
        if (!skipProductValidation) {
            validateProductIsActive(req.getProductId(), userId);
        }

        Inventory inventory = Inventory.builder()
                .productId(req.getProductId())
                .quantity(req.getQuantity())
                .build();

        return inventoryRepository.save(inventory);
    }

    @Transactional
    public Inventory addStock(InventoryRequest req, Long userId, String role) {
        ProductResponse product = productClient.getProductById(req.getProductId(), userId, SERVICE_NAME);

        if (product == null) {
            throw new IllegalArgumentException("Cannot add stock: Product does not exist with id " + req.getProductId());
        }

        if (ROLE_SELLER.equalsIgnoreCase(role) && userId != null && !userId.equals(product.getSellerId())) {
            throw new IllegalArgumentException("Unauthorized: You can only modify inventory for your own products");
        }

        Inventory inventory = inventoryRepository.findByProductId(req.getProductId())
                .orElseGet(() -> Inventory.builder().productId(req.getProductId()).quantity(0).build());

        inventory.setQuantity(inventory.getQuantity() + req.getQuantity());
        return inventoryRepository.save(inventory);
    }

    @Transactional
    public Inventory reduceStock(InventoryRequest req) {
        Inventory inventory = findInventoryOrThrow(req.getProductId());

        if (inventory.getQuantity() < req.getQuantity()) {
            throw new IllegalArgumentException("Insufficient stock for product: " + req.getProductId());
        }

        inventory.setQuantity(inventory.getQuantity() - req.getQuantity());
        return inventoryRepository.save(inventory);
    }

    @Transactional
    public boolean reduceInventory(UUID productId, Integer quantity) {
        try {
            Inventory inventory = findInventoryOrThrow(productId);

            if (inventory.getQuantity() < quantity) {
                return false;
            }

            inventory.setQuantity(inventory.getQuantity() - quantity);
            inventoryRepository.save(inventory);
            return true;
        } catch (Exception e) {
            log.error("Error reducing inventory for productId: {}", productId, e);
            return false;
        }
    }

    @Transactional
    public void increaseInventory(String productId, Integer quantity) {
        UUID productUuid = UUID.fromString(productId);
        Inventory inventory = findInventoryOrThrow(productUuid);
        inventory.setQuantity(inventory.getQuantity() + quantity);
        inventoryRepository.save(inventory);
    }

    private Inventory findInventoryOrThrow(UUID productId) {
        return inventoryRepository.findByProductId(productId)
                .orElseThrow(() -> new IllegalArgumentException("Product not found in inventory: " + productId));
    }

    private void validateProductIsActive(UUID productId, Long userId) {
        ProductResponse product = productClient.getProductById(productId, userId, SERVICE_NAME);
        if (!PRODUCT_STATUS_ACTIVE.equals(product.getStatus())) {
            throw new IllegalArgumentException("Cannot create inventory: Product does not exist with id " + productId);
        }
    }
}
