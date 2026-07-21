package com.openshop.productservice.service;

import com.openshop.productservice.client.InventoryClient;
import com.openshop.productservice.exception.ProductNotFoundException;
import com.openshop.productservice.exception.UnauthorizedException;
import com.openshop.productservice.model.Product;
import com.openshop.productservice.model.ProductStatus;
import com.openshop.productservice.repository.ProductRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class ProductService {

    private static final String ROLE_SELLER = "SELLER";

    private final ProductRepository productRepository;
    private final InventoryClient inventoryClient;

    public Product addProduct(Product product) {
        Product saved = productRepository.save(product);

        try {
            inventoryClient.updateInventory(new InventoryClient.InventoryRequest(saved.getId(), 0), "product-service");
        } catch (Exception e) {
            log.error("Failed to create inventory record for product {}: {}", saved.getId(), e.getMessage(), e);
        }

        return saved;
    }

    public Product updateProduct(UUID id, Product updated, Long sellerId) {
        Product existing = productRepository.findById(id)
                .orElseThrow(() -> new ProductNotFoundException("Product not found with id: " + id));

        if (!existing.getSellerId().equals(sellerId)) {
            throw new UnauthorizedException("Unauthorized: you can only modify your own products");
        }

        existing.setPrice(updated.getPrice());
        existing.setDescription(updated.getDescription());
        existing.setCategory(updated.getCategory());
        existing.setImageUrl(updated.getImageUrl());
        existing.setStatus(updated.getStatus());

        return productRepository.save(existing);
    }

    public void deleteProduct(UUID id, Long sellerId) {
        Product product = productRepository.findById(id)
                .orElseThrow(() -> new ProductNotFoundException("Product not found with id: " + id));

        if (!product.getSellerId().equals(sellerId)) {
            throw new UnauthorizedException("Unauthorized delete attempt");
        }

        productRepository.delete(product);
    }

    public List<Product> getAllProducts(Long userId, String role) {
        if (ROLE_SELLER.equalsIgnoreCase(role) && userId != null) {
            return productRepository.findBySellerId(userId);
        }

        return productRepository.findAll().stream()
                .filter(p -> p.getStatus() == ProductStatus.ACTIVE)
                .collect(Collectors.toList());
    }

    public List<Product> getSellerProducts(Long sellerId) {
        return productRepository.findBySellerId(sellerId);
    }

    public Product getProductById(UUID id, Long userId, String role) {
        Product product = productRepository.findById(id)
                .orElseThrow(() -> new ProductNotFoundException("Product not found with id: " + id));

        if (ROLE_SELLER.equalsIgnoreCase(role) && userId != null) {
            if (!product.getSellerId().equals(userId)) {
                throw new UnauthorizedException("You can only view your own products");
            }
            return product;
        }

        if (product.getStatus() != ProductStatus.ACTIVE) {
            throw new ProductNotFoundException("Product not found with id: " + id);
        }

        return product;
    }
}
