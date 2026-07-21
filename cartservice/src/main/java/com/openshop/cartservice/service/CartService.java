package com.openshop.cartservice.service;

import com.openshop.cartservice.client.InventoryClient;
import com.openshop.cartservice.client.ProductClient;
import com.openshop.cartservice.dto.ProductResponse;
import com.openshop.cartservice.exception.UnauthorizedException;
import com.openshop.cartservice.model.Cart;
import com.openshop.cartservice.model.CartItem;
import com.openshop.cartservice.repository.CartRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class CartService {

    private static final String PRODUCT_STATUS_ACTIVE = "ACTIVE";
    private static final String SERVICE_NAME = "cart-service";

    private final ProductClient productClient;
    private final CartRepository cartRepository;
    private final InventoryClient inventoryClient;

    @Transactional
    public Cart getCartByUserId(Long userId) {
        return cartRepository.findByUserId(userId)
                .orElseGet(() -> cartRepository.save(Cart.builder().userId(userId).build()));
    }

    @Transactional
    public Cart addItem(Long userId, CartItem item) {
        validatePositiveQuantity(item.getQuantity(), "Quantity must be greater than zero");

        ProductResponse product = productClient.getProductById(item.getProductId(), userId, SERVICE_NAME);
        validateProductIsActive(product);

        int availableStock = inventoryClient.getInventoryByProductId(item.getProductId()).getQuantity();
        Cart cart = getCartByUserId(userId);

        CartItem existingItem = findExistingCartItem(cart, item.getProductId());
        if (existingItem != null) {
            int newQuantity = existingItem.getQuantity() + item.getQuantity();
            validateRequestedQuantityDoesNotExceedStock(newQuantity, availableStock);
            existingItem.setQuantity(newQuantity);
        } else {
            validateRequestedQuantityDoesNotExceedStock(item.getQuantity(), availableStock);
            item.setPrice(product.getPrice());
            item.setCart(cart);
            cart.getItems().add(item);
        }

        return cartRepository.save(cart);
    }

    @Transactional
    public Cart removeItem(Long userId, CartItem item) {
        validatePositiveQuantity(item.getQuantity(), "Quantity to remove must be greater than zero");

        Cart cart = getCartByUserId(userId);
        CartItem cartItem = findExistingCartItem(cart, item.getProductId());

        if (cartItem == null) {
            throw new UnauthorizedException("Cart item does not belong to your cart or does not exist");
        }
        if (item.getQuantity() > cartItem.getQuantity()) {
            throw new IllegalArgumentException("Quantity to remove exceeds current quantity in cart");
        }

        if (cartItem.getQuantity() > item.getQuantity()) {
            cartItem.setQuantity(cartItem.getQuantity() - item.getQuantity());
        } else {
            cart.getItems().remove(cartItem);
        }

        return cartRepository.save(cart);
    }

    @Transactional
    public void clearCart(Long userId) {
        Cart cart = getCartByUserId(userId);
        cart.getItems().clear();
        cartRepository.save(cart);
    }

    private void validateProductIsActive(ProductResponse product) {
        if (product == null || !PRODUCT_STATUS_ACTIVE.equals(product.getStatus())) {
            throw new IllegalArgumentException("Product not available or does not exist");
        }
    }

    private void validatePositiveQuantity(int quantity, String errorMessage) {
        if (quantity <= 0) {
            throw new IllegalArgumentException(errorMessage);
        }
    }

    private void validateRequestedQuantityDoesNotExceedStock(int requestedQuantity, int availableStock) {
        if (requestedQuantity > availableStock) {
            throw new IllegalArgumentException("Requested quantity exceeds available stock");
        }
    }

    private CartItem findExistingCartItem(Cart cart, java.util.UUID productId) {
        return cart.getItems().stream()
                .filter(i -> i.getProductId().equals(productId))
                .findFirst()
                .orElse(null);
    }
}
