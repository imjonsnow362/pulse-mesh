package io.pulsestream.producer.web;

import io.pulsestream.producer.service.ClientLimits;
import io.pulsestream.producer.service.OrderService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class OrderController {

    private final OrderService orders;
    private final ClientLimits limits;

    public OrderController(OrderService orders, ClientLimits limits) {
        this.orders = orders;
        this.limits = limits;
    }

    public record OrderRequest(
            @NotBlank @Size(max = 100) String customerId,
            @NotNull @DecimalMin("0.01") @DecimalMax("1000000") BigDecimal amount,
            @NotNull @Pattern(regexp = "[A-Z]{3}") String currency) {
    }

    @PostMapping("/api/orders")
    ResponseEntity<OrderService.Placed> place(
            @Valid @RequestBody OrderRequest body,
            @RequestHeader(name = "Idempotency-Key", required = false) @Size(max = 100) String idempotencyKey,
            HttpServletRequest request) {
        limits.checkOrder(request.getRemoteAddr());
        OrderService.Placed placed = orders.place(body.customerId(), body.amount(), body.currency(), idempotencyKey);
        return ResponseEntity.status(placed.duplicate() ? HttpStatus.OK : HttpStatus.ACCEPTED).body(placed);
    }
}
