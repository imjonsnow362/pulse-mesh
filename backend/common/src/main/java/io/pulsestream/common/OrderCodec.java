package io.pulsestream.common;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

/** JSON form of {@link OrderEvent}. Messages travel as strings so a malformed one can be published too. */
@Component
public class OrderCodec {

    private final ObjectMapper mapper;

    public OrderCodec(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public String encode(OrderEvent event) {
        try {
            return mapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialise order " + event.orderId(), e);
        }
    }

    public OrderEvent decode(String payload) {
        OrderEvent event;
        try {
            event = mapper.readValue(payload, OrderEvent.class);
        } catch (JsonProcessingException e) {
            throw new InvalidOrderException("Payload is not a valid order", e);
        }
        if (event == null || event.orderId() == null || event.amount() == null) {
            throw new InvalidOrderException("Order is missing orderId or amount");
        }
        return event;
    }
}
