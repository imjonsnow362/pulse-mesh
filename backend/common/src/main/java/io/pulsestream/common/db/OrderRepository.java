package io.pulsestream.common.db;

import io.pulsestream.common.OrderEvent;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class OrderRepository {

    private final JdbcClient jdbc;

    public OrderRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Returns false when the order is already stored; the primary key is the real duplicate guard. */
    public boolean insert(OrderEvent order, String status, int partition, Instant processedAt) {
        try {
            jdbc.sql("""
                            INSERT INTO orders (order_id, customer_id, amount, currency, status, partition_no,
                                                created_at, processed_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?)""")
                    .params(order.orderId(), order.customerId(), order.amount(), order.currency(), status, partition,
                            Timestamp.from(order.createdAt() == null ? processedAt : order.createdAt()),
                            Timestamp.from(processedAt))
                    .update();
            return true;
        } catch (DuplicateKeyException e) {
            return false;
        }
    }

    public Optional<String> statusOf(String orderId) {
        return jdbc.sql("SELECT status FROM orders WHERE order_id = ?").param(orderId)
                .query(String.class).optional();
    }

    public void deleteOlderThan(Instant cutoff) {
        jdbc.sql("DELETE FROM orders WHERE processed_at < ?").param(Timestamp.from(cutoff)).update();
    }
}
