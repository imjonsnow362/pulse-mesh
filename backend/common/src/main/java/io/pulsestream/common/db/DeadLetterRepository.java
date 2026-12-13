package io.pulsestream.common.db;

import io.pulsestream.common.DeadLetter;
import java.sql.Timestamp;
import java.util.List;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class DeadLetterRepository {

    private final JdbcClient jdbc;

    public DeadLetterRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void save(DeadLetter letter) {
        jdbc.sql("""
                        INSERT INTO dead_letters (order_id, partition_no, reason, error, attempts, payload, failed_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?)""")
                .params(letter.orderId(), letter.partition(), truncate(letter.reason(), 200),
                        truncate(letter.error(), 1000), letter.attempts(), truncate(letter.payload(), 4000),
                        Timestamp.from(letter.failedAt()))
                .update();
    }

    /** Newest first. */
    public List<DeadLetter> latest(int limit) {
        return jdbc.sql("""
                        SELECT id, order_id, partition_no, reason, error, attempts, payload, failed_at
                        FROM dead_letters ORDER BY id DESC LIMIT ?""")
                .param(limit)
                .query((rs, row) -> new DeadLetter(rs.getLong("id"), rs.getString("order_id"),
                        rs.getInt("partition_no"), rs.getString("reason"), rs.getString("error"),
                        rs.getInt("attempts"), rs.getString("payload"), rs.getTimestamp("failed_at").toInstant()))
                .list();
    }

    public long count() {
        return jdbc.sql("SELECT COUNT(*) FROM dead_letters").query(Long.class).single();
    }

    public void keepNewest(int keep) {
        jdbc.sql("DELETE FROM dead_letters WHERE id <= (SELECT MAX(id) FROM dead_letters) - ?").param(keep).update();
    }

    private static String truncate(String value, int max) {
        return value == null || value.length() <= max ? value : value.substring(0, max);
    }
}
