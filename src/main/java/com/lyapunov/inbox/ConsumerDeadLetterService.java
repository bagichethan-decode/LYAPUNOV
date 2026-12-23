package com.lyapunov.inbox;

import com.lyapunov.model.ConsumerDeadLetter;
import com.lyapunov.repository.ConsumerDeadLetterRepository;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** Operator actions for consumer dead letters: replay to Kafka or skip with an audit trail. */
public final class ConsumerDeadLetterService {

    public static final String EVENT_ID_HEADER = "lyapunov-event-id";
    public static final String EVENT_TYPE_HEADER = "lyapunov-event-type";

    public record ReplayOutcome(
        ConsumerDeadLetter deadLetter,
        long publishedOffset,
        boolean resolved
    ) {
    }

    private final ConsumerDeadLetterRepository repository;
    private final Producer<String, String> producer;

    /** The producer may be null for skip-only operation; replay requires it. */
    public ConsumerDeadLetterService(
        ConsumerDeadLetterRepository repository,
        Producer<String, String> producer
    ) {
        this.repository = Objects.requireNonNull(
            repository,
            "repository must not be null"
        );
        this.producer = producer;
    }

    /**
     * Republishes an OPEN dead letter to its original topic/partition with its
     * original headers, then marks it REPLAYED. Publishing happens before the
     * status transition so a failed publish leaves the row OPEN for retry.
     *
     * <p>Replay is at-least-once: the transactional inbox absorbs duplicates
     * for the same {@code (consumer_name, event_id)}.
     */
    public ReplayOutcome replay(
        long id,
        String operator,
        String reason
    ) throws Exception {

        ConsumerDeadLetter letter = requireOpen(id);

        if (producer == null) {
            throw new IllegalStateException(
                "Kafka producer is required to replay consumer dead letters"
            );
        }

        Map<String, String> headers = letter.recordHeaders();
        if (!headers.containsKey(EVENT_ID_HEADER)
            || !headers.containsKey(EVENT_TYPE_HEADER)
            || headers.get(EVENT_ID_HEADER).isBlank()
            || headers.get(EVENT_TYPE_HEADER).isBlank()) {

            throw new IllegalArgumentException(
                "Replay requires valid " + EVENT_ID_HEADER + " and "
                    + EVENT_TYPE_HEADER + " Kafka headers; "
                    + "use skip for permanently invalid records"
            );
        }

        ProducerRecord<String, String> record = new ProducerRecord<>(
            letter.topic(),
            letter.partitionId(),
            letter.recordKey(),
            letter.recordValue()
        );

        headers.forEach((name, value) -> record.headers().add(
            new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8))
        ));

        long publishedOffset = producer.send(record)
            .get(30, TimeUnit.SECONDS)
            .offset();

        boolean resolved = repository.resolve(
            id,
            ConsumerDeadLetter.Status.REPLAYED,
            operator,
            reason
        );

        return new ReplayOutcome(letter, publishedOffset, resolved);
    }

    /** Marks an OPEN dead letter SKIPPED without republishing to Kafka. */
    public ConsumerDeadLetter skip(
        long id,
        String operator,
        String reason
    ) throws Exception {

        requireOpen(id);

        if (!repository.resolve(id, ConsumerDeadLetter.Status.SKIPPED, operator, reason)) {
            throw new IllegalStateException(
                "Consumer dead letter " + id + " was resolved concurrently"
            );
        }

        return repository.findById(id).orElseThrow();
    }

    private ConsumerDeadLetter requireOpen(long id) throws Exception {
        return repository.findOpenById(id).orElseThrow(
            () -> new IllegalStateException(
                "No OPEN consumer dead letter with id=" + id
            )
        );
    }
}
