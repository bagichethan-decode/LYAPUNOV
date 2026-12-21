package com.lyapunov.evidence;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PublishWindowEvidenceCliTest {

    @Test
    void helpDoesNotRequireInfrastructure() {
        assertEquals(
            0,
            new PublishWindowEvidenceCli().run(new String[]{"--help"})
        );
    }

    @Test
    void invalidInvocationFailsFast() {
        PublishWindowEvidenceCli cli = new PublishWindowEvidenceCli();

        assertEquals(2, cli.run(new String[]{"unexpected"}));
        assertEquals(2, cli.run(new String[]{"--timeout-seconds"}));
        assertEquals(2, cli.run(new String[]{"--lease-seconds=0"}));
    }

    @Test
    void committedOffsetAtLogEndCountsAsBothCopiesCommitted() {
        TopicPartition partition = new TopicPartition("publish-window", 0);

        assertTrue(PublishWindowEvidenceCli.committedAtOrBeyond(
            Map.of(partition, new OffsetAndMetadata(2)), partition, 2
        ));
        assertTrue(PublishWindowEvidenceCli.committedAtOrBeyond(
            Map.of(partition, new OffsetAndMetadata(3)), partition, 2
        ));
    }

    @Test
    void uncommittedOrEarlierOffsetDoesNotCountAsBothCopiesCommitted() {
        TopicPartition partition = new TopicPartition("publish-window", 0);

        assertFalse(PublishWindowEvidenceCli.committedAtOrBeyond(
            Map.of(), partition, 2
        ));
        assertFalse(PublishWindowEvidenceCli.committedAtOrBeyond(
            Map.of(partition, new OffsetAndMetadata(1)), partition, 2
        ));
    }
}
