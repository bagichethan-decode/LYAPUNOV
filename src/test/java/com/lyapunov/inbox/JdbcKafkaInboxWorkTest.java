package com.lyapunov.inbox;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JdbcKafkaInboxWorkTest {

    @Test
    void poisonFlaggedPayloadsAreDetected() {
        assertTrue(JdbcKafkaInboxWork.isPoisonPayload("{\"orderId\":\"o-1\",\"poison\":true}"));
        assertTrue(JdbcKafkaInboxWork.isPoisonPayload("{ \"poison\" : true }"));
    }

    @Test
    void demoPoisonFlagParsing() {
        assertTrue(JdbcKafkaInboxWork.parseDemoPoisonFlag("true"));
        assertTrue(JdbcKafkaInboxWork.parseDemoPoisonFlag(" TRUE "));
        assertTrue(JdbcKafkaInboxWork.parseDemoPoisonFlag("1"));
        assertTrue(JdbcKafkaInboxWork.parseDemoPoisonFlag("yes"));
        assertFalse(JdbcKafkaInboxWork.parseDemoPoisonFlag("false"));
        assertFalse(JdbcKafkaInboxWork.parseDemoPoisonFlag("0"));
        assertFalse(JdbcKafkaInboxWork.parseDemoPoisonFlag(""));
        assertFalse(JdbcKafkaInboxWork.parseDemoPoisonFlag(null));
        assertFalse(JdbcKafkaInboxWork.parseDemoPoisonFlag("sometimes"));
        assertFalse(new JdbcKafkaInboxWork("consumer-x", false).demoPoisonEnabled());
        assertTrue(new JdbcKafkaInboxWork("consumer-x", true).demoPoisonEnabled());
    }

    @Test
    void ordinaryPayloadsAreNotPoison() {
        assertFalse(JdbcKafkaInboxWork.isPoisonPayload("{\"orderId\":\"o-1\",\"amount\":1250}"));
        assertFalse(JdbcKafkaInboxWork.isPoisonPayload("{\"orderId\":\"o-1\",\"poison\":false}"));
        assertFalse(JdbcKafkaInboxWork.isPoisonPayload("{\"orderId\":\"o-1\",\"poison\":\"true\"}"));
        assertFalse(JdbcKafkaInboxWork.isPoisonPayload("{}"));
        assertFalse(JdbcKafkaInboxWork.isPoisonPayload("[1,2,3]"));
        assertFalse(JdbcKafkaInboxWork.isPoisonPayload("not json"));
        assertFalse(JdbcKafkaInboxWork.isPoisonPayload(null));
        assertFalse(JdbcKafkaInboxWork.isPoisonPayload(""));
    }
}
