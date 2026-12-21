package com.lyapunov.evidence;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ReliabilityEvidenceCliTest {

    @Test
    void helpDoesNotRequireInfrastructure() {
        assertEquals(0, new ReliabilityEvidenceCli().run(new String[]{"--help"}));
    }

    @Test
    void invalidInvocationFailsFast() {
        ReliabilityEvidenceCli cli = new ReliabilityEvidenceCli();

        assertEquals(2, cli.run(new String[]{"unexpected"}));
        assertEquals(2, cli.run(new String[]{"--events"}));
    }
}
