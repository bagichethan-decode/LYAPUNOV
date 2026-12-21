package com.lyapunov.evidence;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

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
}
