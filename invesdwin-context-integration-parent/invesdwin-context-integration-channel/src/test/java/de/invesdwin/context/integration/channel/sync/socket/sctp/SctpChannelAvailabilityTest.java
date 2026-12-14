package de.invesdwin.context.integration.channel.sync.socket.sctp;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

/**
 * Reports the SCTP precondition of this box, the way the sibling channel modules report their native libraries:
 * where libsctp is present the four SCTP channel cells run, where it is not they skip with that reason and this
 * cell is the line that says which case the run was in.
 */
@NotThreadSafe
public class SctpChannelAvailabilityTest {

    @Test
    public void testSctpSocketOpenable() {
        SctpChannelAvailability.assumeSctpAvailable();
    }

}
