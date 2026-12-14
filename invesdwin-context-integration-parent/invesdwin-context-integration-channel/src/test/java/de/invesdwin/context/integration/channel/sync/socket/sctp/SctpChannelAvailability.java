package de.invesdwin.context.integration.channel.sync.socket.sctp;

import java.io.Closeable;

import javax.annotation.concurrent.ThreadSafe;

import org.junit.jupiter.api.Assumptions;

/**
 * The SCTP channel cells need a working SCTP stack. Our adapter reaches it reflectively through
 * {@code com.sun.nio.sctp} (that package is not on this build's compile path - see the comment in
 * {@link SctpSynchronousChannel}'s static block), and jdk.sctp opens every socket through libsctp.so.1, which is
 * not installed on every box. Where the library is missing the JVM answers UnsupportedOperationException from
 * {@code SctpNet.socket0()}; that is an environment fact rather than a code or fixture defect, so the cells skip
 * with this reason instead of erroring.
 */
@ThreadSafe
public final class SctpChannelAvailability {

    private SctpChannelAvailability() {}

    /**
     * Asks the production adapter's own resolved {@code open()} - the observable the cells actually die on. A JDK
     * without the sctp classes at all refuses in the adapter's static init, and answers false here too.
     */
    public static boolean isSctpAvailable() {
        try {
            final Object channel = SctpSynchronousChannel.SCTPCHANNEL_OPEN_METHOD.invoke(null);
            ((Closeable) channel).close();
            return true;
        } catch (final Throwable libsctpMissing) {
            return false;
        }
    }

    public static void assumeSctpAvailable() {
        Assumptions.assumeTrue(isSctpAvailable(),
                "no SCTP support on this box (jdk.sctp cannot open a socket without libsctp.so.1)"
                        + " - the SCTP channel cells are SKIPPED, not passed");
    }
}
