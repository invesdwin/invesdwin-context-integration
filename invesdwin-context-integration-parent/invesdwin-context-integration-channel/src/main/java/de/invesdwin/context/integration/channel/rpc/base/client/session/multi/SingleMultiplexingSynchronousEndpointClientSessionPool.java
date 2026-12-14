package de.invesdwin.context.integration.channel.rpc.base.client.session.multi;

import java.util.concurrent.Future;

import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import de.invesdwin.context.integration.channel.rpc.base.client.session.ISynchronousEndpointClientSession;
import de.invesdwin.context.integration.channel.rpc.base.endpoint.session.ISynchronousEndpointSession;
import de.invesdwin.context.integration.channel.rpc.base.endpoint.session.ISynchronousEndpointSessionFactory;
import de.invesdwin.context.log.Log;
import de.invesdwin.util.concurrent.WrappedScheduledExecutorService;
import de.invesdwin.util.concurrent.pool.ICloseableObjectPool;
import de.invesdwin.util.concurrent.pool.IObjectPool;
import de.invesdwin.util.concurrent.pool.timeout.ATimeoutObjectPool;
import de.invesdwin.util.time.duration.Duration;

/**
 * This uses a given session for multiple requests simultaneously, no additional sessions are opened. That way there is
 * only one unique session on the server which utilizes to bandwidth of this connection as much as possible. Especially
 * useful for stateful servers like streaming with topic subscriptions per session.
 */
@ThreadSafe
public class SingleMultiplexingSynchronousEndpointClientSessionPool
        implements ICloseableObjectPool<ISynchronousEndpointClientSession> {

    private static final IObjectPool<WrappedScheduledExecutorService> SCHEDULED_EXECUTOR_POOL = ATimeoutObjectPool.SCHEDULED_EXECUTOR_POOL;

    private static final Log LOG = new Log(SingleMultiplexingSynchronousEndpointClientSessionPool.class);

    private final ISynchronousEndpointSessionFactory endpointSessionFactory;
    private volatile boolean closed;
    private MultiplexingSynchronousEndpointClientSession singleSession;
    @GuardedBy("this")
    private volatile Future<?> scheduledFuture;
    @GuardedBy("this")
    private volatile WrappedScheduledExecutorService scheduledExecutor;

    public SingleMultiplexingSynchronousEndpointClientSessionPool(
            final ISynchronousEndpointSessionFactory endpointSessionFactory) {
        this.endpointSessionFactory = endpointSessionFactory;
    }

    public boolean isActive() {
        return scheduledFuture != null;
    }

    public boolean isClosed() {
        return closed;
    }

    @Override
    public void clear() {
        synchronized (this) {
            final Future<?> scheduledFutureCopy = scheduledFuture;
            if (scheduledFutureCopy != null) {
                scheduledFutureCopy.cancel(true);
                scheduledFuture = null;
            }
            final WrappedScheduledExecutorService scheduledExecutorCopy = scheduledExecutor;
            if (scheduledExecutorCopy != null) {
                SCHEDULED_EXECUTOR_POOL.returnObject(scheduledExecutorCopy);
                scheduledExecutor = null;
            }
            final MultiplexingSynchronousEndpointClientSession singleSessionCopy = singleSession;
            if (singleSessionCopy != null) {
                singleSessionCopy.close();
                singleSession = null;
            }
        }
    }

    @Override
    public ISynchronousEndpointClientSession borrowObject() {
        if (closed) {
            throw new IllegalStateException("closed");
        }
        if (singleSession == null) {
            synchronized (this) {
                if (closed) {
                    throw new IllegalStateException("closed");
                }
                if (singleSession == null) {
                    final ISynchronousEndpointSession endpointSession = endpointSessionFactory.newSession();
                    singleSession = new MultiplexingSynchronousEndpointClientSession(endpointSession);
                    final Duration heartbeatInterval = endpointSession.getHeartbeatInterval();
                    if (scheduledFuture == null) {
                        this.scheduledExecutor = SCHEDULED_EXECUTOR_POOL.borrowObject();
                        scheduledFuture = scheduledExecutor.scheduleAtFixedRate(new CheckHeartbeatRunnable(),
                                heartbeatInterval.longValue(), heartbeatInterval.longValue(),
                                heartbeatInterval.getTimeUnit().timeUnitValue());
                    }
                }
            }
        }
        return singleSession;
    }

    @Override
    public void invalidateObject(final ISynchronousEndpointClientSession element) {
        final MultiplexingSynchronousEndpointClientSession cElement = (MultiplexingSynchronousEndpointClientSession) element;
        if (cElement.isClosed()) {
            cElement.close();
            synchronized (this) {
                if (cElement == singleSession) {
                    singleSession = null;
                }
            }
        }
    }

    @Override
    public void returnObject(final ISynchronousEndpointClientSession element) {
        //noop
    }

    @Override
    public void close() {
        if (!closed) {
            synchronized (this) {
                closed = true;
                clear();
                endpointSessionFactory.close();
            }
        }
    }

    @Override
    public int size() {
        if (singleSession == null) {
            return 0;
        } else {
            return 1;
        }
    }

    private final class CheckHeartbeatRunnable implements Runnable {
        @Override
        public void run() {
            try {
                checkSingleSessionHeartbeat();
            } catch (final Throwable t) {
                //Fixed-rate task: a repeating task that throws is cancelled for good, and this one is the only thing
                //that retires a dead session - so a failing clear() would leave the pool holding a broken session
                //forever, with no log line and no future reader.
                LOG.error("Heartbeat check of the single multiplexed session failed; the schedule continues", t);
            }
        }

        private void checkSingleSessionHeartbeat() {
            final MultiplexingSynchronousEndpointClientSession singleSessionCopy = singleSession;
            if (singleSessionCopy != null && singleSessionCopy.isHeartbeatTimeout()) {
                clear();
            }
        }
    }

}
