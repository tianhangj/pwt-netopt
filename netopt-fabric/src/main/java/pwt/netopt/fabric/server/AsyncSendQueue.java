package pwt.netopt.fabric.server;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import net.minecraft.network.Connection;
import net.minecraft.network.HandlerNames;
import net.minecraft.network.ProtocolInfo;
import net.minecraft.network.chat.Component;
import net.minecraft.network.protocol.Packet;
import net.minecraft.network.protocol.game.ClientboundBundleDelimiterPacket;
import net.minecraft.network.protocol.game.ClientboundBundlePacket;
import org.jctools.queues.MpscUnboundedArrayQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pwt.netopt.core.protocol.NetOptSignal;
import pwt.netopt.fabric.config.NetOptFabricConfig;
import pwt.netopt.fabric.network.ConnectionDuck;

import java.nio.channels.ClosedChannelException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Per-Connection 无锁 MPSC 异步发包队列（仅在稳定 PLAY 阶段接管，确保单一保序入口）。
 * <ul>
 *   <li>主线程仅执行无锁 {@code queue.offer(entry)} + 可变包预编码快照，<b>绝不逐包调用 {@code eventLoop.execute()}</b>；</li>
 *   <li>所有包（含区块等 A 类对象包）均计入 {@code pendingBytes}，并结合 {@code channel.isWritable()} 限制慢连接单轮排空工作量；</li>
 *   <li>主线程预编码失败时明确报错并通知 listener，严禁将可变对象泄漏给异步 EventLoop 线程；</li>
 *   <li>所有 {@code packet.isTerminal()} 与协议屏障走原版 {@code PacketEncoder}，并在协议切换前保证完整排空。</li>
 * </ul>
 */
public final class AsyncSendQueue {
    private static final Logger LOGGER = LoggerFactory.getLogger(AsyncSendQueue.class);
    private static final int MAX_DRAIN_PACKETS_PER_TURN = 8192;
    private static final long MAX_DRAIN_BYTES_PER_TURN = 4L * 1024 * 1024;
    private static final long WRITABILITY_RETRY_MS = 10L;

    private final Connection connection;
    private final ConnectionDuck duck;
    private final NetOptFabricConfig config;
    private final MpscUnboundedArrayQueue<QueuedEntry> queue = new MpscUnboundedArrayQueue<>(1024);
    private final AtomicBoolean flushSignaled = new AtomicBoolean(false);
    private final AtomicBoolean writabilityRetryScheduled = new AtomicBoolean(false);
    private final AtomicInteger queuedCount = new AtomicInteger(0);
    private final AtomicLong pendingBytes = new AtomicLong(0);
    private final AtomicLong droppedPackets = new AtomicLong(0);
    private final AtomicLong lastWarnMs = new AtomicLong(0);
    private final AtomicLong lastPreEncodeErrMs = new AtomicLong(0);
    private volatile boolean draining;
    private volatile boolean closed;
    // 仅由所属 Channel 的 EventLoop 线程修改，跨多轮 drain 保持 Bundle 原子边界
    private volatile boolean inBundle;
    private boolean hasUnflushedBundleWrites;

    public AsyncSendQueue(Connection connection, ConnectionDuck duck, NetOptFabricConfig config) {
        this.connection = connection;
        this.duck = duck;
        this.config = config;
    }

    /**
     * 从主线程（或任意生产者线程）无阻塞入队。
     *
     * @return 若已成功接管发包（异步、同步直发或背压/报错拦截）返回 {@code true}；返回 {@code false} 表示应回退至原版发送逻辑。
     */
    public boolean enqueue(Packet<?> packet, ChannelFutureListener listener, boolean flushRequested) {
        Channel channel = duck.netopt$getChannel();
        if (closed || channel == null || !channel.isActive()) {
            return false;
        }

        // 若已在 EventLoop 线程、当前未处于 Drain 回调重入、不在 Bundle 中途且队列为空，直接同步发送避免多余入队
        if (channel.eventLoop().inEventLoop() && !draining && !inBundle && queue.isEmpty()) {
            duck.netopt$directDoSendPacket(packet, listener, flushRequested);
            return true;
        }

        int depth = queuedCount.get();
        long queuedBytes = pendingBytes.get();
        boolean writable = channel.isWritable();
        boolean isP0 = PacketClassifier.isPriorityP0(packet);

        // 仅在接近软/硬上限或通道不可写时才查询 Netty 出站缓冲字节，避免健康连接热路径额外开销
        if (!isP0 && (!writable || depth >= config.queueSoftLimit() || queuedBytes >= config.queueMaxPendingBytes())) {
            long nettyPendingBytes = estimateNettyOutboundBytes(channel);
            long totalPendingBytes = queuedBytes + nettyPendingBytes;
            long hardBytesLimit = Math.max(config.queueMaxPendingBytes() * 4L, 16L * 1024 * 1024);

            // 慢连接硬上限保护：断开异常卡死连接保护全服 Direct Memory
            if (depth >= config.queueHardLimit() || totalPendingBytes >= hardBytesLimit) {
                closed = true;
                LOGGER.warn("[pwt-netopt] 连接 {} 异步发包队列达到硬上限 (depth={}, queuedBytes={}, nettyPending={})，主动断开以保护服务端内存。",
                        channel.remoteAddress(), depth, queuedBytes, nettyPendingBytes);
                if (listener != null) {
                    notifyFailureOnEventLoop(channel, listener,
                            new CancellationException("Network send queue overflow (slow connection)"));
                }
                channel.eventLoop().execute(() -> {
                    discardRemaining();
                    connection.disconnect(Component.literal("Network send queue overflow (slow connection)"));
                });
                return true;
            }

            // 慢连接软上限背压保护：结合待编码字节与 Netty 可写状态，仅丢弃该慢连接的可恢复低优装饰性包
            if (PacketClassifier.isLowPriorityDroppable(packet)) {
                long dropped = droppedPackets.incrementAndGet();
                long now = System.currentTimeMillis();
                long prev = lastWarnMs.get();
                if (now - prev > 5000L && lastWarnMs.compareAndSet(prev, now)) {
                    LOGGER.warn("[pwt-netopt] 连接 {} 触发慢连接背压 (depth={}, queuedBytes={}, nettyPending={}, writable={}, totalDropped={})",
                            channel.remoteAddress(), depth, queuedBytes, nettyPendingBytes, writable, dropped);
                }
                if (listener != null) {
                    notifyFailureOnEventLoop(channel, listener,
                            new CancellationException("Low-priority packet dropped due to slow-connection backpressure"));
                }
                return true;
            }
        }

        PacketClassifier.SendClass sendClass = PacketClassifier.classify(packet, config);
        if (sendClass == PacketClassifier.SendClass.CLASS_B_PREENCODE) {
            ProtocolInfo<?> proto = duck.netopt$getOutboundProtocol();
            PacketClassifier.PreEncodeResult result = PacketClassifier.preEncodeOnMainThreadDetailed(channel, proto, packet);
            if (result.isSuccess()) {
                ByteBuf preEncoded = result.encoded();
                int len = preEncoded.readableBytes();
                pendingBytes.addAndGet(len);
                queuedCount.incrementAndGet();
                queue.offer(new QueuedEntry(null, preEncoded, len, listener, flushRequested, isP0, false));
                maybeSignalFlush(channel, isP0 || flushRequested);
                return true;
            }
            // 严禁把预编码失败的可变对象投递到异步线程：记录错误并通知 listener
            Throwable err = result.error();
            long now = System.currentTimeMillis();
            long prevErr = lastPreEncodeErrMs.get();
            if (now - prevErr > 5000L && lastPreEncodeErrMs.compareAndSet(prevErr, now)) {
                LOGGER.error("[pwt-netopt] 主线程预编码包 {} 失败，已拒绝投递可变对象至异步线程。",
                        packet.getClass().getName(), err);
            }
            if (listener != null) {
                Throwable cause = err != null ? err : new IllegalStateException("Main-thread pre-encode failed for " + packet.getClass().getName());
                notifyFailureOnEventLoop(channel, listener, cause);
            }
            return true;
        }

        boolean barrier = sendClass == PacketClassifier.SendClass.CLASS_D_BARRIER;
        int estimatedBytes = PacketClassifier.estimatePacketBytes(packet);
        pendingBytes.addAndGet(estimatedBytes);
        queuedCount.incrementAndGet();
        queue.offer(new QueuedEntry(packet, null, estimatedBytes, listener, flushRequested, isP0 || barrier, barrier));
        maybeSignalFlush(channel, isP0 || barrier || flushRequested);
        return true;
    }

    /**
     * 在 {@code Connection.setupOutboundProtocol} 头部调用：确保所有已入队的旧阶段包（含终止包）
     * 在 Netty EventLoop 执行 {@code OutboundConfigurationTask} 之前完整排空，防止协议状态错位。
     */
    public void drainBeforeProtocolSwitch(Channel channel) {
        if (closed || channel == null || !channel.isActive()) {
            return;
        }
        if (queue.isEmpty() && !draining && !inBundle) {
            return;
        }
        if (channel.eventLoop().inEventLoop()) {
            drainAndFlush(true);
            return;
        }
        try {
            channel.eventLoop().submit(() -> drainAndFlush(true)).syncUninterruptibly();
        } catch (Throwable t) {
            LOGGER.debug("[pwt-netopt] 协议切换前排空队列异常（连接可能已关闭）: {}", t.toString());
        }
    }

    /**
     * 在服务端 Tick 结束或 {@code Connection.flushChannel()} 时调用。
     */
    public void signalTickFlush() {
        if (closed || queue.isEmpty()) {
            return;
        }
        Channel channel = duck.netopt$getChannel();
        if (channel == null || !channel.isActive()) {
            close();
            return;
        }
        signalFlush(channel);
    }

    public boolean isEmpty() {
        return queue.isEmpty();
    }

    private void maybeSignalFlush(Channel channel, boolean urgent) {
        if (urgent || queuedCount.get() >= config.queueFlushThreshold()) {
            signalFlush(channel);
        }
    }

    private void signalFlush(Channel channel) {
        if (flushSignaled.compareAndSet(false, true)) {
            channel.eventLoop().execute(() -> drainAndFlush(false));
        }
    }

    /**
     * 仅在连接所属 Netty EventLoop 线程中执行。
     */
    private void drainAndFlush(boolean fullDrainForProtocolSwitch) {
        Channel channel = duck.netopt$getChannel();
        boolean needFlush = hasUnflushedBundleWrites;
        boolean pausedByBackpressure = false;
        int drainedPackets = 0;
        long drainedBytes = 0;
        draining = true;
        try {
            if (closed || channel == null || !channel.isActive()) {
                discardRemaining();
                return;
            }
            ChannelHandlerContext encoderCtx = channel.pipeline().context(HandlerNames.ENCODER);
            boolean netoptActive = duck.netopt$isNetOptActive();

            QueuedEntry entry;
            while ((entry = queue.poll()) != null) {
                queuedCount.decrementAndGet();
                pendingBytes.addAndGet(-entry.estimatedBytes);
                drainedPackets++;
                drainedBytes += entry.estimatedBytes;

                if (entry.preEncoded != null) {
                    writePreEncoded(channel, encoderCtx, entry.preEncoded, entry.listener);
                    needFlush = true;
                } else if (entry.packet != null) {
                    if (entry.packet instanceof ClientboundBundleDelimiterPacket) {
                        boolean starting = !inBundle;
                        inBundle = starting;
                        if (starting) {
                            if (netoptActive) {
                                channel.write(NetOptSignal.BUNDLE_START);
                            }
                            duck.netopt$directDoSendPacket(entry.packet, entry.listener, false);
                        } else {
                            duck.netopt$directDoSendPacket(entry.packet, entry.listener, false);
                            if (netoptActive) {
                                channel.write(NetOptSignal.BUNDLE_END);
                            }
                        }
                    } else if (entry.packet instanceof ClientboundBundlePacket) {
                        if (netoptActive) {
                            channel.write(NetOptSignal.BUNDLE_START);
                            duck.netopt$directDoSendPacket(entry.packet, entry.listener, false);
                            channel.write(NetOptSignal.BUNDLE_END);
                        } else {
                            duck.netopt$directDoSendPacket(entry.packet, entry.listener, false);
                        }
                    } else {
                        duck.netopt$directDoSendPacket(entry.packet, entry.listener, false);
                    }
                    needFlush = true;
                }

                // 协议屏障或 P0 包（且非 Bundle 中途）：立即执行一次 flush，确保不越序与零等待
                if ((entry.barrier || entry.priority) && !inBundle && needFlush) {
                    if (netoptActive) {
                        channel.write(NetOptSignal.FLUSH_PRIORITY);
                    }
                    channel.flush();
                    needFlush = false;
                    hasUnflushedBundleWrites = false;
                    // 若刚写出终止包，encoderCtx 可能已被 ProtocolSwapHandler 替换为 outbound_config
                    encoderCtx = channel.pipeline().context(HandlerNames.ENCODER);
                }

                // 非协议切换场景且非 Bundle 中途：结合 channel.isWritable() 与单轮预算避免慢连接饿死同 EventLoop 其他玩家
                if (!fullDrainForProtocolSwitch && !inBundle) {
                    if (!channel.isWritable()) {
                        pausedByBackpressure = true;
                        break;
                    }
                    if (drainedPackets >= MAX_DRAIN_PACKETS_PER_TURN || drainedBytes >= MAX_DRAIN_BYTES_PER_TURN) {
                        break;
                    }
                }
            }

            if (fullDrainForProtocolSwitch) {
                inBundle = false;
            }

            if (needFlush && !inBundle) {
                if (netoptActive) {
                    channel.write(NetOptSignal.FLUSH_NOW);
                }
                channel.flush();
                hasUnflushedBundleWrites = false;
            } else if (needFlush && inBundle) {
                hasUnflushedBundleWrites = true;
            }
        } finally {
            draining = false;
            flushSignaled.set(false);
            if (!closed && !queue.isEmpty() && channel != null && channel.isActive()) {
                if (pausedByBackpressure && !channel.isWritable()) {
                    scheduleWritabilityRetry(channel);
                } else {
                    signalFlush(channel);
                }
            }
        }
    }

    private void scheduleWritabilityRetry(Channel channel) {
        if (writabilityRetryScheduled.compareAndSet(false, true)) {
            channel.eventLoop().schedule(() -> {
                writabilityRetryScheduled.set(false);
                if (!closed && !queue.isEmpty() && channel.isActive()) {
                    signalFlush(channel);
                }
            }, WRITABILITY_RETRY_MS, TimeUnit.MILLISECONDS);
        }
    }

    private static long estimateNettyOutboundBytes(Channel channel) {
        try {
            var unsafe = channel.unsafe();
            if (unsafe != null) {
                var outbound = unsafe.outboundBuffer();
                if (outbound != null) {
                    return Math.max(0L, outbound.totalPendingWriteBytes());
                }
            }
        } catch (Throwable ignored) {
        }
        return 0L;
    }

    private static void writePreEncoded(Channel channel,
                                        ChannelHandlerContext encoderCtx,
                                        ByteBuf preEncoded,
                                        ChannelFutureListener listener) {
        if (encoderCtx != null && !encoderCtx.isRemoved()) {
            // 绕过 PacketEncoder 直接向其下游（compression/prepender/netopt-encoder）写出已编码字节
            if (listener != null) {
                encoderCtx.write(preEncoded).addListener(listener);
            } else {
                encoderCtx.write(preEncoded, encoderCtx.voidPromise());
            }
        } else {
            if (listener != null) {
                channel.write(preEncoded).addListener(listener);
            } else {
                channel.write(preEncoded, channel.voidPromise());
            }
        }
    }

    public void close() {
        closed = true;
        inBundle = false;
        hasUnflushedBundleWrites = false;
        discardRemaining();
    }

    private void discardRemaining() {
        inBundle = false;
        hasUnflushedBundleWrites = false;
        Channel channel = duck.netopt$getChannel();
        QueuedEntry entry;
        while ((entry = queue.poll()) != null) {
            queuedCount.decrementAndGet();
            pendingBytes.addAndGet(-entry.estimatedBytes);
            if (entry.preEncoded != null) {
                entry.preEncoded.release();
            }
            if (entry.listener != null && channel != null) {
                notifyFailureOnEventLoop(channel, entry.listener, new ClosedChannelException());
            }
        }
    }

    private static void notifyFailureOnEventLoop(Channel channel, ChannelFutureListener listener, Throwable cause) {
        if (listener == null || channel == null) {
            return;
        }
        Runnable task = () -> {
            try {
                listener.operationComplete(channel.newFailedFuture(cause));
            } catch (Exception ignored) {
            }
        };
        if (channel.eventLoop().inEventLoop()) {
            task.run();
        } else {
            try {
                channel.eventLoop().execute(task);
            } catch (Throwable ignored) {
                task.run();
            }
        }
    }

    public boolean isInBundle() {
        return inBundle;
    }

    public int queuedDepth() {
        return queuedCount.get();
    }

    public long pendingBytes() {
        return Math.max(0L, pendingBytes.get());
    }

    public long droppedCount() {
        return droppedPackets.get();
    }

    private record QueuedEntry(
            Packet<?> packet,
            ByteBuf preEncoded,
            int estimatedBytes,
            ChannelFutureListener listener,
            boolean flushRequested,
            boolean priority,
            boolean barrier
    ) {}
}
