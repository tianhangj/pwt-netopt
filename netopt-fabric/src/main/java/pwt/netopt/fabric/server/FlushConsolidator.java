package pwt.netopt.fabric.server;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.util.ReferenceCountUtil;
import net.minecraft.network.HandlerNames;
import net.minecraft.network.protocol.Packet;
import net.minecraft.network.protocol.game.ClientboundBundleDelimiterPacket;
import net.minecraft.network.protocol.game.ClientboundBundlePacket;
import pwt.netopt.core.protocol.NetOptSignal;
import pwt.netopt.fabric.config.NetOptFabricConfig;
import pwt.netopt.fabric.network.ConnectionDuck;

import java.nio.channels.ClosedChannelException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.IntSupplier;

/**
 * Per-Connection 每 Tick Flush 合并控制器（{@code send-mode = "FLUSH_CONSOLIDATION"}）。
 * <ul>
 *   <li>严格保留原版 {@code Connection} 单一 EventLoop FIFO 写出路径，绝不绕过 {@code PacketEncoder}
 *       或破坏 {@code packet.isTerminal()} 协议切换，零乱序风险；</li>
 *   <li>普通非 P0 包抑制单包 {@code flush}（仅 {@code write}），在 Tick 末（{@code END_SERVER_TICK}）、
 *       P0 即时包、终止包、或未刷包数达到 {@code flush-consolidation-threshold} 时触发一次 {@code channel.flush()}；</li>
 *   <li>严格保护 {@link ClientboundBundleDelimiterPacket} / {@link ClientboundBundlePacket} 原子性：
 *       {@code inBundle == true} 期间禁止中途因阈值/P0/Tick 末触发 {@code flush}，直到 Bundle 结束再统一刷出。</li>
 * </ul>
 */
public final class FlushConsolidator {
    private static final Set<FlushConsolidator> DIRTY_CONSOLIDATORS = ConcurrentHashMap.newKeySet();

    private static final LongAdder GLOBAL_WRITTEN_PACKETS = new LongAdder();
    private static final LongAdder GLOBAL_FLUSHES = new LongAdder();
    private static final LongAdder GLOBAL_TICK_END_FLUSHES = new LongAdder();
    private static final LongAdder GLOBAL_THRESHOLD_FLUSHES = new LongAdder();
    private static final LongAdder GLOBAL_PRIORITY_FLUSHES = new LongAdder();

    private enum FlushReason {
        TICK_END,
        THRESHOLD,
        PRIORITY
    }

    /**
     * 轻量诊断统计快照。
     */
    public record FlushStats(
            long totalWrittenPackets,
            long totalFlushes,
            long tickEndFlushes,
            long thresholdFlushes,
            long priorityFlushes
    ) {
        public double averagePacketsPerFlush() {
            return totalFlushes == 0L ? 0.0 : (double) totalWrittenPackets / totalFlushes;
        }
    }

    private final ConnectionDuck duck;
    private final IntSupplier thresholdSupplier;
    private final AtomicBoolean dirty = new AtomicBoolean(false);
    private volatile boolean closed;

    // 以下状态仅在所属 Channel 的 EventLoop 线程中读写（零锁开销）
    private boolean inBundle;
    private boolean deferredFlush;
    private boolean deferredPriorityFlush;
    private int unflushedPackets;

    // 每连接诊断计数（写操作在 EventLoop，读操作容许最终一致）
    private volatile long writtenPackets;
    private volatile long flushes;
    private volatile long tickEndFlushes;
    private volatile long thresholdFlushes;
    private volatile long priorityFlushes;

    public FlushConsolidator(ConnectionDuck duck, NetOptFabricConfig config) {
        this(duck, config::flushConsolidationThreshold);
    }

    public FlushConsolidator(ConnectionDuck duck, int flushThreshold) {
        this(duck, () -> flushThreshold);
    }

    public FlushConsolidator(ConnectionDuck duck, IntSupplier thresholdSupplier) {
        this.duck = duck;
        this.thresholdSupplier = thresholdSupplier;
    }

    /**
     * 在稳定 PLAY 阶段以单一 EventLoop FIFO 路径提交原版 {@link Packet}，自动合并非 P0 包的 flush。
     */
    public boolean sendPacket(Channel channel, Packet<?> packet, ChannelFutureListener listener, boolean requestedFlush) {
        if (closed || channel == null || !channel.isActive()) {
            return false;
        }
        markDirty();
        if (channel.eventLoop().inEventLoop()) {
            doWritePacketOnEventLoop(channel, packet, listener, requestedFlush);
        } else {
            channel.eventLoop().execute(() -> doWritePacketOnEventLoop(channel, packet, listener, requestedFlush));
        }
        return true;
    }

    /**
     * 将广播缓存命中的预编码 {@link ByteBuf}（调用方转移其 1 个引用计数）按同一 EventLoop FIFO 顺序
     * 写出至 {@link HandlerNames#ENCODER} 下游，并严格遵守 Flush 合并、Bundle 原子性与可写状态。
     */
    public boolean sendPreEncoded(Channel channel, ByteBuf preEncoded, ChannelFutureListener listener) {
        if (closed || channel == null || !channel.isActive()) {
            ReferenceCountUtil.release(preEncoded);
            return false;
        }
        markDirty();
        Runnable task = () -> doWritePreEncodedOnEventLoop(channel, preEncoded, listener);
        if (channel.eventLoop().inEventLoop()) {
            task.run();
        } else {
            try {
                channel.eventLoop().execute(task);
            } catch (Throwable t) {
                ReferenceCountUtil.release(preEncoded);
                throw t;
            }
        }
        return true;
    }

    /**
     * 响应显式 {@code Connection.flushChannel()}：在不破坏 Bundle 原子性的前提下刷出待发包。
     */
    public void requestExplicitFlush(Channel channel) {
        if (closed || channel == null || !channel.isActive()) {
            return;
        }
        Runnable task = () -> doFlushOnEventLoop(channel, FlushReason.TICK_END);
        if (channel.eventLoop().inEventLoop()) {
            task.run();
        } else {
            channel.eventLoop().execute(task);
        }
    }

    /**
     * 在切出 PLAY 阶段（{@code setupOutboundProtocol} 头部）调用：
     * 清理脏标记，并确保在协议切换任务之前无任何残留待刷包或未闭合 Bundle 状态。
     */
    public void flushBeforeProtocolSwitch(Channel channel) {
        DIRTY_CONSOLIDATORS.remove(this);
        dirty.set(false);
        if (closed || channel == null || !channel.isActive()) {
            return;
        }
        Runnable task = () -> {
            inBundle = false;
            deferredFlush = false;
            deferredPriorityFlush = false;
            if (unflushedPackets > 0 && channel.isActive()) {
                if (duck.netopt$isNetOptActive()) {
                    channel.write(NetOptSignal.FLUSH_NOW, channel.voidPromise());
                }
                channel.flush();
                unflushedPackets = 0;
                recordFlush(FlushReason.PRIORITY);
            }
        };
        if (channel.eventLoop().inEventLoop()) {
            task.run();
        } else {
            channel.eventLoop().execute(task);
        }
    }

    /**
     * 供 {@code ServerTickEvents.END_SERVER_TICK} 调用：统一遍历本 Tick 有待刷出数据的活跃连接执行一次 flush。
     */
    public static void flushAllDirty() {
        if (DIRTY_CONSOLIDATORS.isEmpty()) {
            return;
        }
        var it = DIRTY_CONSOLIDATORS.iterator();
        while (it.hasNext()) {
            FlushConsolidator fc = it.next();
            it.remove();
            fc.dirty.set(false);
            fc.scheduleTickEndFlush();
        }
    }

    public void scheduleTickEndFlush() {
        if (closed) {
            return;
        }
        Channel channel = duck.netopt$getChannel();
        if (channel == null || !channel.isActive()) {
            close();
            return;
        }
        Runnable task = () -> doFlushOnEventLoop(channel, FlushReason.TICK_END);
        if (channel.eventLoop().inEventLoop()) {
            task.run();
        } else {
            channel.eventLoop().execute(task);
        }
    }

    public void close() {
        closed = true;
        DIRTY_CONSOLIDATORS.remove(this);
        dirty.set(false);
        Channel channel = duck.netopt$getChannel();
        if (channel != null && channel.eventLoop().inEventLoop()) {
            resetEventLoopState();
        } else if (channel != null && !channel.eventLoop().isShuttingDown()) {
            try {
                channel.eventLoop().execute(this::resetEventLoopState);
            } catch (Throwable ignored) {
            }
        }
    }

    private void resetEventLoopState() {
        inBundle = false;
        deferredFlush = false;
        deferredPriorityFlush = false;
        unflushedPackets = 0;
    }

    private void markDirty() {
        if (!closed && dirty.compareAndSet(false, true)) {
            DIRTY_CONSOLIDATORS.add(this);
        }
    }

    private void doWritePacketOnEventLoop(Channel channel,
                                          Packet<?> packet,
                                          ChannelFutureListener listener,
                                          boolean requestedFlush) {
        if (closed || !channel.isActive()) {
            resetEventLoopState();
            if (listener != null) {
                duck.netopt$directDoSendPacket(packet, listener, false);
            }
            return;
        }

        int threshold = Math.max(1, thresholdSupplier.getAsInt());
        boolean netoptActive = duck.netopt$isNetOptActive();

        // 1. 显式 Bundle 分隔包：追踪 inBundle 边界，确保 Bundle 绝不被中途拆散
        if (packet instanceof ClientboundBundleDelimiterPacket) {
            boolean starting = !inBundle;
            inBundle = starting;
            unflushedPackets++;
            recordPacketsWritten(1);

            if (starting) {
                deferredFlush = false;
                deferredPriorityFlush = false;
                if (netoptActive) {
                    channel.write(NetOptSignal.BUNDLE_START, channel.voidPromise());
                }
                duck.netopt$directDoSendPacket(packet, listener, false);
                markDirty();
                return;
            }

            // 闭合 Bundle 分隔包：若 Bundle 期间曾命中阈值/P0/Tick末，或当前达到阈值，则在此原子刷出
            boolean shouldFlush = deferredFlush || unflushedPackets >= threshold || !channel.isWritable();
            boolean wasPriority = deferredPriorityFlush;
            deferredFlush = false;
            deferredPriorityFlush = false;

            if (shouldFlush) {
                if (netoptActive) {
                    duck.netopt$directDoSendPacket(packet, listener, false);
                    channel.write(NetOptSignal.BUNDLE_END, channel.voidPromise());
                    channel.write(wasPriority ? NetOptSignal.FLUSH_PRIORITY : NetOptSignal.FLUSH_NOW, channel.voidPromise());
                    channel.flush();
                } else {
                    duck.netopt$directDoSendPacket(packet, listener, true);
                }
                unflushedPackets = 0;
                recordFlush(wasPriority ? FlushReason.PRIORITY : FlushReason.THRESHOLD);
            } else {
                duck.netopt$directDoSendPacket(packet, listener, false);
                if (netoptActive) {
                    channel.write(NetOptSignal.BUNDLE_END, channel.voidPromise());
                }
                markDirty();
            }
            return;
        }

        // 2. 复合 Bundle 包：PacketBundleUnpacker 会在单次 write 内原子展开 [Delimiter, sub..., Delimiter]
        if (packet instanceof ClientboundBundlePacket bundlePacket) {
            int subCount = 0;
            boolean containsPriority = false;
            for (Packet<?> sub : bundlePacket.subPackets()) {
                subCount++;
                if (PacketClassifier.isPriorityP0(sub)) {
                    containsPriority = true;
                }
            }
            int weight = Math.max(1, subCount);
            unflushedPackets += weight;
            recordPacketsWritten(weight);

            if (inBundle) {
                if (containsPriority) {
                    deferredFlush = true;
                    deferredPriorityFlush = true;
                } else if (unflushedPackets >= threshold || !channel.isWritable()) {
                    deferredFlush = true;
                }
                duck.netopt$directDoSendPacket(packet, listener, false);
                markDirty();
                return;
            }

            boolean hitPriority = containsPriority;
            boolean hitThreshold = !hitPriority && (unflushedPackets >= threshold || !channel.isWritable());
            boolean shouldFlush = hitPriority || hitThreshold;

            if (netoptActive) {
                channel.write(NetOptSignal.BUNDLE_START, channel.voidPromise());
                duck.netopt$directDoSendPacket(packet, listener, false);
                channel.write(NetOptSignal.BUNDLE_END, channel.voidPromise());
                if (shouldFlush) {
                    channel.write(hitPriority ? NetOptSignal.FLUSH_PRIORITY : NetOptSignal.FLUSH_NOW, channel.voidPromise());
                    channel.flush();
                }
            } else {
                duck.netopt$directDoSendPacket(packet, listener, shouldFlush);
            }

            if (shouldFlush) {
                unflushedPackets = 0;
                recordFlush(hitPriority ? FlushReason.PRIORITY : FlushReason.THRESHOLD);
            } else {
                markDirty();
            }
            return;
        }

        // 3. 普通单包 / P0 即时包 / 终止包
        boolean isP0 = PacketClassifier.isPriorityP0(packet);
        unflushedPackets++;
        recordPacketsWritten(1);

        if (inBundle) {
            // 处于 Bundle 中途时禁止提前 flush，仅记录延后刷出标志
            if (isP0) {
                deferredFlush = true;
                deferredPriorityFlush = true;
            } else if (unflushedPackets >= threshold || !channel.isWritable()) {
                deferredFlush = true;
            }
            duck.netopt$directDoSendPacket(packet, listener, false);
            markDirty();
            return;
        }

        boolean hitThreshold = !isP0 && (unflushedPackets >= threshold || !channel.isWritable());
        boolean shouldFlush = isP0 || hitThreshold;
        if (shouldFlush) {
            if (netoptActive) {
                duck.netopt$directDoSendPacket(packet, listener, false);
                channel.write(isP0 ? NetOptSignal.FLUSH_PRIORITY : NetOptSignal.FLUSH_NOW, channel.voidPromise());
                channel.flush();
            } else {
                duck.netopt$directDoSendPacket(packet, listener, true);
            }
            unflushedPackets = 0;
            recordFlush(isP0 ? FlushReason.PRIORITY : FlushReason.THRESHOLD);
        } else {
            duck.netopt$directDoSendPacket(packet, listener, false);
            // 若在发送途中 flushAllDirty 刚好清空了 dirty 标志，此处补标确保本包绝不丢失 Tick 末刷出
            markDirty();
        }
    }

    private void doWritePreEncodedOnEventLoop(Channel channel, ByteBuf preEncoded, ChannelFutureListener listener) {
        if (closed || !channel.isActive()) {
            ReferenceCountUtil.release(preEncoded);
            resetEventLoopState();
            notifyFailure(channel, listener, new ClosedChannelException());
            return;
        }
        ChannelHandlerContext encoderCtx = channel.pipeline().context(HandlerNames.ENCODER);
        if (encoderCtx == null || encoderCtx.isRemoved()) {
            ReferenceCountUtil.release(preEncoded);
            notifyFailure(channel, listener, new IllegalStateException("PacketEncoder handler missing in pipeline"));
            return;
        }

        int threshold = Math.max(1, thresholdSupplier.getAsInt());
        boolean netoptActive = duck.netopt$isNetOptActive();

        unflushedPackets++;
        recordPacketsWritten(1);

        if (inBundle) {
            if (unflushedPackets >= threshold || !channel.isWritable()) {
                deferredFlush = true;
            }
            writeToEncoderDownstream(encoderCtx, preEncoded, listener, false);
            markDirty();
            return;
        }

        boolean shouldFlush = unflushedPackets >= threshold || !channel.isWritable();
        if (shouldFlush) {
            if (netoptActive) {
                writeToEncoderDownstream(encoderCtx, preEncoded, listener, false);
                channel.write(NetOptSignal.FLUSH_NOW, channel.voidPromise());
                channel.flush();
            } else {
                writeToEncoderDownstream(encoderCtx, preEncoded, listener, true);
            }
            unflushedPackets = 0;
            recordFlush(FlushReason.THRESHOLD);
        } else {
            writeToEncoderDownstream(encoderCtx, preEncoded, listener, false);
            markDirty();
        }
    }

    private static void writeToEncoderDownstream(ChannelHandlerContext encoderCtx,
                                                 ByteBuf preEncoded,
                                                 ChannelFutureListener listener,
                                                 boolean flush) {
        if (listener != null) {
            var future = flush ? encoderCtx.writeAndFlush(preEncoded) : encoderCtx.write(preEncoded);
            future.addListener(listener);
        } else if (flush) {
            encoderCtx.writeAndFlush(preEncoded, encoderCtx.voidPromise());
        } else {
            encoderCtx.write(preEncoded, encoderCtx.voidPromise());
        }
    }

    private static void notifyFailure(Channel channel, ChannelFutureListener listener, Throwable cause) {
        if (listener == null) {
            return;
        }
        try {
            listener.operationComplete(channel.newFailedFuture(cause));
        } catch (Exception ignored) {
        }
    }

    private void doFlushOnEventLoop(Channel channel, FlushReason reason) {
        if (closed || !channel.isActive()) {
            resetEventLoopState();
            return;
        }
        if (inBundle) {
            if (unflushedPackets > 0) {
                deferredFlush = true;
            }
            return;
        }
        if (unflushedPackets > 0) {
            if (duck.netopt$isNetOptActive()) {
                channel.write(NetOptSignal.FLUSH_NOW, channel.voidPromise());
            }
            channel.flush();
            unflushedPackets = 0;
            deferredFlush = false;
            deferredPriorityFlush = false;
            recordFlush(reason);
        }
    }

    private void recordPacketsWritten(int count) {
        writtenPackets += count;
        GLOBAL_WRITTEN_PACKETS.add(count);
    }

    private void recordFlush(FlushReason reason) {
        flushes++;
        GLOBAL_FLUSHES.increment();
        switch (reason) {
            case TICK_END -> {
                tickEndFlushes++;
                GLOBAL_TICK_END_FLUSHES.increment();
            }
            case THRESHOLD -> {
                thresholdFlushes++;
                GLOBAL_THRESHOLD_FLUSHES.increment();
            }
            case PRIORITY -> {
                priorityFlushes++;
                GLOBAL_PRIORITY_FLUSHES.increment();
            }
        }
    }

    public FlushStats connectionStats() {
        return new FlushStats(writtenPackets, flushes, tickEndFlushes, thresholdFlushes, priorityFlushes);
    }

    public boolean isInBundle() {
        return inBundle;
    }

    public int unflushedPackets() {
        return unflushedPackets;
    }

    public static FlushStats globalStats() {
        return new FlushStats(
                GLOBAL_WRITTEN_PACKETS.sum(),
                GLOBAL_FLUSHES.sum(),
                GLOBAL_TICK_END_FLUSHES.sum(),
                GLOBAL_THRESHOLD_FLUSHES.sum(),
                GLOBAL_PRIORITY_FLUSHES.sum()
        );
    }

    public static int dirtyConnectionCount() {
        return DIRTY_CONSOLIDATORS.size();
    }

    public static void resetGlobalStats() {
        GLOBAL_WRITTEN_PACKETS.reset();
        GLOBAL_FLUSHES.reset();
        GLOBAL_TICK_END_FLUSHES.reset();
        GLOBAL_THRESHOLD_FLUSHES.reset();
        GLOBAL_PRIORITY_FLUSHES.reset();
    }
}
