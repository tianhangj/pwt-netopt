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

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Per-Connection 无锁 MPSC 异步发包队列。
 * <ul>
 *   <li>主线程仅执行无锁 {@code queue.offer(entry)} + 可变包预编码快照，<b>绝不逐包调用 {@code eventLoop.execute()}</b>；</li>
 *   <li>通过 {@link AtomicBoolean flushSignaled} CAS 合并唤醒，仅在 P0 包、达到批量阈值（默认 256）或 Tick 末统一唤醒；</li>
 *   <li>所有序列化、ByteBuf 分配/写出/释放全部在该连接绑定的 Netty EventLoop 线程完成（FIFO 严格保序 + ThreadLocal 内存池高命中）；</li>
 *   <li>慢连接背压保护：达到软上限时仅丢弃可恢复低优包，达到硬上限时断开异常卡死连接，绝不反压主线程。</li>
 * </ul>
 */
public final class AsyncSendQueue {
    private static final Logger LOGGER = LoggerFactory.getLogger(AsyncSendQueue.class);

    private final Connection connection;
    private final ConnectionDuck duck;
    private final NetOptFabricConfig config;
    private final MpscUnboundedArrayQueue<QueuedEntry> queue = new MpscUnboundedArrayQueue<>(1024);
    private final AtomicBoolean flushSignaled = new AtomicBoolean(false);
    private final AtomicInteger queuedCount = new AtomicInteger(0);
    private final AtomicLong pendingBytes = new AtomicLong(0);
    private final AtomicLong droppedPackets = new AtomicLong(0);
    private final AtomicLong lastWarnMs = new AtomicLong(0);
    private volatile boolean closed;

    public AsyncSendQueue(Connection connection, ConnectionDuck duck, NetOptFabricConfig config) {
        this.connection = connection;
        this.duck = duck;
        this.config = config;
    }

    /**
     * 从主线程（或任意生产者线程）无阻塞入队。
     *
     * @return 若已成功接管发包（异步或背压丢弃）返回 {@code true}；返回 {@code false} 表示应回退至原版发送逻辑。
     */
    public boolean enqueue(Packet<?> packet, ChannelFutureListener listener, boolean flushRequested) {
        Channel channel = duck.netopt$getChannel();
        if (closed || channel == null || !channel.isActive()) {
            return false;
        }

        // 若已在 EventLoop 线程且队列为空，直接同步发送避免多余入队
        if (channel.eventLoop().inEventLoop() && queue.isEmpty()) {
            duck.netopt$directDoSendPacket(packet, listener, flushRequested);
            return true;
        }

        int depth = queuedCount.get();
        long bytes = pendingBytes.get();
        boolean isP0 = PacketClassifier.isPriorityP0(packet);

        // 慢连接硬上限保护：断开异常卡死连接保护全服 Direct Memory
        if (depth >= config.queueHardLimit() && !isP0) {
            closed = true;
            LOGGER.warn("[pwt-netopt] 连接 {} 异步发包队列达到硬上限 ({})，主动断开以保护服务端内存。",
                    channel.remoteAddress(), depth);
            channel.eventLoop().execute(() ->
                    connection.disconnect(Component.literal("Network send queue overflow (slow connection)")));
            return true;
        }

        // 慢连接软上限背压保护：仅丢弃该慢连接的可恢复低优包，绝不阻塞主线程
        if ((depth >= config.queueSoftLimit() || bytes >= config.queueMaxPendingBytes())
                && !isP0
                && PacketClassifier.isLowPriorityDroppable(packet)) {
            long dropped = droppedPackets.incrementAndGet();
            long now = System.currentTimeMillis();
            long prev = lastWarnMs.get();
            if (now - prev > 5000L && lastWarnMs.compareAndSet(prev, now)) {
                LOGGER.warn("[pwt-netopt] 连接 {} 触发慢连接背压 (depth={}, bytes={}, totalDropped={})",
                        channel.remoteAddress(), depth, bytes, dropped);
            }
            return true;
        }

        PacketClassifier.SendClass sendClass = PacketClassifier.classify(packet, config);
        if (sendClass == PacketClassifier.SendClass.CLASS_B_PREENCODE) {
            ProtocolInfo<?> proto = duck.netopt$getOutboundProtocol();
            ByteBuf preEncoded = PacketClassifier.preEncodeOnMainThread(channel, proto, packet);
            if (preEncoded != null) {
                int len = preEncoded.readableBytes();
                pendingBytes.addAndGet(len);
                queuedCount.incrementAndGet();
                queue.offer(new QueuedEntry(null, preEncoded, len, listener, flushRequested, isP0, false, false));
                maybeSignalFlush(channel, isP0 || flushRequested);
                return true;
            }
            // 若预编码失败（如阶段切换瞬间无活跃 codec），安全交由 EventLoop 原版路径处理
        }

        boolean barrier = sendClass == PacketClassifier.SendClass.CLASS_D_BARRIER;
        queuedCount.incrementAndGet();
        queue.offer(new QueuedEntry(packet, null, 0, listener, flushRequested, isP0 || barrier, barrier, false));
        maybeSignalFlush(channel, isP0 || barrier || flushRequested);
        return true;
    }

    /**
     * 在 {@code Connection.setupOutboundProtocol} 头部调用，防止阶段切换任务超越队列中尚未排空的旧阶段包，
     * 同时防止切换后入队的新阶段包提前被旧编码器编码。
     */
    public void enqueueProtocolFence() {
        Channel channel = duck.netopt$getChannel();
        if (closed || channel == null || !channel.isActive() || queue.isEmpty()) {
            return;
        }
        if (channel.eventLoop().inEventLoop()) {
            drainAndFlush();
            return;
        }
        queuedCount.incrementAndGet();
        queue.offer(new QueuedEntry(null, null, 0, null, true, true, true, true));
        signalFlush(channel);
    }

    /**
     * 在服务端 Tick 结束时统一调用（{@code END_SERVER_TICK}）。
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

    private void maybeSignalFlush(Channel channel, boolean urgent) {
        if (urgent || queuedCount.get() >= config.queueFlushThreshold()) {
            signalFlush(channel);
        }
    }

    private void signalFlush(Channel channel) {
        if (flushSignaled.compareAndSet(false, true)) {
            channel.eventLoop().execute(this::drainAndFlush);
        }
    }

    /**
     * 仅在连接所属 Netty EventLoop 线程中执行。
     */
    private void drainAndFlush() {
        Channel channel = duck.netopt$getChannel();
        boolean inBundle = false;
        boolean needFlush = false;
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
                if (entry.protocolFence) {
                    // 协议切换栅栏：立刻排空此前旧阶段包并中止本轮 Drain，让紧随其后的 EventLoop 协议切换任务先执行
                    if (needFlush) {
                        if (netoptActive) {
                            channel.write(NetOptSignal.FLUSH_PRIORITY);
                        }
                        channel.flush();
                        needFlush = false;
                    }
                    break;
                }
                if (entry.preEncoded != null) {
                    pendingBytes.addAndGet(-entry.estimatedBytes);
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
                }
            }

            if (needFlush && !inBundle) {
                if (netoptActive) {
                    channel.write(NetOptSignal.FLUSH_NOW);
                }
                channel.flush();
            }
        } finally {
            flushSignaled.set(false);
            // 防止 CAS 复位前的竞态遗漏：若仍有剩余待发包，立即重新触发一次
            if (!closed && !queue.isEmpty() && channel != null && channel.isActive()) {
                signalFlush(channel);
            }
        }
    }

    private static void writePreEncoded(Channel channel,
                                        ChannelHandlerContext encoderCtx,
                                        ByteBuf preEncoded,
                                        ChannelFutureListener listener) {
        if (encoderCtx != null) {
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
        discardRemaining();
    }

    private void discardRemaining() {
        QueuedEntry entry;
        while ((entry = queue.poll()) != null) {
            queuedCount.decrementAndGet();
            if (entry.preEncoded != null) {
                pendingBytes.addAndGet(-entry.estimatedBytes);
                entry.preEncoded.release();
            }
        }
    }

    public int queuedDepth() {
        return queuedCount.get();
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
            boolean barrier,
            boolean protocolFence
    ) {}
}
