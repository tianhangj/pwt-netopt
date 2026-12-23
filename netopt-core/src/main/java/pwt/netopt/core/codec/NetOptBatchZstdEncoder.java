package pwt.netopt.core.codec;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.util.ReferenceCountUtil;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.core.protocol.NetOptSignal;
import pwt.netopt.core.protocol.VarIntCodec;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * S2C 微批合帧 + 流式 Zstd 编码器。
 * <p>
 * 4 重低延迟 Flush 触发策略：
 * <ol>
 *   <li>Tick 对齐即时触发：接收 {@link NetOptSignal#FLUSH_NOW}（如 Velocity 监听后端 {@code channelReadComplete}）立即刷出；</li>
 *   <li>P0 高优包触发：接收 {@link NetOptSignal#FLUSH_PRIORITY} 立即连同当前批次一并写出；</li>
 *   <li>字节阈值切帧：普通缓冲达到 {@code flushThresholdBytes}（默认 16 KB）或无法容纳下一个包时切帧（{@code inBundle} 时延后至 Bundle 结束）；</li>
 *   <li>兜底微批定时器：{@code flushIntervalMs}（默认 8 ms）覆盖稀疏流量与非模组后端服。</li>
 * </ol>
 * 同时支持 {@link NetOptSignal#RESET_WINDOW}（切服 Zstd 窗口重置）和自适应低延迟压缩等级切换（{@code level=1 / -1}）。
 */
public class NetOptBatchZstdEncoder extends ChannelDuplexHandler {
    private final NetOptCodecConfig config;
    private final TrafficObserver observer;
    private final BundleTracker bundleTracker = new BundleTracker();
    private final List<ChannelPromise> pendingPromises = new ArrayList<>(64);

    private BatchAccumulator accumulator;
    private ZstdStreamContext zstd;
    private ScheduledFuture<?> flushTimer;
    private ChannelHandlerContext boundCtx;
    private boolean closed;

    public NetOptBatchZstdEncoder(NetOptCodecConfig config) {
        this(config, TrafficObserver.NOOP);
    }

    public NetOptBatchZstdEncoder(NetOptCodecConfig config, TrafficObserver observer) {
        this.config = config;
        this.observer = observer != null ? observer : TrafficObserver.NOOP;
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) throws Exception {
        this.boundCtx = ctx;
        this.accumulator = new BatchAccumulator(ctx.alloc(), config.maxBatchBytes());
        this.zstd = config.zstdEnabled() ? ZstdStreamContext.forEncoder(config) : null;
        super.handlerAdded(ctx);
    }

    /**
     * 可由任意线程调用，向所属 EventLoop 投递一次立即批帧 Flush（Tick 对齐信号）。
     */
    public void requestTickFlush() {
        ChannelHandlerContext ctx = this.boundCtx;
        if (ctx == null || closed || !ctx.channel().isActive()) {
            return;
        }
        if (ctx.executor().inEventLoop()) {
            if (!bundleTracker.isInBundle()) {
                flushBatch(ctx, true);
            }
        } else {
            ctx.executor().execute(() -> {
                if (!closed && !bundleTracker.isInBundle()) {
                    flushBatch(ctx, true);
                }
            });
        }
    }

    /**
     * 可由任意线程调用，调度一次切服 Zstd 窗口重置。
     */
    public void scheduleReset() {
        ChannelHandlerContext ctx = this.boundCtx;
        if (ctx == null || closed || !ctx.channel().isActive()) {
            return;
        }
        Runnable task = () -> {
            if (!closed) {
                performWindowReset(ctx, ctx.newPromise(), true);
            }
        };
        if (ctx.executor().inEventLoop()) {
            task.run();
        } else {
            ctx.executor().execute(task);
        }
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof NetOptSignal signal) {
            handleSignal(ctx, signal, ctx.voidPromise(), true);
            return;
        }
        super.userEventTriggered(ctx, evt);
    }

    @Override
    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
        if (msg instanceof NetOptSignal signal) {
            handleSignal(ctx, signal, promise, false);
            return;
        }
        if (!(msg instanceof ByteBuf buf)) {
            ctx.write(msg, promise);
            return;
        }

        if (closed || accumulator == null) {
            ReferenceCountUtil.release(buf);
            promise.tryFailure(new IllegalStateException("NetOptBatchZstdEncoder already closed"));
            return;
        }

        try {
            if (!config.batchEnabled()) {
                writeSingleDirect(ctx, buf, promise);
                return;
            }

            int pktLen = buf.readableBytes();
            boolean inBundle = bundleTracker.isInBundle();

            // 超大单包（> maxBatchBytes）：先刷出已有批次，再以 FLAG_BATCH=0 单独写出
            if (pktLen > config.maxBatchBytes()) {
                flushBatch(ctx, false);
                writeSingleDirect(ctx, buf, promise);
                return;
            }

            // 保护 Bundle 原子性：inBundle 期间不因字节阈值中途切帧（仅在极端超出 4x maxBatchBytes 时兜底保护 OOM）
            int softLimit = config.flushThresholdBytes();
            if (!accumulator.isEmpty() && !accumulator.canFit(pktLen)) {
                if (!inBundle || accumulator.bufferedWireBytes() + pktLen > config.maxBatchBytes() * 4) {
                    flushBatch(ctx, false);
                }
            }

            accumulator.append(buf);
            if (!promise.isVoid()) {
                pendingPromises.add(promise);
            }

            if (!inBundle && accumulator.bufferedWireBytes() >= softLimit) {
                flushBatch(ctx, true);
            } else {
                ensureTimerScheduled(ctx);
            }
        } catch (Throwable t) {
            promise.tryFailure(t);
        } finally {
            ReferenceCountUtil.release(buf);
        }
    }

    @Override
    public void flush(ChannelHandlerContext ctx) throws Exception {
        if (config.flushOnChannelFlush()
                && !closed
                && accumulator != null
                && !accumulator.isEmpty()
                && !bundleTracker.isInBundle()) {
            flushBatch(ctx, false);
        }
        super.flush(ctx);
    }

    private void handleSignal(ChannelHandlerContext ctx, NetOptSignal signal, ChannelPromise promise, boolean shouldFlush) {
        switch (signal) {
            case FLUSH_NOW, FLUSH_PRIORITY -> {
                if (!bundleTracker.isInBundle()) {
                    flushBatch(ctx, shouldFlush);
                }
                promise.trySuccess();
            }
            case RESET_WINDOW -> performWindowReset(ctx, promise, shouldFlush);
            case BUNDLE_START -> {
                bundleTracker.onBundleStart();
                promise.trySuccess();
            }
            case BUNDLE_END -> {
                bundleTracker.onBundleEnd();
                if (accumulator != null && accumulator.bufferedWireBytes() >= config.flushThresholdBytes()) {
                    flushBatch(ctx, shouldFlush);
                } else {
                    ensureTimerScheduled(ctx);
                }
                promise.trySuccess();
            }
        }
    }

    private void performWindowReset(ChannelHandlerContext ctx, ChannelPromise promise, boolean flushNow) {
        if (accumulator != null && !accumulator.isEmpty()) {
            flushBatch(ctx, false);
        }
        bundleTracker.reset();
        if (zstd != null) {
            zstd.resetCompressor();
            zstd.resetLevel();
        }
        ByteBuf resetFrame = ctx.alloc().directBuffer(2);
        VarIntCodec.write(resetFrame, 1);
        resetFrame.writeByte(NetOptConstants.FLAG_RESET_DICT);
        if (flushNow) {
            ctx.writeAndFlush(resetFrame, promise);
        } else {
            ctx.write(resetFrame, promise);
        }
    }

    private void writeSingleDirect(ChannelHandlerContext ctx, ByteBuf buf, ChannelPromise promise) {
        int rawBytes = buf.readableBytes();
        byte flags = NetOptConstants.FLAG_NONE;
        ByteBuf payloadToWrite;
        if (zstd != null && rawBytes >= config.s2cCompressThreshold()) {
            updateAdaptiveCompressionLevel(rawBytes);
            payloadToWrite = zstd.compress(ctx.alloc(), buf);
            flags |= NetOptConstants.FLAG_COMPRESSED;
        } else {
            payloadToWrite = buf.retain();
        }

        ByteBuf outFrame = null;
        try {
            int frameLen = 1 + payloadToWrite.readableBytes();
            int varIntLen = VarIntCodec.encodedSize(frameLen);
            outFrame = ctx.alloc().directBuffer(varIntLen + frameLen);
            VarIntCodec.write(outFrame, frameLen);
            outFrame.writeByte(flags);
            outFrame.writeBytes(payloadToWrite);

            int wireBytes = outFrame.readableBytes();
            observer.onS2cFrame(rawBytes, wireBytes, 1, 1);
            ctx.write(outFrame, promise);
            outFrame = null;
        } finally {
            if (outFrame != null) {
                outFrame.release();
            }
            ReferenceCountUtil.release(payloadToWrite);
        }
    }

    private void flushBatch(ChannelHandlerContext ctx, boolean callCtxFlush) {
        cancelTimer();
        if (closed || accumulator == null || accumulator.isEmpty()) {
            return;
        }
        BatchAccumulator.DrainedBatch drained = accumulator.peekBatch();
        if (drained == null) {
            return;
        }

        ByteBuf compressed = null;
        ByteBuf outFrame = null;
        Throwable failure = null;
        try {
            ByteBuf payload = drained.payload();
            int rawBytes = drained.rawBytes();
            int payloadLen = payload.readableBytes();

            byte flags = NetOptConstants.FLAG_NONE;
            if (drained.batch()) {
                flags |= NetOptConstants.FLAG_BATCH;
            }

            ByteBuf finalPayload;
            if (zstd != null && payloadLen >= config.s2cCompressThreshold()) {
                updateAdaptiveCompressionLevel(payloadLen);
                compressed = zstd.compress(ctx.alloc(), payload);
                finalPayload = compressed;
                flags |= NetOptConstants.FLAG_COMPRESSED;
            } else {
                finalPayload = payload;
            }

            int frameLen = 1 + finalPayload.readableBytes();
            int varIntLen = VarIntCodec.encodedSize(frameLen);
            outFrame = ctx.alloc().directBuffer(varIntLen + frameLen);
            VarIntCodec.write(outFrame, frameLen);
            outFrame.writeByte(flags);
            outFrame.writeBytes(finalPayload);

            int wireBytes = outFrame.readableBytes();
            observer.onS2cFrame(rawBytes, wireBytes, drained.packetCount(), 1);

            ChannelPromise batchPromise = combinePendingPromises(ctx);
            if (callCtxFlush) {
                ctx.writeAndFlush(outFrame, batchPromise);
            } else {
                ctx.write(outFrame, batchPromise);
            }
            outFrame = null;
        } catch (Throwable t) {
            failure = t;
            failPendingPromises(t);
        } finally {
            if (outFrame != null) {
                outFrame.release();
            }
            if (compressed != null) {
                compressed.release();
            }
            accumulator.clear();
            pendingPromises.clear();
        }
        if (failure != null) {
            ctx.fireExceptionCaught(failure);
        }
    }

    private void updateAdaptiveCompressionLevel(int currentBatchBytes) {
        if (zstd == null) {
            return;
        }
        if (currentBatchBytes >= config.adaptiveFastWatermarkBytes()) {
            zstd.setCompressionLevel(config.fastCompressionLevel());
        } else {
            zstd.resetLevel();
        }
    }

    private ChannelPromise combinePendingPromises(ChannelHandlerContext ctx) {
        if (pendingPromises.isEmpty()) {
            return ctx.voidPromise();
        }
        if (pendingPromises.size() == 1) {
            return pendingPromises.get(0);
        }
        List<ChannelPromise> snapshot = new ArrayList<>(pendingPromises);
        ChannelPromise combined = ctx.newPromise();
        combined.addListener(future -> {
            if (future.isSuccess()) {
                for (ChannelPromise p : snapshot) {
                    p.trySuccess();
                }
            } else {
                Throwable cause = future.cause();
                for (ChannelPromise p : snapshot) {
                    p.tryFailure(cause);
                }
            }
        });
        return combined;
    }

    private void failPendingPromises(Throwable cause) {
        for (ChannelPromise p : pendingPromises) {
            p.tryFailure(cause);
        }
    }

    private void ensureTimerScheduled(ChannelHandlerContext ctx) {
        if (flushTimer != null || config.flushIntervalMs() <= 0 || closed) {
            return;
        }
        flushTimer = ctx.executor().schedule(() -> {
            flushTimer = null;
            if (!closed && accumulator != null && !accumulator.isEmpty() && !bundleTracker.isInBundle()) {
                flushBatch(ctx, true);
            } else if (!closed && accumulator != null && !accumulator.isEmpty()) {
                ensureTimerScheduled(ctx);
            }
        }, config.flushIntervalMs(), TimeUnit.MILLISECONDS);
    }

    private void cancelTimer() {
        ScheduledFuture<?> timer = this.flushTimer;
        this.flushTimer = null;
        if (timer != null) {
            timer.cancel(false);
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        cleanup();
        super.channelInactive(ctx);
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) throws Exception {
        cleanup();
        super.handlerRemoved(ctx);
    }

    private void cleanup() {
        if (closed) {
            return;
        }
        closed = true;
        cancelTimer();
        failPendingPromises(new IllegalStateException("Channel closed before batch flushed"));
        pendingPromises.clear();
        BatchAccumulator acc = this.accumulator;
        this.accumulator = null;
        if (acc != null) {
            acc.close();
        }
        ZstdStreamContext z = this.zstd;
        this.zstd = null;
        if (z != null) {
            z.close();
        }
    }

    public int bufferedPackets() {
        return accumulator == null ? 0 : accumulator.packetCount();
    }
}
