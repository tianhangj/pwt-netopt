package pwt.netopt.core.codec;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.util.ReferenceCountUtil;
import pwt.netopt.core.cache.SessionCacheSender;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.core.protocol.NetOptSignal;
import pwt.netopt.core.protocol.VarIntCodec;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * S2C 微批合帧 + 流式 Zstd + 可选会话内单端 LRU 大包缓存（v2）编码器。
 * <p>
 * 4 重低延迟 Flush 触发策略：
 * <ol>
 *   <li>Tick 对齐即时触发：接收 {@link NetOptSignal#FLUSH_NOW}（如 Velocity 监听后端 {@code channelReadComplete}）立即刷出；</li>
 *   <li>P0 高优包触发：接收 {@link NetOptSignal#FLUSH_PRIORITY} 立即连同当前批次一并写出；</li>
 *   <li>字节阈值切帧：普通缓冲达到 {@code flushThresholdBytes}（默认 16 KB）或无法容纳下一个包时切帧（{@code inBundle} 时延后至 Bundle 结束）；</li>
 *   <li>兜底微批定时器：{@code flushIntervalMs}（默认 15 ms）覆盖稀疏流量与非模组后端服。</li>
 * </ol>
 * 同时支持 {@link NetOptSignal#RESET_WINDOW}（切服仅重置 Zstd 滑动窗口，<b>保留</b>会话内大包缓存）。
 */
public class NetOptBatchZstdEncoder extends ChannelDuplexHandler {
    private final NetOptCodecConfig config;
    private final TrafficObserver observer;
    private final BundleTracker bundleTracker = new BundleTracker();
    private final List<ChannelPromise> pendingPromises = new ArrayList<>(64);

    private BatchAccumulator accumulator;
    private ZstdStreamContext zstd;
    private SessionCacheSender sessionCache;
    private ScheduledFuture<?> flushTimer;
    private ChannelHandlerContext boundCtx;
    private boolean closed;

    public NetOptBatchZstdEncoder(NetOptCodecConfig config) {
        this(config, TrafficObserver.NOOP);
    }

    public NetOptBatchZstdEncoder(NetOptCodecConfig config, TrafficObserver observer) {
        this.config = config;
        this.observer = observer != null ? observer : TrafficObserver.NOOP;
        this.sessionCache = config.sessionCache().enabled()
                ? new SessionCacheSender(config.sessionCache())
                : null;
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
     * 可由任意线程调用，调度一次切服 Zstd 滑动窗口重置（不清空会话大包缓存）。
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

    /**
     * 可由任意线程调用，向对端发送 {@link NetOptConstants#CACHE_TAG_CLEAR} 同步清空双端缓存（用于异常恢复）。
     */
    public void scheduleCacheClear() {
        ChannelHandlerContext ctx = this.boundCtx;
        if (ctx == null || closed || sessionCache == null || !ctx.channel().isActive()) {
            return;
        }
        Runnable task = () -> {
            if (!closed && sessionCache != null) {
                performCacheClear(ctx, ctx.newPromise(), true);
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
            if (sessionCache != null) {
                writeWithSessionCache(ctx, buf, promise);
                return;
            }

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

    private void writeWithSessionCache(ChannelHandlerContext ctx, ByteBuf buf, ChannelPromise promise) {
        int rawBytes = buf.readableBytes();
        SessionCacheSender.LookupResult lookup = sessionCache.lookupOrAllocate(buf);
        if (lookup.isHit()) {
            observer.onS2cCacheEvent(rawBytes, true);
        } else if (lookup.isStore()) {
            observer.onS2cCacheEvent(rawBytes, false);
        }

        if (!config.batchEnabled()) {
            writeSingleDirectTagged(ctx, buf, rawBytes, lookup, promise);
            return;
        }

        int encodedBatchBytes = computeTaggedBatchBytes(rawBytes, lookup);
        boolean inBundle = bundleTracker.isInBundle();

        // 超大单包（含 > 64 KB 未命中 STORE / 超 maxEntryBytes 的 PLAIN）走直发分支，同样严格打 CacheTag；
        // 若为 > 64 KB 大包的 REF 命中，encodedBatchBytes 仅 3-4 B，直接并入当前批次且不触发额外 flush
        if (!inBundle && encodedBatchBytes > config.maxBatchBytes()) {
            flushBatch(ctx, false);
            writeSingleDirectTagged(ctx, buf, rawBytes, lookup, promise);
            return;
        }

        int softLimit = config.flushThresholdBytes();
        if (!accumulator.isEmpty() && !accumulator.canFitEncodedBytes(encodedBatchBytes)) {
            if (!inBundle || accumulator.bufferedWireBytes() + encodedBatchBytes > config.maxBatchBytes() * 4) {
                flushBatch(ctx, false);
            }
        }

        switch (lookup.tag()) {
            case NetOptConstants.CACHE_TAG_PLAIN -> accumulator.appendPlainTagged(buf);
            case NetOptConstants.CACHE_TAG_REF -> accumulator.appendRefTagged(lookup.slotId(), rawBytes);
            case NetOptConstants.CACHE_TAG_STORE -> {
                for (int evictedSlot : lookup.evictedSlots()) {
                    accumulator.appendEvictTagged(evictedSlot);
                }
                accumulator.appendStoreTagged(lookup.slotId(), buf);
            }
            default -> throw new IllegalStateException("Unexpected lookup tag: " + lookup.tag());
        }

        if (!promise.isVoid()) {
            pendingPromises.add(promise);
        }

        if (!inBundle && accumulator.bufferedWireBytes() >= softLimit) {
            flushBatch(ctx, true);
        } else {
            ensureTimerScheduled(ctx);
        }
    }

    private static int computeTaggedBatchBytes(int rawBytes, SessionCacheSender.LookupResult lookup) {
        return switch (lookup.tag()) {
            case NetOptConstants.CACHE_TAG_PLAIN -> {
                int unitLen = 1 + rawBytes;
                yield VarIntCodec.encodedSize(unitLen) + unitLen;
            }
            case NetOptConstants.CACHE_TAG_REF -> {
                int unitLen = 1 + VarIntCodec.encodedSize(lookup.slotId());
                yield VarIntCodec.encodedSize(unitLen) + unitLen;
            }
            case NetOptConstants.CACHE_TAG_STORE -> {
                int total = 0;
                for (int evSlot : lookup.evictedSlots()) {
                    int evUnitLen = 1 + VarIntCodec.encodedSize(evSlot);
                    total += VarIntCodec.encodedSize(evUnitLen) + evUnitLen;
                }
                int storeUnitLen = 1 + VarIntCodec.encodedSize(lookup.slotId()) + rawBytes;
                total += VarIntCodec.encodedSize(storeUnitLen) + storeUnitLen;
                yield total;
            }
            default -> throw new IllegalStateException("Unexpected lookup tag: " + lookup.tag());
        };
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
        }
        // 切服重置 Zstd 滑动窗口与会话大包缓存解耦：刻意保留 sessionCache，跨服切换后立即可命中
        ByteBuf resetFrame = ctx.alloc().directBuffer(2);
        VarIntCodec.write(resetFrame, 1);
        resetFrame.writeByte(NetOptConstants.FLAG_RESET_DICT);
        if (flushNow) {
            ctx.writeAndFlush(resetFrame, promise);
        } else {
            ctx.write(resetFrame, promise);
        }
    }

    private void performCacheClear(ChannelHandlerContext ctx, ChannelPromise promise, boolean flushNow) {
        if (accumulator != null && !accumulator.isEmpty()) {
            flushBatch(ctx, false);
        }
        if (sessionCache != null) {
            sessionCache.clear();
        }
        ByteBuf clearFrame = ctx.alloc().directBuffer(3);
        VarIntCodec.write(clearFrame, 2);
        clearFrame.writeByte(NetOptConstants.FLAG_CACHE_TAGGED);
        clearFrame.writeByte(NetOptConstants.CACHE_TAG_CLEAR);
        if (flushNow) {
            ctx.writeAndFlush(clearFrame, promise);
        } else {
            ctx.write(clearFrame, promise);
        }
    }

    private void writeSingleDirect(ChannelHandlerContext ctx, ByteBuf buf, ChannelPromise promise) {
        int rawBytes = buf.readableBytes();
        byte flags = NetOptConstants.FLAG_NONE;
        ByteBuf payloadToWrite;
        if (zstd != null && rawBytes >= config.s2cCompressThreshold()) {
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

    private void writeSingleDirectTagged(
            ChannelHandlerContext ctx,
            ByteBuf buf,
            int rawBytes,
            SessionCacheSender.LookupResult lookup,
            ChannelPromise promise
    ) {
        byte flags = NetOptConstants.FLAG_CACHE_TAGGED;
        ByteBuf tagged = null;
        ByteBuf payloadToWrite = null;
        ByteBuf outFrame = null;
        try {
            int[] evicted = lookup.evictedSlots();
            if (lookup.isStore() && evicted.length > 0) {
                flags |= NetOptConstants.FLAG_BATCH;
                int totalLen = computeTaggedBatchBytes(rawBytes, lookup);
                tagged = ctx.alloc().directBuffer(totalLen);
                for (int evSlot : evicted) {
                    int evUnitLen = 1 + VarIntCodec.encodedSize(evSlot);
                    VarIntCodec.write(tagged, evUnitLen);
                    tagged.writeByte(NetOptConstants.CACHE_TAG_EVICT);
                    VarIntCodec.write(tagged, evSlot);
                }
                int storeUnitLen = 1 + VarIntCodec.encodedSize(lookup.slotId()) + rawBytes;
                VarIntCodec.write(tagged, storeUnitLen);
                tagged.writeByte(NetOptConstants.CACHE_TAG_STORE);
                VarIntCodec.write(tagged, lookup.slotId());
                tagged.writeBytes(buf, buf.readerIndex(), rawBytes);
            } else {
                switch (lookup.tag()) {
                    case NetOptConstants.CACHE_TAG_PLAIN -> {
                        tagged = ctx.alloc().directBuffer(1 + rawBytes);
                        tagged.writeByte(NetOptConstants.CACHE_TAG_PLAIN);
                        tagged.writeBytes(buf, buf.readerIndex(), rawBytes);
                    }
                    case NetOptConstants.CACHE_TAG_STORE -> {
                        int slotVarLen = VarIntCodec.encodedSize(lookup.slotId());
                        tagged = ctx.alloc().directBuffer(1 + slotVarLen + rawBytes);
                        tagged.writeByte(NetOptConstants.CACHE_TAG_STORE);
                        VarIntCodec.write(tagged, lookup.slotId());
                        tagged.writeBytes(buf, buf.readerIndex(), rawBytes);
                    }
                    case NetOptConstants.CACHE_TAG_REF -> {
                        int slotVarLen = VarIntCodec.encodedSize(lookup.slotId());
                        tagged = ctx.alloc().directBuffer(1 + slotVarLen);
                        tagged.writeByte(NetOptConstants.CACHE_TAG_REF);
                        VarIntCodec.write(tagged, lookup.slotId());
                    }
                    default -> throw new IllegalStateException("Unexpected lookup tag: " + lookup.tag());
                }
            }

            if (zstd != null && tagged.readableBytes() >= config.s2cCompressThreshold()) {
                payloadToWrite = zstd.compress(ctx.alloc(), tagged);
                flags |= NetOptConstants.FLAG_COMPRESSED;
            } else {
                payloadToWrite = tagged.retain();
            }

            int frameLen = 1 + payloadToWrite.readableBytes();
            int varIntLen = VarIntCodec.encodedSize(frameLen);
            outFrame = ctx.alloc().directBuffer(varIntLen + frameLen);
            VarIntCodec.write(outFrame, frameLen);
            outFrame.writeByte(flags);
            outFrame.writeBytes(payloadToWrite);

            int wireBytes = outFrame.readableBytes();
            // rawBytes 严格按原始未压缩包体字节数上报，避免缓存命中后统计失真
            observer.onS2cFrame(rawBytes, wireBytes, 1, 1);
            ctx.write(outFrame, promise);
            outFrame = null;
        } finally {
            if (outFrame != null) {
                outFrame.release();
            }
            if (payloadToWrite != null) {
                payloadToWrite.release();
            }
            if (tagged != null) {
                tagged.release();
            }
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
            if (sessionCache != null) {
                flags |= NetOptConstants.FLAG_CACHE_TAGGED;
            }

            ByteBuf finalPayload;
            if (zstd != null && payloadLen >= config.s2cCompressThreshold()) {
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

    public void close() {
        cleanup();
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
        SessionCacheSender cache = this.sessionCache;
        this.sessionCache = null;
        if (cache != null) {
            cache.clear();
        }
    }

    public int bufferedPackets() {
        return accumulator == null ? 0 : accumulator.packetCount();
    }

    public int currentCompressionLevel() {
        return zstd != null ? zstd.getCurrentLevel() : config.compressionLevel();
    }

    public boolean isSessionCacheEnabled() {
        return sessionCache != null;
    }

    public int sessionCacheUsedBytes() {
        return sessionCache == null ? 0 : sessionCache.usedBytes();
    }

    public int sessionCacheEntryCount() {
        return sessionCache == null ? 0 : sessionCache.entryCount();
    }
}
