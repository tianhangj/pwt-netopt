package pwt.netopt.core.codec;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.util.ReferenceCountUtil;
import pwt.netopt.core.cache.FastCdcChunker;
import pwt.netopt.core.cache.PacketHash128;
import pwt.netopt.core.cache.SessionCacheSender;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.core.protocol.NetOptSignal;
import pwt.netopt.core.protocol.VarIntCodec;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * S2C 微批合帧 + 流式 Zstd + 可选会话内缓存（v2）+ 大小包分流/FastCDC 与密度自适应 Flush（v3）编码器。
 * <p>
 * 4 重低延迟 Flush 触发策略：
 * <ol>
 *   <li>Tick 对齐即时触发：接收 {@link NetOptSignal#FLUSH_NOW}（如 Velocity 监听后端 {@code channelReadComplete}）立即刷出；</li>
 *   <li>P0 高优包触发：接收 {@link NetOptSignal#FLUSH_PRIORITY} 立即连同当前批次一并写出；</li>
 *   <li>字节阈值切帧：普通缓冲达到 {@code flushThresholdBytes}（默认 16 KB）或无法容纳下一个包时切帧（{@code inBundle} 时延后至 Bundle 结束）；</li>
 *   <li>密度自适应/兜底微批定时器：由 {@link AdaptiveFlushController} 动态计算延时（默认 1–8 ms，静态兜底防 0ms 卡死）。</li>
 * </ol>
 * 同时支持 {@link NetOptSignal#RESET_WINDOW}（切服同时重置小包与大包 Zstd 滑动窗口，<b>保留</b>会话缓存）。
 */
public class NetOptBatchZstdEncoder extends ChannelDuplexHandler {
    private final NetOptCodecConfig config;
    private final TrafficObserver observer;
    private final BundleTracker bundleTracker = new BundleTracker();
    private final List<ChannelPromise> pendingPromises = new ArrayList<>(64);
    private final FastCdcChunker cdcChunker;
    private final AdaptiveFlushController adaptiveFlushController;

    private BatchAccumulator accumulator;
    private ZstdStreamContext zstd;
    private ZstdStreamContext largeZstd;
    private SessionCacheSender sessionCache;
    private ScheduledFuture<?> flushTimer;
    private ChannelHandlerContext boundCtx;
    private boolean batchMutatedCache;
    private boolean pendingBundleFlush;
    private volatile boolean immediateFlushMode;
    private boolean closed;

    public NetOptBatchZstdEncoder(NetOptCodecConfig config) {
        this(config, TrafficObserver.NOOP, System::nanoTime);
    }

    public NetOptBatchZstdEncoder(NetOptCodecConfig config, TrafficObserver observer) {
        this(config, observer, System::nanoTime);
    }

    public NetOptBatchZstdEncoder(NetOptCodecConfig config, TrafficObserver observer, LongSupplier nanoTimeSupplier) {
        this.config = config;
        this.observer = observer != null ? observer : TrafficObserver.NOOP;
        this.sessionCache = config.sessionCache().enabled()
                ? new SessionCacheSender(config.sessionCache())
                : null;
        this.cdcChunker = (config.largePacket().enabled()
                && config.largePacket().cdcEnabled()
                && this.sessionCache != null)
                ? FastCdcChunker.fromConfig(config.largePacket())
                : null;
        this.adaptiveFlushController = new AdaptiveFlushController(config, nanoTimeSupplier);
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) throws Exception {
        this.boundCtx = ctx;
        this.accumulator = new BatchAccumulator(ctx.alloc(), config.maxBatchBytes());
        this.zstd = config.zstdEnabled() ? ZstdStreamContext.forEncoder(config) : null;
        this.largeZstd = (config.zstdEnabled() && config.largePacket().enabled())
                ? ZstdStreamContext.forLargeEncoder(config)
                : null;
        super.handlerAdded(ctx);
    }

    /**
     * 控制是否在每次下游 {@code channel.flush()} 时立即刷出微批缓冲（不依赖定时器和 {@code flushOnChannelFlush}）。
     * <p>
     * 用于在 {@code CONFIGURATION} 阶段及切服重配置期间保障控制帧（如 {@code FinishConfiguration}）零等待立即推进，
     * 即使配置了 {@code flush-interval-ms = 0} 或 {@code backend-read-complete-flush = true} 亦绝不卡死。
     */
    public void setImmediateFlushMode(boolean enabled) {
        this.immediateFlushMode = enabled;
        if (enabled) {
            ChannelHandlerContext ctx = this.boundCtx;
            if (ctx != null && !closed && ctx.channel().isActive()) {
                Runnable task = () -> {
                    if (!closed && immediateFlushMode && accumulator != null
                            && !accumulator.isEmpty() && !bundleTracker.isInBundle()) {
                        flushBatch(ctx, true);
                    }
                };
                if (ctx.executor().inEventLoop()) {
                    task.run();
                } else {
                    ctx.executor().execute(task);
                }
            }
        }
    }

    public boolean isImmediateFlushMode() {
        return immediateFlushMode;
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
     * 可由任意线程调用，调度一次切服 Zstd 滑动窗口重置（同时重置小包与大包流，不清空会话缓存）。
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
            adaptiveFlushController.onPacketArrived();

            if (config.largePacket().enabled()) {
                int pktLen = buf.readableBytes();
                if (pktLen >= config.largePacket().thresholdBytes()) {
                    drainAccumulatorBeforeDirectWrite(ctx);
                    if (closed) {
                        promise.tryFailure(new IllegalStateException("NetOptBatchZstdEncoder closed during flush"));
                        return;
                    }
                    writeLargePacket(ctx, buf, promise);
                    return;
                }
                // v3 小包直走无 CacheTag 的小包微批流（消除 1B/pkt CacheTag 开销）
                writeSmallUntagged(ctx, buf, promise);
                return;
            }

            if (sessionCache != null) {
                writeWithSessionCache(ctx, buf, promise);
                return;
            }

            writeSmallUntagged(ctx, buf, promise);
        } catch (Throwable t) {
            promise.tryFailure(t);
        } finally {
            ReferenceCountUtil.release(buf);
        }
    }

    private void writeSmallUntagged(ChannelHandlerContext ctx, ByteBuf buf, ChannelPromise promise) {
        if (!config.batchEnabled()) {
            writeSingleDirect(ctx, buf, promise);
            return;
        }

        int pktLen = buf.readableBytes();
        boolean inBundle = bundleTracker.isInBundle();

        // 超大单包（> maxBatchBytes）：先刷出已有批次，再以 FLAG_BATCH=0 单独写出
        if (pktLen > config.maxBatchBytes()) {
            drainAccumulatorBeforeDirectWrite(ctx);
            if (closed) {
                promise.tryFailure(new IllegalStateException("NetOptBatchZstdEncoder closed during flush"));
                return;
            }
            writeSingleDirect(ctx, buf, promise);
            return;
        }

        // 保护 Bundle 原子性：inBundle 期间不因字节阈值中途切帧（仅在极端超出 4x maxBatchBytes 时兜底保护 OOM）
        // 使用循环检查：防止 flushBatch 同步回调重入 write() 再次填满 accumulator
        int softLimit = config.flushThresholdBytes();
        while (!accumulator.isEmpty() && !accumulator.canFit(pktLen)) {
            if (inBundle && accumulator.bufferedWireBytes() + pktLen <= config.maxBatchBytes() * 4) {
                break;
            }
            flushBatch(ctx, false);
            if (closed) {
                promise.tryFailure(new IllegalStateException("NetOptBatchZstdEncoder closed during flush"));
                return;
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
    }

    private void writeWithSessionCache(ChannelHandlerContext ctx, ByteBuf buf, ChannelPromise promise) {
        int rawBytes = buf.readableBytes();
        if (!config.batchEnabled()) {
            SessionCacheSender.LookupResult lookup = sessionCache.lookupOrAllocate(buf);
            recordCacheObserver(rawBytes, lookup);
            writeSingleDirectTagged(ctx, buf, rawBytes, lookup, promise);
            return;
        }

        // P0: 在执行任何可能触发同步回调重入的 flushBatch/drain 之前，严禁修改 sessionCache 槽位状态；
        // 先纯只读预测所需编码长度并排空旧批次，最后再执行 lookupOrAllocate 并立即写入当前批次或直发帧。
        PacketHash128.CacheKey key = sessionCache.hashIfEligible(buf);
        boolean inBundle = bundleTracker.isInBundle();
        while (true) {
            int predictedBytes = sessionCache.predictTaggedBatchBytes(key, rawBytes);
            // 超大单包（含 > 64 KB 未命中 STORE / 超 maxEntryBytes 的 PLAIN）走直发分支，同样严格打 CacheTag；
            // 若为 > 64 KB 大包的 REF 命中，predictedBytes 仅 3-5 B，直接并入当前批次且不触发额外 flush
            if (!inBundle && predictedBytes > config.maxBatchBytes()) {
                if (!accumulator.isEmpty()) {
                    drainAccumulatorBeforeDirectWrite(ctx);
                    if (closed) {
                        promise.tryFailure(new IllegalStateException("NetOptBatchZstdEncoder closed during flush"));
                        return;
                    }
                    // 回调重入可能已改变缓存命中状态，重新评估
                    continue;
                }
                SessionCacheSender.LookupResult lookup = sessionCache.lookupOrAllocate(key, rawBytes);
                recordCacheObserver(rawBytes, lookup);
                writeSingleDirectTagged(ctx, buf, rawBytes, lookup, promise);
                return;
            }

            if (!accumulator.isEmpty() && !accumulator.canFitEncodedBytes(predictedBytes)) {
                if (!inBundle || accumulator.bufferedWireBytes() + predictedBytes > config.maxBatchBytes() * 4) {
                    flushBatch(ctx, false);
                    if (closed) {
                        promise.tryFailure(new IllegalStateException("NetOptBatchZstdEncoder closed during flush"));
                        return;
                    }
                    continue;
                }
            }
            break;
        }

        SessionCacheSender.LookupResult lookup = sessionCache.lookupOrAllocate(key, rawBytes);
        recordCacheObserver(rawBytes, lookup);

        switch (lookup.tag()) {
            case NetOptConstants.CACHE_TAG_PLAIN -> accumulator.appendPlainTagged(buf);
            case NetOptConstants.CACHE_TAG_REF -> accumulator.appendRefTagged(lookup.slotId(), rawBytes);
            case NetOptConstants.CACHE_TAG_STORE -> {
                for (int evictedSlot : lookup.evictedSlots()) {
                    accumulator.appendEvictTagged(evictedSlot);
                }
                accumulator.appendStoreTagged(lookup.slotId(), buf);
                batchMutatedCache = true;
            }
            default -> throw new IllegalStateException("Unexpected lookup tag: " + lookup.tag());
        }

        if (!promise.isVoid()) {
            pendingPromises.add(promise);
        }

        int softLimit = config.flushThresholdBytes();
        if (!inBundle && accumulator.bufferedWireBytes() >= softLimit) {
            flushBatch(ctx, true);
        } else {
            ensureTimerScheduled(ctx);
        }
    }

    private void recordCacheObserver(int rawBytes, SessionCacheSender.LookupResult lookup) {
        if (lookup.isHit()) {
            observer.onS2cCacheEvent(rawBytes, true, false, 0, true);
        } else if (lookup.isStore()) {
            observer.onS2cCacheEvent(rawBytes, false, true, lookup.evictedSlots().length, true);
        }
    }

    private void writeLargePacket(ChannelHandlerContext ctx, ByteBuf buf, ChannelPromise promise) {
        int rawBytes = buf.readableBytes();
        byte flags = NetOptConstants.FLAG_LARGE_FRAME;

        ByteBuf body = null;
        ByteBuf payloadToWrite = null;
        ByteBuf outFrame = null;
        int chunkCount = 0;
        int hitChunks = 0;
        int storeChunks = 0;
        int evictedTotal = 0;
        boolean stateful = false;

        try {
            if (sessionCache != null) {
                flags |= NetOptConstants.FLAG_CACHE_TAGGED;
                int initialCap = Math.min(Math.max(rawBytes + 64, 256), config.maxFrameBytes());
                body = ctx.alloc().directBuffer(initialCap);

                if (cdcChunker != null) {
                    int pos = buf.readerIndex();
                    int end = buf.writerIndex();
                    while (pos < end) {
                        int cut = cdcChunker.nextCut(buf, pos, end);
                        int chunkLen = cut - pos;
                        ByteBuf slice = buf.slice(pos, chunkLen);
                        SessionCacheSender.LookupResult res = sessionCache.lookupOrAllocate(slice);
                        if (res.isStore() || res.evictedSlots().length > 0) {
                            stateful = true;
                        }
                        chunkCount++;
                        for (int evSlot : res.evictedSlots()) {
                            VarIntCodec.write(body, (evSlot << 2) | NetOptConstants.LARGE_TOKEN_EVICT);
                            evictedTotal++;
                        }
                        if (res.isHit()) {
                            VarIntCodec.write(body, (res.slotId() << 2) | NetOptConstants.LARGE_TOKEN_REF);
                            hitChunks++;
                            observer.onS2cCacheEvent(chunkLen, true, false, 0, true);
                        } else if (res.isStore()) {
                            VarIntCodec.write(body, (res.slotId() << 2) | NetOptConstants.LARGE_TOKEN_STORE);
                            VarIntCodec.write(body, chunkLen);
                            body.writeBytes(buf, pos, chunkLen);
                            storeChunks++;
                            observer.onS2cCacheEvent(chunkLen, false, true, res.evictedSlots().length, true);
                        } else {
                            VarIntCodec.write(body, NetOptConstants.LARGE_TOKEN_PLAIN);
                            VarIntCodec.write(body, chunkLen);
                            body.writeBytes(buf, pos, chunkLen);
                        }
                        pos = cut;
                    }
                } else {
                    SessionCacheSender.LookupResult res = sessionCache.lookupOrAllocate(buf);
                    if (res.isStore() || res.evictedSlots().length > 0) {
                        stateful = true;
                    }
                    chunkCount = 1;
                    for (int evSlot : res.evictedSlots()) {
                        VarIntCodec.write(body, (evSlot << 2) | NetOptConstants.LARGE_TOKEN_EVICT);
                        evictedTotal++;
                    }
                    if (res.isHit()) {
                        VarIntCodec.write(body, (res.slotId() << 2) | NetOptConstants.LARGE_TOKEN_REF);
                        hitChunks = 1;
                        observer.onS2cCacheEvent(rawBytes, true, false, 0, true);
                    } else if (res.isStore()) {
                        VarIntCodec.write(body, (res.slotId() << 2) | NetOptConstants.LARGE_TOKEN_STORE);
                        VarIntCodec.write(body, rawBytes);
                        body.writeBytes(buf, buf.readerIndex(), rawBytes);
                        storeChunks = 1;
                        observer.onS2cCacheEvent(rawBytes, false, true, res.evictedSlots().length, true);
                    } else {
                        VarIntCodec.write(body, NetOptConstants.LARGE_TOKEN_PLAIN);
                        VarIntCodec.write(body, rawBytes);
                        body.writeBytes(buf, buf.readerIndex(), rawBytes);
                    }
                }
            } else {
                body = buf.retainedSlice();
                chunkCount = 1;
            }

            if (largeZstd != null && body.readableBytes() >= config.s2cCompressThreshold()) {
                stateful = true;
                payloadToWrite = largeZstd.compress(ctx.alloc(), body);
                flags |= NetOptConstants.FLAG_COMPRESSED;
            } else {
                payloadToWrite = body.retain();
            }

            int frameLen = 1 + payloadToWrite.readableBytes();
            int varIntLen = VarIntCodec.encodedSize(frameLen);
            outFrame = ctx.alloc().directBuffer(varIntLen + frameLen);
            VarIntCodec.write(outFrame, frameLen);
            outFrame.writeByte(flags);
            outFrame.writeBytes(payloadToWrite);

            int wireBytes = outFrame.readableBytes();
            observer.onS2cFrame(rawBytes, wireBytes, 1, 1);
            observer.onS2cLargePacket(rawBytes, wireBytes, chunkCount, hitChunks, storeChunks, evictedTotal);

            ChannelPromise writePromise = guardStatefulWrite(ctx, promise, stateful);

            // Release temporary buffers before ctx.write* so synchronous re-entrant callbacks see clean state
            payloadToWrite.release();
            payloadToWrite = null;
            body.release();
            body = null;

            ByteBuf frameToSend = outFrame;
            outFrame = null;
            if (bundleTracker.isInBundle()) {
                pendingBundleFlush = true;
                ctx.write(frameToSend, writePromise);
            } else {
                ctx.writeAndFlush(frameToSend, writePromise);
            }
        } catch (Throwable t) {
            if (stateful && ctx.channel().isOpen()) {
                ctx.close();
            }
            throw t;
        } finally {
            if (outFrame != null) {
                outFrame.release();
            }
            if (payloadToWrite != null) {
                payloadToWrite.release();
            }
            if (body != null) {
                body.release();
            }
        }
    }

    private void drainAccumulatorBeforeDirectWrite(ChannelHandlerContext ctx) {
        while (!closed && accumulator != null && !accumulator.isEmpty()) {
            flushBatch(ctx, false);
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
        if ((config.flushOnChannelFlush() || immediateFlushMode)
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
                boolean hadPendingBundle = pendingBundleFlush;
                pendingBundleFlush = false;
                if (accumulator != null && !accumulator.isEmpty()
                        && (hadPendingBundle || accumulator.bufferedWireBytes() >= config.flushThresholdBytes())) {
                    flushBatch(ctx, shouldFlush || hadPendingBundle);
                } else if (hadPendingBundle) {
                    ctx.flush();
                } else {
                    ensureTimerScheduled(ctx);
                }
                promise.trySuccess();
            }
        }
    }

    private void performWindowReset(ChannelHandlerContext ctx, ChannelPromise promise, boolean flushNow) {
        drainAccumulatorBeforeDirectWrite(ctx);
        if (closed) {
            promise.tryFailure(new IllegalStateException("NetOptBatchZstdEncoder already closed"));
            return;
        }
        bundleTracker.reset();
        pendingBundleFlush = false;
        if (zstd != null) {
            zstd.resetCompressor();
        }
        if (largeZstd != null) {
            largeZstd.resetCompressor();
        }
        // 切服重置 Zstd 滑动窗口与会话缓存解耦：刻意保留 sessionCache，跨服切换后立即可命中
        ByteBuf resetFrame = ctx.alloc().directBuffer(2);
        VarIntCodec.write(resetFrame, 1);
        resetFrame.writeByte(NetOptConstants.FLAG_RESET_DICT);
        ChannelPromise writePromise = guardStatefulWrite(ctx, promise, true);
        if (flushNow) {
            ctx.writeAndFlush(resetFrame, writePromise);
        } else {
            ctx.write(resetFrame, writePromise);
        }
    }

    private void performCacheClear(ChannelHandlerContext ctx, ChannelPromise promise, boolean flushNow) {
        drainAccumulatorBeforeDirectWrite(ctx);
        if (closed) {
            promise.tryFailure(new IllegalStateException("NetOptBatchZstdEncoder already closed"));
            return;
        }
        if (sessionCache != null) {
            sessionCache.clear();
        }
        ByteBuf clearFrame = ctx.alloc().directBuffer(3);
        VarIntCodec.write(clearFrame, 2);
        clearFrame.writeByte(NetOptConstants.FLAG_CACHE_TAGGED);
        clearFrame.writeByte(NetOptConstants.CACHE_TAG_CLEAR);
        ChannelPromise writePromise = guardStatefulWrite(ctx, promise, true);
        if (flushNow) {
            ctx.writeAndFlush(clearFrame, writePromise);
        } else {
            ctx.write(clearFrame, writePromise);
        }
    }

    private void writeSingleDirect(ChannelHandlerContext ctx, ByteBuf buf, ChannelPromise promise) {
        int rawBytes = buf.readableBytes();
        byte flags = NetOptConstants.FLAG_NONE;
        ByteBuf payloadToWrite = null;
        ByteBuf outFrame = null;
        boolean stateful = false;
        try {
            if (zstd != null && rawBytes >= config.s2cCompressThreshold()) {
                stateful = true;
                payloadToWrite = zstd.compress(ctx.alloc(), buf);
                flags |= NetOptConstants.FLAG_COMPRESSED;
            } else {
                payloadToWrite = buf.retain();
            }

            int frameLen = 1 + payloadToWrite.readableBytes();
            int varIntLen = VarIntCodec.encodedSize(frameLen);
            outFrame = ctx.alloc().directBuffer(varIntLen + frameLen);
            VarIntCodec.write(outFrame, frameLen);
            outFrame.writeByte(flags);
            outFrame.writeBytes(payloadToWrite);

            int wireBytes = outFrame.readableBytes();
            observer.onS2cFrame(rawBytes, wireBytes, 1, 1);

            ChannelPromise writePromise = guardStatefulWrite(ctx, promise, stateful);

            ReferenceCountUtil.release(payloadToWrite);
            payloadToWrite = null;

            ByteBuf frameToSend = outFrame;
            outFrame = null;
            if (bundleTracker.isInBundle()) {
                pendingBundleFlush = true;
                ctx.write(frameToSend, writePromise);
            } else {
                ctx.writeAndFlush(frameToSend, writePromise);
            }
        } catch (Throwable t) {
            if (stateful && ctx.channel().isOpen()) {
                ctx.close();
            }
            throw t;
        } finally {
            if (outFrame != null) {
                outFrame.release();
            }
            if (payloadToWrite != null) {
                ReferenceCountUtil.release(payloadToWrite);
            }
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
        boolean stateful = lookup.isStore() || lookup.evictedSlots().length > 0;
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
                stateful = true;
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

            ChannelPromise writePromise = guardStatefulWrite(ctx, promise, stateful);

            payloadToWrite.release();
            payloadToWrite = null;
            tagged.release();
            tagged = null;

            ByteBuf frameToSend = outFrame;
            outFrame = null;
            if (bundleTracker.isInBundle()) {
                pendingBundleFlush = true;
                ctx.write(frameToSend, writePromise);
            } else {
                ctx.writeAndFlush(frameToSend, writePromise);
            }
        } catch (Throwable t) {
            if (stateful && ctx.channel().isOpen()) {
                ctx.close();
            }
            throw t;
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
        boolean retired = false;
        ChannelPromise writePromise = null;
        boolean stateful = batchMutatedCache;
        try {
            ByteBuf payload = drained.payload();
            int rawBytes = drained.rawBytes();
            int payloadLen = payload.readableBytes();

            byte flags = NetOptConstants.FLAG_NONE;
            if (drained.batch()) {
                flags |= NetOptConstants.FLAG_BATCH;
            }
            if (sessionCache != null && !config.largePacket().enabled()) {
                flags |= NetOptConstants.FLAG_CACHE_TAGGED;
            }

            ByteBuf finalPayload;
            if (zstd != null && payloadLen >= config.s2cCompressThreshold()) {
                stateful = true;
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
            writePromise = guardStatefulWrite(ctx, batchPromise, stateful);

            // P0: 在 ctx.write* 可能同步触发写完成回调重入 write() 之前退役旧批次状态，防止新写入数据被外层 finally 清空
            accumulator.clear();
            pendingPromises.clear();
            batchMutatedCache = false;
            retired = true;

            if (compressed != null) {
                compressed.release();
                compressed = null;
            }

            ByteBuf frameToSend = outFrame;
            outFrame = null;
            if (callCtxFlush) {
                ctx.writeAndFlush(frameToSend, writePromise);
            } else {
                ctx.write(frameToSend, writePromise);
            }
        } catch (Throwable t) {
            failure = t;
            if (!retired) {
                failPendingPromises(t);
            } else if (writePromise != null) {
                writePromise.tryFailure(t);
            }
            if (stateful && ctx.channel().isOpen()) {
                ctx.close();
            }
        } finally {
            if (outFrame != null) {
                outFrame.release();
            }
            if (compressed != null) {
                compressed.release();
            }
            if (!retired) {
                accumulator.clear();
                pendingPromises.clear();
                batchMutatedCache = false;
            }
        }
        if (failure != null) {
            ctx.fireExceptionCaught(failure);
        }
    }

    /**
     * 当本帧修改了有状态的 Zstd 压缩上下文或会话缓存状态时，监听写出结果：
     * 一旦写出失败且通道仍开启则<b>先</b>立即关闭通道（防止调用方在失败监听器中同步重入写入已失步的流），
     * 再将结果透传给上游 {@code promise}。
     */
    private static ChannelPromise guardStatefulWrite(
            ChannelHandlerContext ctx,
            ChannelPromise promise,
            boolean statefulMutation
    ) {
        if (!statefulMutation) {
            return promise;
        }
        ChannelPromise guarded = ctx.newPromise();
        guarded.addListener(future -> {
            if (future.isSuccess()) {
                if (!promise.isVoid()) {
                    promise.trySuccess();
                }
            } else {
                if (ctx.channel().isOpen()) {
                    ctx.close();
                }
                if (!promise.isVoid()) {
                    promise.tryFailure(future.cause());
                }
            }
        });
        return guarded;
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
        if (flushTimer != null || closed) {
            return;
        }
        int delayMs = adaptiveFlushController.nextFlushDelayMs();
        if (delayMs <= 0) {
            return;
        }
        flushTimer = ctx.executor().schedule(() -> {
            flushTimer = null;
            if (!closed && accumulator != null && !accumulator.isEmpty() && !bundleTracker.isInBundle()) {
                flushBatch(ctx, true);
            } else if (!closed && accumulator != null && !accumulator.isEmpty()) {
                ensureTimerScheduled(ctx);
            }
        }, delayMs, TimeUnit.MILLISECONDS);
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
        batchMutatedCache = false;
        pendingBundleFlush = false;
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
        ZstdStreamContext lz = this.largeZstd;
        this.largeZstd = null;
        if (lz != null) {
            lz.close();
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

    public int currentLargeCompressionLevel() {
        return largeZstd != null ? largeZstd.getCurrentLevel() : config.largePacket().compressionLevel();
    }

    public int currentFlushIntervalMs() {
        return adaptiveFlushController.currentFlushIntervalMs();
    }

    public boolean isSessionCacheEnabled() {
        return sessionCache != null;
    }

    public boolean isLargeSplitEnabled() {
        return config.largePacket().enabled();
    }

    public int sessionCacheUsedBytes() {
        return sessionCache == null ? 0 : sessionCache.usedBytes();
    }

    public int sessionCacheEntryCount() {
        return sessionCache == null ? 0 : sessionCache.entryCount();
    }
}
