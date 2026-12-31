package pwt.netopt.core.codec;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.util.ReferenceCountUtil;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.core.protocol.NetOptSignal;
import pwt.netopt.core.protocol.VarIntCodec;

/**
 * 单包零合批直通编码器（主要用于 C2S 上行或仅启用 Zstd 单包流模式）。
 * <ul>
 *   <li>{@code < compressThreshold}（C2S 默认 256 B）：{@code flags = 0x00} 明文直通；</li>
 *   <li>{@code >= compressThreshold}：流式 Zstd 压缩并保持连接级滑动窗口；</li>
 *   <li>支持 {@link NetOptSignal#RESET_WINDOW} 发送空重置帧并重置压缩器。</li>
 * </ul>
 */
public class NetOptSingleFrameEncoder extends ChannelDuplexHandler {
    private final NetOptCodecConfig config;
    private final boolean c2sDirection;
    private final int compressThreshold;
    private final TrafficObserver observer;
    private ZstdStreamContext zstd;
    private boolean pendingReset;

    public NetOptSingleFrameEncoder(NetOptCodecConfig config, boolean c2sDirection) {
        this(config, c2sDirection, TrafficObserver.NOOP);
    }

    public NetOptSingleFrameEncoder(NetOptCodecConfig config, boolean c2sDirection, TrafficObserver observer) {
        this.config = config;
        this.c2sDirection = c2sDirection;
        this.compressThreshold = c2sDirection ? config.c2sCompressThreshold() : config.s2cCompressThreshold();
        this.observer = observer != null ? observer : TrafficObserver.NOOP;
        this.zstd = config.zstdEnabled() ? ZstdStreamContext.forEncoder(config) : null;
    }

    public void scheduleReset() {
        this.pendingReset = true;
    }

    @Override
    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
        if (msg instanceof NetOptSignal signal) {
            if (signal == NetOptSignal.RESET_WINDOW) {
                writeResetFrame(ctx, promise);
            } else {
                promise.trySuccess();
            }
            return;
        }
        if (!(msg instanceof ByteBuf buf)) {
            ctx.write(msg, promise);
            return;
        }

        try {
            int rawBytes = buf.readableBytes();
            boolean useReset = pendingReset;
            if (useReset) {
                pendingReset = false;
                if (zstd != null) {
                    zstd.resetCompressor();
                }
            }

            boolean shouldCompress = zstd != null && rawBytes >= compressThreshold;
            byte flags = NetOptConstants.FLAG_NONE;
            if (useReset) flags |= NetOptConstants.FLAG_RESET_DICT;

            ByteBuf payloadToWrite;
            boolean ownsPayload;
            if (shouldCompress) {
                payloadToWrite = zstd.compress(ctx.alloc(), buf);
                ownsPayload = true;
                flags |= NetOptConstants.FLAG_COMPRESSED;
            } else {
                payloadToWrite = buf.retain();
                ownsPayload = true;
            }

            ByteBuf outFrame = null;
            boolean stateful = shouldCompress || useReset;
            try {
                int frameLen = 1 + payloadToWrite.readableBytes();
                int varIntLen = VarIntCodec.encodedSize(frameLen);
                outFrame = ctx.alloc().directBuffer(varIntLen + frameLen);
                VarIntCodec.write(outFrame, frameLen);
                outFrame.writeByte(flags);
                outFrame.writeBytes(payloadToWrite);

                int wireBytes = outFrame.readableBytes();
                if (c2sDirection) {
                    observer.onC2sFrame(rawBytes, wireBytes, 1);
                } else {
                    observer.onS2cFrame(rawBytes, wireBytes, 1, 1);
                }
                if (ownsPayload) {
                    ReferenceCountUtil.release(payloadToWrite);
                    payloadToWrite = null;
                    ownsPayload = false;
                }
                ChannelPromise writePromise = guardStatefulWrite(ctx, promise, stateful);
                ByteBuf frameToSend = outFrame;
                outFrame = null;
                ctx.write(frameToSend, writePromise);
            } catch (Throwable t) {
                if (stateful && ctx.channel().isOpen()) {
                    ctx.close();
                }
                throw t;
            } finally {
                if (outFrame != null) {
                    outFrame.release();
                }
                if (ownsPayload && payloadToWrite != null) {
                    ReferenceCountUtil.release(payloadToWrite);
                }
            }
        } catch (Throwable t) {
            promise.tryFailure(t);
        } finally {
            ReferenceCountUtil.release(buf);
        }
    }

    private void writeResetFrame(ChannelHandlerContext ctx, ChannelPromise promise) {
        if (zstd != null) {
            zstd.resetCompressor();
        }
        ByteBuf out = ctx.alloc().directBuffer(2);
        VarIntCodec.write(out, 1);
        out.writeByte(NetOptConstants.FLAG_RESET_DICT);
        ctx.writeAndFlush(out, guardStatefulWrite(ctx, promise, true));
    }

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

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        closeZstd();
        super.channelInactive(ctx);
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) throws Exception {
        closeZstd();
        super.handlerRemoved(ctx);
    }

    private void closeZstd() {
        ZstdStreamContext z = this.zstd;
        this.zstd = null;
        if (z != null) {
            z.close();
        }
    }
}
