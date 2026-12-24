package pwt.netopt.core.codec;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.CorruptedFrameException;
import io.netty.util.ReferenceCountUtil;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.core.protocol.VarIntCodec;

import java.util.List;

/**
 * {@code NetOptFrame} 解码器：
 * <pre>
 * [VarInt frameLen][byte flags][payload (frameLen - 1 bytes)]
 * </pre>
 * <ul>
 *   <li>支持 {@code FLAG_RESET_DICT (0x04)} 空同步帧或携带数据的重置帧；</li>
 *   <li>支持 {@code FLAG_COMPRESSED (0x01)} 流式 Zstd 解压；</li>
 *   <li>支持 {@code FLAG_BATCH (0x02)} 批帧拆分并逐个向后递交独立 {@link ByteBuf}；</li>
 *   <li>严格配对释放所有中间缓冲，并在 {@code channelInactive}/{@code handlerRemoved} 幂等释放原生 Zstd 上下文。</li>
 * </ul>
 */
public class NetOptFrameDecoder extends ByteToMessageDecoder {
    private final NetOptCodecConfig config;
    private final boolean c2sDirection;
    private final TrafficObserver observer;
    private ZstdStreamContext zstd;

    public NetOptFrameDecoder(NetOptCodecConfig config, boolean c2sDirection) {
        this(config, c2sDirection, TrafficObserver.NOOP);
    }

    public NetOptFrameDecoder(NetOptCodecConfig config, boolean c2sDirection, TrafficObserver observer) {
        this.config = config;
        this.c2sDirection = c2sDirection;
        this.observer = observer != null ? observer : TrafficObserver.NOOP;
        this.zstd = config.zstdEnabled() ? ZstdStreamContext.forDecoder(config) : null;
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        while (in.isReadable()) {
            in.markReaderIndex();
            int frameLen = VarIntCodec.tryReadLength(in);
            if (frameLen < 0) {
                return;
            }
            in.resetReaderIndex();
            int varIntLen = VarIntCodec.encodedSize(frameLen);

            if (frameLen < 1 || frameLen > config.maxFrameBytes()) {
                throw new CorruptedFrameException("Invalid NetOpt frame length: " + frameLen);
            }
            if (in.readableBytes() < varIntLen + frameLen) {
                return;
            }

            // 消费 frameLen VarInt + flags + payload
            in.skipBytes(varIntLen);
            byte flags = in.readByte();
            int payloadLen = frameLen - 1;
            int wireBytes = varIntLen + frameLen;

            boolean resetDict = (flags & NetOptConstants.FLAG_RESET_DICT) != 0;
            boolean compressed = (flags & NetOptConstants.FLAG_COMPRESSED) != 0;
            boolean batch = (flags & NetOptConstants.FLAG_BATCH) != 0;

            if (resetDict && zstd != null) {
                zstd.resetDecompressor();
            }

            if (payloadLen == 0) {
                // 空同步帧（典型用途：切服 RESET_DICT）
                if (!resetDict) {
                    throw new CorruptedFrameException("Empty NetOpt payload without FLAG_RESET_DICT");
                }
                continue;
            }

            ByteBuf rawPayload = null;
            boolean ownsRawPayload = false;
            try {
                if (compressed) {
                    if (zstd == null) {
                        throw new CorruptedFrameException("Received FLAG_COMPRESSED frame while Zstd is disabled");
                    }
                    ByteBuf compressedSlice = in.readSlice(payloadLen);
                    rawPayload = zstd.decompress(ctx.alloc(), compressedSlice);
                    ownsRawPayload = true;
                } else {
                    rawPayload = in.readRetainedSlice(payloadLen);
                    ownsRawPayload = true;
                }

                int rawBytes = rawPayload.readableBytes();
                int packetCount;
                if (batch) {
                    packetCount = splitBatch(rawPayload, out);
                } else {
                    out.add(rawPayload.retain());
                    packetCount = 1;
                }

                if (c2sDirection) {
                    observer.onC2sFrame(rawBytes, wireBytes, packetCount);
                } else {
                    observer.onS2cFrame(rawBytes, wireBytes, packetCount, 1);
                }
            } finally {
                if (ownsRawPayload && rawPayload != null) {
                    ReferenceCountUtil.release(rawPayload);
                }
            }
        }
    }

    private int splitBatch(ByteBuf batchBuf, List<Object> out) {
        int count = 0;
        int startOutSize = out.size();
        try {
            while (batchBuf.isReadable()) {
                int subLen = VarIntCodec.read(batchBuf);
                if (subLen < 0 || subLen > batchBuf.readableBytes()) {
                    throw new CorruptedFrameException(
                            "Invalid batch sub-packet length: " + subLen + " (remaining=" + batchBuf.readableBytes() + ")");
                }
                if (subLen > config.maxFrameBytes()) {
                    throw new CorruptedFrameException("Batch sub-packet exceeds maxFrameBytes: " + subLen);
                }
                out.add(batchBuf.readRetainedSlice(subLen));
                count++;
            }
            return count;
        } catch (Throwable t) {
            // 解包异常时释放本批已加入 out 的切片，杜绝 ByteBuf 泄漏
            for (int i = out.size() - 1; i >= startOutSize; i--) {
                ReferenceCountUtil.release(out.remove(i));
            }
            throw t;
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        closeZstd();
        super.channelInactive(ctx);
    }

    @Override
    protected void handlerRemoved0(ChannelHandlerContext ctx) throws Exception {
        closeZstd();
        super.handlerRemoved0(ctx);
    }

    public void close() {
        closeZstd();
    }

    private void closeZstd() {
        ZstdStreamContext z = this.zstd;
        this.zstd = null;
        if (z != null) {
            z.close();
        }
    }
}
