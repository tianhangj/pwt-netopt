package pwt.netopt.fabric;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import net.minecraft.SharedConstants;
import net.minecraft.network.FriendlyByteBuf;
import net.minecraft.network.codec.StreamCodec;
import net.minecraft.server.Bootstrap;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.protocol.NegotiateParamsPayload;
import pwt.netopt.core.protocol.NegotiatePayload;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.core.protocol.VarIntCodec;
import pwt.netopt.fabric.network.NetOptPayloads;

import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 验证 Fabric CONFIGURATION 阶段自定义载荷 {@link StreamCodec} 的跨版本严格零多余字节兼容性（对应复审 Check.java）：
 * <ul>
 *   <li>新版服务端发送的 {@code pwt_netopt:negotiate_v1} 严格保持 6 字节，可被 678267f / cff4468 / 新版解码器消费且剩余 0 字节；</li>
 *   <li>新版客户端 {@link NetOptPayloads.NegotiateCustomPayload#STREAM_CODEC} 同时兼容旧版 cff4468 服务端发出的 17 字节内联载荷且剩余 0 字节；</li>
 *   <li>版本化扩展参数通道 {@code pwt_netopt:params_v2}（{@link NetOptPayloads.ParamsV2CustomPayload#STREAM_CODEC}）完整往返且剩余 0 字节。</li>
 * </ul>
 */
class HandshakePacketDecoderCompatTest {

    @BeforeAll
    static void bootstrapMinecraft() {
        SharedConstants.tryDetectVersion();
        Bootstrap.bootStrap();
    }

    @Test
    void negotiateV1StaysSixBytesAndDecodesCleanlyAlongsideLegacy17ByteAndParamsV2() {
        // 1. 新版默认全特性（缓存 + 大包分流 + CDC + EXT_PARAMS）生成的 negotiate_v1 必须严格为 6 字节
        NegotiatePayload currentNeg = NegotiatePayload.create(
                true,
                NetOptConstants.DEFAULT_WINDOW_LOG,
                NetOptConstants.DEFAULT_MAX_BATCH_BYTES,
                NetOptCodecConfig.SessionCacheConfig.DEFAULT_CDC,
                NetOptCodecConfig.LargePacketConfig.DEFAULT
        );
        byte[] currentNegBytes = encodeExact(
                NetOptPayloads.NegotiateCustomPayload.STREAM_CODEC,
                new NetOptPayloads.NegotiateCustomPayload(currentNeg)
        );
        assertEquals(6, currentNegBytes.length, "Default negotiate_v1 wire payload must stay 6 bytes");

        // 用新版 Fabric StreamCodec 严格解码（断言消费全部字节，模拟 MC PacketDecoder 零多余字节约束）
        NetOptPayloads.NegotiateCustomPayload decodedCurrent = decodeExact(
                NetOptPayloads.NegotiateCustomPayload.STREAM_CODEC, currentNegBytes);
        assertEquals(NetOptConstants.CAP_ALL, decodedCurrent.payload().caps());
        assertEquals(20, decodedCurrent.payload().windowLog());
        assertEquals(65536, decodedCurrent.payload().maxBatchBytes());

        // 模拟 678267f 客户端精确读取 6 字节前缀，确保剩余 0 字节（不会触发 Minecraft PacketDecoder 的 found N bytes extra）
        ByteBuf strictV1Buf = Unpooled.wrappedBuffer(currentNegBytes);
        try {
            assertEquals(1, VarIntCodec.read(strictV1Buf));
            byte caps = strictV1Buf.readByte();
            assertEquals(NetOptConstants.CAP_V1_ALL, (byte) (caps & NetOptConstants.CAP_V1_ALL));
            assertEquals(20, strictV1Buf.readByte());
            assertEquals(65536, VarIntCodec.read(strictV1Buf));
            assertEquals(0, strictV1Buf.readableBytes(), "678267f decoder must consume all bytes with 0 extra");
        } finally {
            strictV1Buf.release();
        }

        // 2. 兼容旧版 cff4468 服务端发出的 17 字节 negotiate_v1（复审 Check.java 中的固定样例）
        byte[] legacy17Bytes = HexFormat.of().parseHex("0107148080048010808080108020808020");
        NetOptPayloads.NegotiateCustomPayload decodedLegacy17 = decodeExact(
                NetOptPayloads.NegotiateCustomPayload.STREAM_CODEC, legacy17Bytes);
        NegotiatePayload parsedLegacy17 = decodedLegacy17.payload();
        assertEquals(NetOptConstants.CAP_V2_ALL, parsedLegacy17.caps());
        assertTrue(parsedLegacy17.supportsSessionCache());
        assertFalse(parsedLegacy17.supportsExtParams());
        assertEquals(2048, parsedLegacy17.sessionCache().maxSlots());
        assertEquals(32 * 1024 * 1024, parsedLegacy17.sessionCache().maxCacheBytes());

        // 3. 验证新版 pwt_netopt:params_v2 载荷经 Fabric StreamCodec 严格零多余字节往返
        NegotiateParamsPayload params = new NegotiateParamsPayload(
                NetOptConstants.PROTOCOL_VERSION,
                NetOptConstants.CAP_ALL,
                NetOptCodecConfig.SessionCacheConfig.DEFAULT_CDC,
                (byte) 21
        );
        byte[] paramsBytes = encodeExact(
                NetOptPayloads.ParamsV2CustomPayload.STREAM_CODEC,
                new NetOptPayloads.ParamsV2CustomPayload(params)
        );
        NetOptPayloads.ParamsV2CustomPayload decodedParams = decodeExact(
                NetOptPayloads.ParamsV2CustomPayload.STREAM_CODEC, paramsBytes);
        assertEquals(params, decodedParams.payload());
        assertEquals(16384, decodedParams.payload().sessionCache().maxSlots());
        assertEquals(256, decodedParams.payload().sessionCache().minEntryBytes());
        assertEquals((byte) 21, decodedParams.payload().largeWindowLog());
    }

    private static <T> byte[] encodeExact(StreamCodec<FriendlyByteBuf, T> codec, T value) {
        FriendlyByteBuf buf = new FriendlyByteBuf(Unpooled.buffer());
        try {
            codec.encode(buf, value);
            byte[] out = new byte[buf.readableBytes()];
            buf.readBytes(out);
            return out;
        } finally {
            buf.release();
        }
    }

    private static <T> T decodeExact(StreamCodec<FriendlyByteBuf, T> codec, byte[] wire) {
        FriendlyByteBuf buf = new FriendlyByteBuf(Unpooled.wrappedBuffer(wire));
        try {
            T decoded = codec.decode(buf);
            assertEquals(0, buf.readableBytes(),
                    "Minecraft PacketDecoder forbids trailing unread bytes in CustomPacketPayload");
            return decoded;
        } finally {
            buf.release();
        }
    }
}
