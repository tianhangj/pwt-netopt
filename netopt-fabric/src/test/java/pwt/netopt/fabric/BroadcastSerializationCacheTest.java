package pwt.netopt.fabric;

import com.mojang.authlib.GameProfile;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import net.minecraft.SharedConstants;
import net.minecraft.core.BlockPos;
import net.minecraft.core.RegistryAccess;
import net.minecraft.core.registries.BuiltInRegistries;
import net.minecraft.network.HandlerNames;
import net.minecraft.network.PacketEncoder;
import net.minecraft.network.ProtocolInfo;
import net.minecraft.network.RegistryFriendlyByteBuf;
import net.minecraft.network.chat.Component;
import net.minecraft.network.protocol.Packet;
import net.minecraft.network.protocol.common.ClientboundCustomPayloadPacket;
import net.minecraft.network.protocol.common.ClientboundDisconnectPacket;
import net.minecraft.network.protocol.common.ClientboundKeepAlivePacket;
import net.minecraft.network.protocol.configuration.ConfigurationProtocols;
import net.minecraft.network.protocol.game.ClientGamePacketListener;
import net.minecraft.network.protocol.game.ClientboundBlockEventPacket;
import net.minecraft.network.protocol.game.ClientboundBlockUpdatePacket;
import net.minecraft.network.protocol.game.ClientboundBundleDelimiterPacket;
import net.minecraft.network.protocol.game.ClientboundBundlePacket;
import net.minecraft.network.protocol.game.ClientboundContainerSetContentPacket;
import net.minecraft.network.protocol.game.ClientboundContainerSetSlotPacket;
import net.minecraft.network.protocol.game.ClientboundForgetLevelChunkPacket;
import net.minecraft.network.protocol.game.ClientboundLevelEventPacket;
import net.minecraft.network.protocol.game.ClientboundMoveEntityPacket;
import net.minecraft.network.protocol.game.ClientboundPlayerPositionPacket;
import net.minecraft.network.protocol.game.ClientboundRemoveEntitiesPacket;
import net.minecraft.network.protocol.game.ClientboundSetEntityMotionPacket;
import net.minecraft.network.protocol.game.ClientboundSetScorePacket;
import net.minecraft.network.protocol.game.ClientboundStartConfigurationPacket;
import net.minecraft.network.protocol.game.GameProtocols;
import net.minecraft.network.protocol.login.ClientboundLoginFinishedPacket;
import net.minecraft.network.protocol.login.LoginProtocols;
import net.minecraft.server.Bootstrap;
import net.minecraft.world.entity.PositionMoveRotation;
import net.minecraft.world.item.ItemStack;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.block.Blocks;
import net.minecraft.world.phys.Vec3;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import pwt.netopt.core.protocol.NegotiatePayload;
import pwt.netopt.fabric.network.ConnectionDuck;
import pwt.netopt.fabric.network.NetOptPayloads;
import pwt.netopt.fabric.server.AsyncSendQueue;
import pwt.netopt.fabric.server.BroadcastSerializationCache;
import pwt.netopt.fabric.server.FlushConsolidator;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 验证 {@link BroadcastSerializationCache}：
 * <ul>
 *   <li>2-Hit 晋升：跨 32 个独立 {@code CLIENTBOUND_TEMPLATE.bind(...)} 实例共享同一 {@code shareScope} 时，
 *       第 1 次跳过预编码、第 2 次编码 1 次、剩余 30 次零拷贝命中，且 32 路输出 100% 字节一致；</li>
 *   <li>单接收者唯一包零编码（{@code misses == 0, activeEntries == 0, activeBytes == 0}）；</li>
 *   <li>{@code shareScope == null}（模拟 ViaVersion）或不同 {@code shareScope}（不同注册表）严格拒绝复用（{@code skipsCodecMismatch}）；</li>
 *   <li>条数与堆外字节上限保护、Tick 末全量 {@code clearAndRelease()} 后 {@code refCnt == 0} 零泄漏；</li>
 *   <li>非白名单包、终止包、非 PLAY 阶段与非主线程调用绝对跳过。</li>
 * </ul>
 */
class BroadcastSerializationCacheTest {
    private static RegistryAccess sharedRegistry;
    private static ProtocolInfo<ClientGamePacketListener> playProtocol;
    private static ProtocolInfo<ClientGamePacketListener> secondPlayProtocol;

    @BeforeAll
    static void bootstrapMinecraft() {
        SharedConstants.tryDetectVersion();
        Bootstrap.bootStrap();
        sharedRegistry = RegistryAccess.fromRegistryOfRegistries(BuiltInRegistries.REGISTRY);
        playProtocol = GameProtocols.CLIENTBOUND_TEMPLATE.bind(RegistryFriendlyByteBuf.decorator(sharedRegistry));
        secondPlayProtocol = GameProtocols.CLIENTBOUND_TEMPLATE.bind(RegistryFriendlyByteBuf.decorator(sharedRegistry));
    }

    private static ByteBuf rootBuffer(ByteBuf buf) {
        ByteBuf cur = buf;
        while (cur.unwrap() != null) {
            cur = cur.unwrap();
        }
        return cur;
    }

    private static byte[] encodeVanilla(Packet<? super ClientGamePacketListener> packet) {
        ByteBuf buf = Unpooled.buffer();
        try {
            playProtocol.codec().encode(buf, packet);
            byte[] out = new byte[buf.readableBytes()];
            buf.readBytes(out);
            return out;
        } finally {
            buf.release();
        }
    }

    private static final class CaptureDownstream extends ChannelOutboundHandlerAdapter {
        final List<byte[]> captured = new ArrayList<>();

        @Override
        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
            if (msg instanceof ByteBuf buf) {
                try {
                    byte[] bytes = new byte[buf.readableBytes()];
                    buf.getBytes(buf.readerIndex(), bytes);
                    captured.add(bytes);
                } finally {
                    buf.release();
                }
                promise.trySuccess();
            } else {
                ctx.write(msg, promise);
            }
        }
    }

    private static ConnectionDuck simpleDuck(Channel ch, ProtocolInfo<?> proto) {
        return new ConnectionDuck() {
            @Override public Channel netopt$getChannel() { return ch; }
            @Override public ProtocolInfo<?> netopt$getOutboundProtocol() { return proto; }
            @Override public void netopt$directDoSendPacket(Packet<?> packet, ChannelFutureListener listener, boolean flush) {
                if (flush) ch.writeAndFlush(packet, ch.voidPromise());
                else ch.write(packet, ch.voidPromise());
            }
            @Override public AsyncSendQueue netopt$getOrCreateAsyncQueue() { return null; }
            @Override public AsyncSendQueue netopt$getAsyncQueue() { return null; }
            @Override public FlushConsolidator netopt$getOrCreateFlushConsolidator() { return null; }
            @Override public FlushConsolidator netopt$getFlushConsolidator() { return null; }
            @Override public void netopt$markNetOptActive() {}
            @Override public boolean netopt$isNetOptActive() { return false; }
        };
    }

    @Test
    void twoHitPromotionAcross32DistinctBoundProtocolsWithSameShareScopeMatchesVanillaBytes() {
        BroadcastSerializationCache cache = new BroadcastSerializationCache(2048, 16 * 1024 * 1024);
        cache.setMainThread(Thread.currentThread());

        List<Packet<? super ClientGamePacketListener>> broadcasts = List.of(
                new ClientboundSetEntityMotionPacket(42, new Vec3(0.12, -0.0784, 0.05)),
                new ClientboundMoveEntityPacket.Pos(42, (short) 16, (short) 0, (short) -8, true),
                new ClientboundBlockUpdatePacket(new BlockPos(10, 64, -20), Blocks.STONE.defaultBlockState()),
                new ClientboundBlockEventPacket(new BlockPos(10, 64, -20), Blocks.PISTON, 0, 1),
                new ClientboundLevelEventPacket(1000, new BlockPos(10, 64, -20), 0, false),
                new ClientboundRemoveEntitiesPacket(101, 102, 103),
                new ClientboundForgetLevelChunkPacket(new ChunkPos(3, -5)),
                new ClientboundSetScorePacket("PWT_Steve", "survival", 12345, Optional.of(Component.literal("Score")), Optional.empty())
        );

        int playerCount = 32;
        List<ProtocolInfo<ClientGamePacketListener>> protocols = new ArrayList<>(playerCount);
        List<EmbeddedChannel> channels = new ArrayList<>(playerCount);
        List<CaptureDownstream> captures = new ArrayList<>(playerCount);
        List<FlushConsolidator> consolidators = new ArrayList<>(playerCount);
        AtomicInteger encoderInvocations = new AtomicInteger();

        try {
            for (int i = 0; i < playerCount; i++) {
                // 模拟 MC 26.1.2 ServerConfigurationPacketListenerImpl 为每个连接独立 bind 出的 StreamCodec 实例
                ProtocolInfo<ClientGamePacketListener> perConnProtocol =
                        GameProtocols.CLIENTBOUND_TEMPLATE.bind(RegistryFriendlyByteBuf.decorator(sharedRegistry));
                protocols.add(perConnProtocol);

                CaptureDownstream cap = new CaptureDownstream();
                EmbeddedChannel ch = new EmbeddedChannel();
                ch.pipeline().addLast("capture", cap);
                ch.pipeline().addLast(HandlerNames.ENCODER, new PacketEncoder<>(perConnProtocol) {
                    @Override
                    protected void encode(ChannelHandlerContext ctx, Packet<ClientGamePacketListener> msg, ByteBuf out) throws Exception {
                        encoderInvocations.incrementAndGet();
                        super.encode(ctx, msg, out);
                    }
                });
                channels.add(ch);
                captures.add(cap);
                consolidators.add(new FlushConsolidator(simpleDuck(ch, perConnProtocol), 256));
            }
            // 确认确实为不同 StreamCodec 实例
            assertNotSame(protocols.get(0).codec(), protocols.get(1).codec());

            // 模拟同一 Server Tick 内向 32 名玩家广播全部 8 个包
            for (Packet<? super ClientGamePacketListener> pkt : broadcasts) {
                for (int i = 0; i < playerCount; i++) {
                    EmbeddedChannel ch = channels.get(i);
                    ByteBuf dup = cache.getOrEncode(pkt, PooledByteBufAllocator.DEFAULT, protocols.get(i), sharedRegistry);
                    if (i == 0) {
                        assertNull(dup, "1st recipient must skip pre-encoding (2-hit promotion sentinel)");
                        assertTrue(consolidators.get(i).sendPacket(ch, pkt, null, false));
                    } else {
                        assertNotNull(dup, "2nd+ recipient must promote/hit cache: " + pkt.getClass().getSimpleName());
                        assertTrue(consolidators.get(i).sendPreEncoded(ch, dup, null));
                    }
                }
            }
            FlushConsolidator.flushAllDirty();

            BroadcastSerializationCache.CacheStats stats = cache.stats();
            assertEquals(broadcasts.size(), stats.firstSeenSkips(), "1st seen per packet must record sentinel only");
            assertEquals(broadcasts.size(), stats.misses(), "2nd seen per packet must encode exactly once");
            assertEquals((long) broadcasts.size() * (playerCount - 2), stats.hits(),
                    "Remaining 30 connections per packet must hit cache");
            assertEquals(broadcasts.size(), encoderInvocations.get(),
                    "Only 1st recipient per packet should encode through PacketEncoder");
            assertEquals(broadcasts.size(), stats.activeEntries());
            assertTrue(stats.activeBytes() > 0);
            assertTrue(stats.totalEncodeNanos() >= 0);

            // 验证全部 32 名玩家收到的字节与原版 PacketEncoder 100% 字节级一致
            for (int pIdx = 0; pIdx < broadcasts.size(); pIdx++) {
                byte[] expected = encodeVanilla(broadcasts.get(pIdx));
                for (int cIdx = 0; cIdx < playerCount; cIdx++) {
                    assertArrayEquals(expected, captures.get(cIdx).captured.get(pIdx),
                            "Encoded bytes mismatch at packet=" + pIdx + " player=" + cIdx);
                }
            }
        } finally {
            cache.clearAndRelease();
            assertEquals(0, cache.activeEntries());
            assertEquals(0, cache.activeBytes());
            for (FlushConsolidator fc : consolidators) {
                fc.close();
            }
            for (EmbeddedChannel ch : channels) {
                ch.finishAndReleaseAll();
            }
        }
    }

    @Test
    void singleRecipientUniquePacketsIncurZeroEncodings() {
        BroadcastSerializationCache cache = new BroadcastSerializationCache(2048, 16 * 1024 * 1024);
        cache.setMainThread(Thread.currentThread());
        try {
            int count = 64;
            for (int i = 0; i < count; i++) {
                Packet<?> uniquePkt = new ClientboundMoveEntityPacket.Pos(5000 + i, (short) i, (short) 1, (short) -1, true);
                ByteBuf dup = cache.getOrEncode(uniquePkt, PooledByteBufAllocator.DEFAULT, playProtocol, sharedRegistry);
                assertNull(dup, "Single-recipient packet must not be pre-encoded on 1st sight");
            }
            BroadcastSerializationCache.CacheStats stats = cache.stats();
            assertEquals(count, stats.firstSeenSkips());
            assertEquals(0, stats.misses(), "Unique single-recipient packets must incur 0 encodings");
            assertEquals(0, stats.hits());
            assertEquals(0, stats.activeEntries());
            assertEquals(0, stats.activeBytes());
            assertEquals(0, stats.totalEncodeNanos());
            assertEquals(0, cache.activeEntries());
            assertEquals(0, cache.activeBytes());
        } finally {
            cache.clearAndRelease();
        }
    }

    @Test
    void nullOrDifferentShareScopeStrictlyRefusesReuse() {
        BroadcastSerializationCache cache = new BroadcastSerializationCache(2048, 16 * 1024 * 1024);
        cache.setMainThread(Thread.currentThread());
        Object otherScope = new Object();
        try {
            Packet<?> pktScoped = new ClientboundSetEntityMotionPacket(77, new Vec3(0.1, 0.2, 0.3));
            // 1st + 2nd under sharedRegistry -> promoted into cache
            assertNull(cache.getOrEncode(pktScoped, PooledByteBufAllocator.DEFAULT, playProtocol, sharedRegistry));
            ByteBuf encoded = cache.getOrEncode(pktScoped, PooledByteBufAllocator.DEFAULT, secondPlayProtocol, sharedRegistry);
            assertNotNull(encoded);
            encoded.release();

            // 模拟 ViaVersion 连接（shareScope == null）：严格拒绝复用
            assertNull(cache.getOrEncode(pktScoped, PooledByteBufAllocator.DEFAULT, secondPlayProtocol, null));
            assertNull(cache.getOrEncode(pktScoped, PooledByteBufAllocator.DEFAULT, playProtocol, null));
            // 模拟不同 RegistryAccess（不同 shareScope）：严格拒绝复用
            assertNull(cache.getOrEncode(pktScoped, PooledByteBufAllocator.DEFAULT, secondPlayProtocol, otherScope));
            assertEquals(3, cache.stats().skipsCodecMismatch());

            // 3 参（shareScope == null）严格退化为 codecIdentity ==
            Packet<?> pktUnscoped = new ClientboundMoveEntityPacket.Pos(88, (short) 1, (short) 2, (short) 3, true);
            assertNull(cache.getOrEncode(pktUnscoped, PooledByteBufAllocator.DEFAULT, playProtocol));
            ByteBuf sameCodecDup = cache.getOrEncode(pktUnscoped, PooledByteBufAllocator.DEFAULT, playProtocol);
            assertNotNull(sameCodecDup, "Same codec identity with null shareScope should promote on 2nd hit");
            sameCodecDup.release();
            assertNull(cache.getOrEncode(pktUnscoped, PooledByteBufAllocator.DEFAULT, secondPlayProtocol),
                    "Different StreamCodec instance with null shareScope must refuse reuse");
            assertEquals(4, cache.stats().skipsCodecMismatch());
        } finally {
            cache.clearAndRelease();
        }
    }

    @Test
    void enforcesMaxEntriesAndMaxBytesCapsAndReleasesAllBuffersAtTickEnd() {
        // 1. 条数上限保护（2-Hit 晋升：每个包第 1 次记哨兵，第 2 次编码入缓存）
        BroadcastSerializationCache entryLimited = new BroadcastSerializationCache(3, 1024 * 1024);
        entryLimited.setMainThread(Thread.currentThread());
        List<ByteBuf> heldDups = new ArrayList<>();
        try {
            for (int i = 0; i < 5; i++) {
                Packet<?> pkt = new ClientboundMoveEntityPacket.Pos(1000 + i, (short) i, (short) 0, (short) 0, true);
                assertNull(entryLimited.getOrEncode(pkt, PooledByteBufAllocator.DEFAULT, playProtocol, sharedRegistry));
                ByteBuf dup = entryLimited.getOrEncode(pkt, PooledByteBufAllocator.DEFAULT, secondPlayProtocol, sharedRegistry);
                if (i < 3) {
                    assertNotNull(dup);
                    assertEquals(1, dup.refCnt(), "Returned retainedDuplicate owns 1 ref");
                    assertEquals(2, rootBuffer(dup).refCnt(), "Underlying pooled buffer holds 1 cache ref + 1 duplicate ref");
                    heldDups.add(dup);
                } else {
                    assertNull(dup, "Entries beyond maxEntries=3 must skip cache and fall back");
                }
            }
            assertEquals(3, entryLimited.activeEntries());
            assertEquals(2, entryLimited.stats().skipsByLimit());

            // Tick 末释放缓存自身引用：已分发给连接但尚未写出的 duplicate 仍保持有效，不提前失效
            entryLimited.clearAndRelease();
            assertEquals(0, entryLimited.activeEntries());
            assertEquals(0, entryLimited.activeBytes());
            for (ByteBuf dup : heldDups) {
                ByteBuf root = rootBuffer(dup);
                assertEquals(1, dup.refCnt(), "In-flight retainedDuplicate must stay valid until Netty releases it");
                assertEquals(1, root.refCnt(), "Underlying buffer refCnt drops to 1 after cache releases its ref");
                dup.release();
                assertEquals(0, dup.refCnt(), "After Netty release, duplicate must reach refCnt=0");
                assertEquals(0, root.refCnt(), "After Netty release, underlying pooled buffer must reach refCnt=0 (zero leak)");
            }
            heldDups.clear();
        } finally {
            for (ByteBuf b : heldDups) {
                if (b.refCnt() > 0) b.release();
            }
            entryLimited.clearAndRelease();
        }

        // 2. 堆外字节上限保护（maxBytes 下限保护为 1024 B）
        BroadcastSerializationCache byteLimited = new BroadcastSerializationCache(1000, 1024);
        byteLimited.setMainThread(Thread.currentThread());
        try {
            int cachedCount = 0;
            int skippedCount = 0;
            for (int i = 0; i < 30; i++) {
                Packet<?> pkt = new ClientboundSetScorePacket(
                        "PWT_Player_" + i,
                        "survival_scoreboard",
                        i * 100,
                        Optional.of(Component.literal("Display Score Name " + i + " padding_text")),
                        Optional.empty()
                );
                assertNull(byteLimited.getOrEncode(pkt, PooledByteBufAllocator.DEFAULT, playProtocol, sharedRegistry));
                ByteBuf dup = byteLimited.getOrEncode(pkt, PooledByteBufAllocator.DEFAULT, secondPlayProtocol, sharedRegistry);
                if (dup != null) {
                    cachedCount++;
                    dup.release();
                } else {
                    skippedCount++;
                }
            }
            assertTrue(cachedCount > 0, "Should cache packets within byte budget");
            assertTrue(skippedCount > 0, "Should skip packets once maxBytes=1024 is exceeded");
            assertTrue(byteLimited.activeBytes() <= 1024, "Active bytes must never exceed maxBytes hard cap");
        } finally {
            byteLimited.clearAndRelease();
            assertEquals(0, byteLimited.activeBytes());
        }
    }

    @Test
    void strictlySkipsNonWhitelistMutableBundleCustomTerminalNonPlayAndNonMainThread() throws Exception {
        BroadcastSerializationCache cache = new BroadcastSerializationCache(2048, 16 * 1024 * 1024);
        cache.setMainThread(Thread.currentThread());
        try {
            List<Packet<?>> forbidden = List.of(
                    // 可变 ItemStack 包
                    new ClientboundContainerSetSlotPacket(0, 0, 0, ItemStack.EMPTY),
                    new ClientboundContainerSetContentPacket(0, 0, net.minecraft.core.NonNullList.create(), ItemStack.EMPTY),
                    // 第三方/自定义载荷
                    new ClientboundCustomPayloadPacket(new NetOptPayloads.NegotiateCustomPayload(
                            NegotiatePayload.createDefault(true, 65536))),
                    // Bundle 包
                    new ClientboundBundleDelimiterPacket(),
                    new ClientboundBundlePacket(List.of(
                            new ClientboundMoveEntityPacket.Pos(1, (short) 1, (short) 0, (short) 0, true))),
                    // 终止包 / 协议切换包
                    ClientboundStartConfigurationPacket.INSTANCE,
                    new ClientboundLoginFinishedPacket(new GameProfile(UUID.randomUUID(), "Steve")),
                    // 玩家私有上下文 / P0 包
                    new ClientboundPlayerPositionPacket(1, new PositionMoveRotation(Vec3.ZERO, Vec3.ZERO, 0f, 0f), Set.of()),
                    new ClientboundKeepAlivePacket(123L),
                    new ClientboundDisconnectPacket(Component.literal("kick"))
            );

            for (Packet<?> pkt : forbidden) {
                assertFalse(BroadcastSerializationCache.isCacheable(pkt),
                        "Packet must NOT be cacheable: " + pkt.getClass().getSimpleName());
                assertNull(cache.getOrEncode(pkt, PooledByteBufAllocator.DEFAULT, playProtocol, sharedRegistry),
                        "Forbidden packet must return null on 1st call: " + pkt.getClass().getSimpleName());
                assertNull(cache.getOrEncode(pkt, PooledByteBufAllocator.DEFAULT, playProtocol, sharedRegistry),
                        "Forbidden packet must return null on 2nd call: " + pkt.getClass().getSimpleName());
            }

            // 非 PLAY 阶段（LOGIN / CONFIGURATION）即使传入白名单包也必须跳过
            Packet<?> validPkt = new ClientboundMoveEntityPacket.Pos(1, (short) 1, (short) 0, (short) 0, true);
            assertNull(cache.getOrEncode(validPkt, PooledByteBufAllocator.DEFAULT, LoginProtocols.CLIENTBOUND, sharedRegistry));
            assertNull(cache.getOrEncode(validPkt, PooledByteBufAllocator.DEFAULT, LoginProtocols.CLIENTBOUND, sharedRegistry));
            assertNull(cache.getOrEncode(validPkt, PooledByteBufAllocator.DEFAULT, ConfigurationProtocols.CLIENTBOUND, sharedRegistry));
            assertNull(cache.getOrEncode(validPkt, PooledByteBufAllocator.DEFAULT, ConfigurationProtocols.CLIENTBOUND, sharedRegistry));
            assertEquals(0, cache.activeEntries());

            // 非主线程调用必须直接跳过（零锁安全）
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<ByteBuf> bgResult = new AtomicReference<>();
            Thread bg = new Thread(() -> {
                try {
                    cache.getOrEncode(validPkt, PooledByteBufAllocator.DEFAULT, playProtocol, sharedRegistry);
                    bgResult.set(cache.getOrEncode(validPkt, PooledByteBufAllocator.DEFAULT, playProtocol, sharedRegistry));
                } finally {
                    latch.countDown();
                }
            }, "netopt-bg-test");
            bg.start();
            assertTrue(latch.await(5, java.util.concurrent.TimeUnit.SECONDS));
            assertNull(bgResult.get(), "Background thread must bypass BroadcastSerializationCache");
            assertEquals(0, cache.activeEntries());
        } finally {
            cache.clearAndRelease();
        }
    }
}
