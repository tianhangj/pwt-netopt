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
 *   <li>同一广播包实例在单 Tick 内发往多连接时仅编码一次、其余连接零拷贝命中复用且字节 100% 一致；</li>
 *   <li>条数与堆外字节上限保护（超限跳过缓存回退原路径）；</li>
 *   <li>Tick 末全量 {@code clearAndRelease()} 后 {@code refCnt == 0} 零泄漏（PARANOID 级验证）；</li>
 *   <li>非白名单包（可变 ItemStack / 第三方 CustomPayload / Bundle / 玩家私有包）、终止包、非 PLAY 阶段与非主线程调用绝对跳过。</li>
 * </ul>
 */
class BroadcastSerializationCacheTest {
    private static ProtocolInfo<ClientGamePacketListener> playProtocol;
    private static ProtocolInfo<ClientGamePacketListener> secondPlayProtocol;

    @BeforeAll
    static void bootstrapMinecraft() {
        SharedConstants.tryDetectVersion();
        Bootstrap.bootStrap();
        RegistryAccess reg = RegistryAccess.fromRegistryOfRegistries(BuiltInRegistries.REGISTRY);
        playProtocol = GameProtocols.CLIENTBOUND_TEMPLATE.bind(RegistryFriendlyByteBuf.decorator(reg));
        secondPlayProtocol = GameProtocols.CLIENTBOUND_TEMPLATE.bind(RegistryFriendlyByteBuf.decorator(reg));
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

    private static ConnectionDuck simpleDuck(Channel ch) {
        return new ConnectionDuck() {
            @Override public Channel netopt$getChannel() { return ch; }
            @Override public ProtocolInfo<?> netopt$getOutboundProtocol() { return playProtocol; }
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
    void singlePacketBroadcastAcross14ConnectionsHitsCacheAndMatchesVanillaBytes() {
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

        int playerCount = 14;
        List<EmbeddedChannel> channels = new ArrayList<>(playerCount);
        List<CaptureDownstream> captures = new ArrayList<>(playerCount);
        List<FlushConsolidator> consolidators = new ArrayList<>(playerCount);
        AtomicInteger encoderInvocations = new AtomicInteger();

        try {
            for (int i = 0; i < playerCount; i++) {
                CaptureDownstream cap = new CaptureDownstream();
                EmbeddedChannel ch = new EmbeddedChannel();
                ch.pipeline().addLast("capture", cap);
                ch.pipeline().addLast(HandlerNames.ENCODER, new PacketEncoder<>(playProtocol) {
                    @Override
                    protected void encode(ChannelHandlerContext ctx, Packet<ClientGamePacketListener> msg, ByteBuf out) throws Exception {
                        encoderInvocations.incrementAndGet();
                        super.encode(ctx, msg, out);
                    }
                });
                channels.add(ch);
                captures.add(cap);
                consolidators.add(new FlushConsolidator(simpleDuck(ch), 256));
            }

            // 模拟同一 Server Tick 内向 14 名玩家广播全部 8 个包
            for (Packet<? super ClientGamePacketListener> pkt : broadcasts) {
                for (int i = 0; i < playerCount; i++) {
                    EmbeddedChannel ch = channels.get(i);
                    ByteBuf dup = cache.getOrEncode(pkt, PooledByteBufAllocator.DEFAULT, playProtocol);
                    assertNotNull(dup, "Whitelisted packet should hit/populate cache: " + pkt.getClass().getSimpleName());
                    assertTrue(consolidators.get(i).sendPreEncoded(ch, dup, null));
                }
            }
            FlushConsolidator.flushAllDirty();

            BroadcastSerializationCache.CacheStats stats = cache.stats();
            assertEquals(broadcasts.size(), stats.misses(), "Each unique broadcast packet must be encoded exactly once");
            assertEquals((long) broadcasts.size() * (playerCount - 1), stats.hits(),
                    "Remaining 13 connections per packet must hit cache");
            assertEquals(0, encoderInvocations.get(), "Cached writes must bypass PacketEncoder downstream");

            // 验证全部 14 名玩家收到的字节与原版 PacketEncoder 100% 字节级一致
            for (int pIdx = 0; pIdx < broadcasts.size(); pIdx++) {
                byte[] expected = encodeVanilla(broadcasts.get(pIdx));
                for (int cIdx = 0; cIdx < playerCount; cIdx++) {
                    assertArrayEquals(expected, captures.get(cIdx).captured.get(pIdx),
                            "Encoded bytes mismatch at packet=" + pIdx + " player=" + cIdx);
                }
            }

            // 不同 StreamCodec 实例（版本/注册表不同）必须安全跳过，不复用不兼容字节
            ByteBuf mismatch = cache.getOrEncode(broadcasts.getFirst(), PooledByteBufAllocator.DEFAULT, secondPlayProtocol);
            assertNull(mismatch, "Different StreamCodec identity must not reuse cached bytes");
            assertEquals(1, cache.stats().skipsCodecMismatch());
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
    void enforcesMaxEntriesAndMaxBytesCapsAndReleasesAllBuffersAtTickEnd() {
        // 1. 条数上限保护
        BroadcastSerializationCache entryLimited = new BroadcastSerializationCache(3, 1024 * 1024);
        entryLimited.setMainThread(Thread.currentThread());
        List<ByteBuf> heldDups = new ArrayList<>();
        try {
            for (int i = 0; i < 5; i++) {
                Packet<?> pkt = new ClientboundMoveEntityPacket.Pos(1000 + i, (short) i, (short) 0, (short) 0, true);
                ByteBuf dup = entryLimited.getOrEncode(pkt, PooledByteBufAllocator.DEFAULT, playProtocol);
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
                // 每个计分板包约 60+ B，30 个将超过 1024 B 上限
                Packet<?> pkt = new ClientboundSetScorePacket(
                        "PWT_Player_" + i,
                        "survival_scoreboard",
                        i * 100,
                        Optional.of(Component.literal("Display Score Name " + i + " padding_text")),
                        Optional.empty()
                );
                ByteBuf dup = byteLimited.getOrEncode(pkt, PooledByteBufAllocator.DEFAULT, playProtocol);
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
                assertNull(cache.getOrEncode(pkt, PooledByteBufAllocator.DEFAULT, playProtocol),
                        "Forbidden packet must return null: " + pkt.getClass().getSimpleName());
            }

            // 非 PLAY 阶段（LOGIN / CONFIGURATION）即使传入白名单包也必须跳过
            Packet<?> validPkt = new ClientboundMoveEntityPacket.Pos(1, (short) 1, (short) 0, (short) 0, true);
            assertNull(cache.getOrEncode(validPkt, PooledByteBufAllocator.DEFAULT, LoginProtocols.CLIENTBOUND));
            assertNull(cache.getOrEncode(validPkt, PooledByteBufAllocator.DEFAULT, ConfigurationProtocols.CLIENTBOUND));
            assertEquals(0, cache.activeEntries());

            // 非主线程调用必须直接跳过（零锁安全）
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<ByteBuf> bgResult = new AtomicReference<>();
            Thread bg = new Thread(() -> {
                try {
                    bgResult.set(cache.getOrEncode(validPkt, PooledByteBufAllocator.DEFAULT, playProtocol));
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
