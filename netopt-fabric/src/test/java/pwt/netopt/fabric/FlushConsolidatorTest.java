package pwt.netopt.fabric;

import com.mojang.authlib.GameProfile;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import net.minecraft.SharedConstants;
import net.minecraft.core.RegistryAccess;
import net.minecraft.core.registries.BuiltInRegistries;
import net.minecraft.network.Connection;
import net.minecraft.network.HandlerNames;
import net.minecraft.network.PacketBundleUnpacker;
import net.minecraft.network.PacketEncoder;
import net.minecraft.network.ProtocolInfo;
import net.minecraft.network.RegistryFriendlyByteBuf;
import net.minecraft.network.chat.Component;
import net.minecraft.network.protocol.Packet;
import net.minecraft.network.protocol.PacketFlow;
import net.minecraft.network.protocol.common.ClientboundDisconnectPacket;
import net.minecraft.network.protocol.common.ClientboundKeepAlivePacket;
import net.minecraft.network.protocol.common.ClientboundPingPacket;
import net.minecraft.network.protocol.configuration.ConfigurationProtocols;
import net.minecraft.network.protocol.game.ClientGamePacketListener;
import net.minecraft.network.protocol.game.ClientboundBlockChangedAckPacket;
import net.minecraft.network.protocol.game.ClientboundBundleDelimiterPacket;
import net.minecraft.network.protocol.game.ClientboundBundlePacket;
import net.minecraft.network.protocol.game.ClientboundContainerSetSlotPacket;
import net.minecraft.network.protocol.game.ClientboundMoveEntityPacket;
import net.minecraft.network.protocol.game.ClientboundPlayerPositionPacket;
import net.minecraft.network.protocol.game.ClientboundStartConfigurationPacket;
import net.minecraft.network.protocol.game.GameProtocols;
import net.minecraft.network.protocol.login.ClientboundLoginFinishedPacket;
import net.minecraft.network.protocol.login.LoginProtocols;
import net.minecraft.network.protocol.ping.ClientboundPongResponsePacket;
import net.minecraft.server.Bootstrap;
import net.minecraft.world.entity.PositionMoveRotation;
import net.minecraft.world.item.ItemStack;
import net.minecraft.world.phys.Vec3;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import pwt.netopt.fabric.network.ConnectionDuck;
import pwt.netopt.fabric.server.AsyncSendQueue;
import pwt.netopt.fabric.server.FlushConsolidator;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 验证 {@code FLUSH_CONSOLIDATION} 模式：
 * <ul>
 *   <li>47 / 1,359 / 5,000 包三档跨线程写出 100% 零乱序；</li>
 *   <li>P0 即时包与终止包立即 flush；</li>
 *   <li>未刷包数达到阈值提前 flush、Tick 末统一单次 flush 及诊断计数；</li>
 *   <li>Bundle（显式分隔符与复合 BundlePacket）绝不在中途被拆散；</li>
 *   <li>LOGIN / CONFIGURATION 阶段不介入，且协议切换/断线清理干净。</li>
 * </ul>
 */
class FlushConsolidatorTest {
    private static ProtocolInfo<ClientGamePacketListener> playProtocol;

    @BeforeAll
    static void bootstrapMinecraft() {
        SharedConstants.tryDetectVersion();
        Bootstrap.bootStrap();
        RegistryAccess reg = RegistryAccess.fromRegistryOfRegistries(BuiltInRegistries.REGISTRY);
        playProtocol = GameProtocols.CLIENTBOUND_TEMPLATE.bind(RegistryFriendlyByteBuf.decorator(reg));
    }

    /**
     * 记录每次 flush 时批量落下的编码包（精确验证单次 flush 边界与 Bundle 原子性）。
     */
    private static final class FlushBoundaryRecorder extends ChannelOutboundHandlerAdapter {
        final List<List<byte[]>> flushedBatches = new ArrayList<>();
        final List<byte[]> pending = new ArrayList<>();
        final AtomicInteger flushCalls = new AtomicInteger();

        @Override
        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
            if (msg instanceof ByteBuf buf) {
                try {
                    byte[] copy = new byte[buf.readableBytes()];
                    buf.getBytes(buf.readerIndex(), copy);
                    pending.add(copy);
                } finally {
                    buf.release();
                }
                promise.trySuccess();
            } else {
                ctx.write(msg, promise);
            }
        }

        @Override
        public void flush(ChannelHandlerContext ctx) {
            flushCalls.incrementAndGet();
            if (!pending.isEmpty()) {
                flushedBatches.add(new ArrayList<>(pending));
                pending.clear();
            }
            ctx.flush();
        }
    }

    private static final class TestDuck implements ConnectionDuck {
        private final Channel channel;
        private final ProtocolInfo<?> protocol;
        private FlushConsolidator consolidator;

        TestDuck(Channel channel, ProtocolInfo<?> protocol) {
            this.channel = channel;
            this.protocol = protocol;
        }

        @Override
        public Channel netopt$getChannel() {
            return channel;
        }

        @Override
        public ProtocolInfo<?> netopt$getOutboundProtocol() {
            return protocol;
        }

        @Override
        public void netopt$directDoSendPacket(Packet<?> packet, ChannelFutureListener listener, boolean flush) {
            if (listener != null) {
                var f = flush ? channel.writeAndFlush(packet) : channel.write(packet);
                f.addListener(listener);
            } else if (flush) {
                channel.writeAndFlush(packet, channel.voidPromise());
            } else {
                channel.write(packet, channel.voidPromise());
            }
        }

        @Override
        public AsyncSendQueue netopt$getOrCreateAsyncQueue() {
            return null;
        }

        @Override
        public AsyncSendQueue netopt$getAsyncQueue() {
            return null;
        }

        @Override
        public FlushConsolidator netopt$getOrCreateFlushConsolidator() {
            return consolidator;
        }

        @Override
        public FlushConsolidator netopt$getFlushConsolidator() {
            return consolidator;
        }

        @Override
        public void netopt$markNetOptActive() {
        }

        @Override
        public boolean netopt$isNetOptActive() {
            return false;
        }
    }

    private static EmbeddedChannel newPlayEmbeddedChannel(FlushBoundaryRecorder recorder) {
        EmbeddedChannel ch = new EmbeddedChannel();
        ch.pipeline().addLast("recorder", recorder);
        ch.pipeline().addLast(HandlerNames.ENCODER, new PacketEncoder<>(playProtocol));
        ch.pipeline().addLast(HandlerNames.UNBUNDLER, new PacketBundleUnpacker(playProtocol.bundlerInfo()));
        return ch;
    }

    @Test
    void preservesStrictOrderingAcross47And1359And5000PacketsOnRealEventLoop() throws Exception {
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        try (ServerSocket sock = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             SocketChannel peer = SocketChannel.open(sock.getLocalSocketAddress());
             var accepted = sock.accept()) {

            NioSocketChannel ch = new NioSocketChannel(peer);
            List<Integer> receivedSeqs = new ArrayList<>(5000);
            AtomicInteger flushCount = new AtomicInteger();

            ch.pipeline().addLast("sink", new ChannelOutboundHandlerAdapter() {
                @Override
                public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                    if (msg instanceof ByteBuf buf) {
                        try {
                            assertEquals(10, buf.readableBytes(), "ClientboundMoveEntityPacket.Pos should be 10 bytes");
                            // PacketID(1B) + VarInt entityId(2B for 12000) + short dx(2B)
                            int seq = buf.getShort(buf.readerIndex() + 3) & 0xFFFF;
                            receivedSeqs.add(seq);
                        } finally {
                            buf.release();
                        }
                        promise.trySuccess();
                    } else {
                        ctx.write(msg, promise);
                    }
                }

                @Override
                public void flush(ChannelHandlerContext ctx) {
                    flushCount.incrementAndGet();
                    ctx.flush();
                }
            });
            ch.pipeline().addLast(HandlerNames.ENCODER, new PacketEncoder<>(playProtocol));
            group.register(ch).sync();
            ch.eventLoop().submit(() -> {}).sync();

            TestDuck duck = new TestDuck(ch, playProtocol);
            FlushConsolidator consolidator = new FlushConsolidator(duck, 256);
            duck.consolidator = consolidator;

            int[] tiers = {47, 1359, 5000};
            for (int n : tiers) {
                ClientboundMoveEntityPacket.Pos[] packets = new ClientboundMoveEntityPacket.Pos[n];
                for (int i = 0; i < n; i++) {
                    packets[i] = new ClientboundMoveEntityPacket.Pos(12000, (short) i, (short) 0, (short) 1, true);
                }

                // 每档重复 5 轮，确保跨线程提交 + Tick 末 Flush 100% 零乱序、零丢包
                for (int round = 0; round < 5; round++) {
                    ch.eventLoop().submit(() -> {
                        receivedSeqs.clear();
                        flushCount.set(0);
                    }).sync();

                    for (int i = 0; i < n; i++) {
                        assertTrue(consolidator.sendPacket(ch, packets[i], null, true));
                    }
                    FlushConsolidator.flushAllDirty();
                    ch.eventLoop().submit(() -> {}).sync();
                    ch.eventLoop().submit(() -> {}).sync();

                    assertEquals(n, receivedSeqs.size(), "Packet count mismatch for tier=" + n);
                    for (int i = 0; i < n; i++) {
                        assertEquals(i, receivedSeqs.get(i),
                                "Out-of-order packet at index " + i + " for tier=" + n + " round=" + round);
                    }
                    int expectedMaxFlushes = (n / 256) + (n % 256 == 0 ? 0 : 1);
                    assertEquals(expectedMaxFlushes, flushCount.get(),
                            "Unexpected flush count for tier=" + n + " (threshold=256)");
                }
            }

            FlushConsolidator.FlushStats stats = consolidator.connectionStats();
            assertEquals(5L * (47 + 1359 + 5000), stats.totalWrittenPackets());
            assertTrue(stats.averagePacketsPerFlush() > 150.0,
                    "Expected high packets/flush consolidation, got " + stats.averagePacketsPerFlush());

            consolidator.close();
            ch.close().sync();
        } finally {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
        }
    }

    @Test
    void priorityP0AndTerminalPacketsFlushImmediately() {
        FlushBoundaryRecorder recorder = new FlushBoundaryRecorder();
        EmbeddedChannel ch = newPlayEmbeddedChannel(recorder);
        TestDuck duck = new TestDuck(ch, playProtocol);
        FlushConsolidator consolidator = new FlushConsolidator(duck, 256);
        try {
            List<Packet<?>> p0Packets = List.of(
                    new ClientboundKeepAlivePacket(1L),
                    new ClientboundPongResponsePacket(2L),
                    new ClientboundBlockChangedAckPacket(3),
                    new ClientboundPlayerPositionPacket(4, new PositionMoveRotation(Vec3.ZERO, Vec3.ZERO, 0f, 0f), Set.of()),
                    new ClientboundContainerSetSlotPacket(0, 0, 0, ItemStack.EMPTY),
                    new ClientboundPingPacket(5),
                    new ClientboundDisconnectPacket(Component.literal("bye"))
            );

            for (Packet<?> p0 : p0Packets) {
                int beforeFlushes = recorder.flushCalls.get();
                // 先放一个普通小包在缓冲区，再发 P0 包，验证二者被 P0 立刻一并刷出
                consolidator.sendPacket(ch, new ClientboundMoveEntityPacket.Pos(1, (short) 1, (short) 0, (short) 0, true), null, true);
                assertEquals(beforeFlushes, recorder.flushCalls.get(), "Normal packet must not flush immediately");

                consolidator.sendPacket(ch, p0, null, true);
                assertEquals(beforeFlushes + 1, recorder.flushCalls.get(),
                        "P0 packet " + p0.getClass().getSimpleName() + " must flush immediately");
                assertTrue(recorder.pending.isEmpty(), "Pending buffer must be empty after P0 flush");
            }

            // 终止包 ClientboundStartConfigurationPacket 必须立刻 flush 并经过 PacketEncoder
            int beforeTerminal = recorder.flushCalls.get();
            assertTrue(ClientboundStartConfigurationPacket.INSTANCE.isTerminal());
            consolidator.sendPacket(ch, ClientboundStartConfigurationPacket.INSTANCE, null, true);
            assertEquals(beforeTerminal + 1, recorder.flushCalls.get(), "Terminal packet must flush immediately");
            assertEquals(p0Packets.size() + 1, consolidator.connectionStats().priorityFlushes());
        } finally {
            consolidator.close();
            ch.finishAndReleaseAll();
        }
    }

    @Test
    void bundleDelimiterAndBundlePacketAreNeverSplitMidBundle() {
        FlushBoundaryRecorder recorder = new FlushBoundaryRecorder();
        EmbeddedChannel ch = newPlayEmbeddedChannel(recorder);
        TestDuck duck = new TestDuck(ch, playProtocol);
        // 故意设置较小阈值 8，验证 20 包 Bundle 不会被阈值/P0/Tick末拆散
        FlushConsolidator consolidator = new FlushConsolidator(duck, 8);
        // 获取 GameProtocols 注册的单例分隔包实例（StreamCodec.unit 要求对象标识一致）
        List<Packet<?>> delimiterHolder = new ArrayList<>(2);
        playProtocol.bundlerInfo().unbundlePacket(new ClientboundBundlePacket(List.of()), delimiterHolder::add);
        Packet<?> bundleDelimiter = delimiterHolder.getFirst();
        assertInstanceOf(ClientboundBundleDelimiterPacket.class, bundleDelimiter);

        try {
            consolidator.sendPacket(ch, bundleDelimiter, null, true);
            assertTrue(consolidator.isInBundle());

            for (int i = 0; i < 20; i++) {
                consolidator.sendPacket(ch,
                        new ClientboundMoveEntityPacket.Pos(100, (short) i, (short) 0, (short) 0, true),
                        null, true);
            }
            // Bundle 内部即使遇到 P0 或 Tick 末 flushAllDirty 也绝不能中途拆散
            consolidator.sendPacket(ch, new ClientboundKeepAlivePacket(99L), null, true);
            FlushConsolidator.flushAllDirty();
            assertEquals(0, recorder.flushCalls.get(), "Must NOT flush while inBundle == true");
            assertEquals(0, recorder.flushedBatches.size());

            // 发送闭合分隔包 -> 整个 Bundle（含首尾分隔符共 23 包）在单次 flush 中原子送出
            consolidator.sendPacket(ch, bundleDelimiter, null, true);
            assertFalse(consolidator.isInBundle());
            assertEquals(1, recorder.flushCalls.get(), "Closing bundle delimiter must flush deferred bundle once");
            assertEquals(1, recorder.flushedBatches.size());
            assertEquals(23, recorder.flushedBatches.getFirst().size(),
                    "All 23 packets (2 delimiters + 20 moves + 1 keepalive) must stay in one atomic flush");

            // 验证复合 ClientboundBundlePacket 由 PacketBundleUnpacker 原子展开且不被拆散
            List<Packet<? super ClientGamePacketListener>> subs = new ArrayList<>();
            for (int i = 0; i < 12; i++) {
                subs.add(new ClientboundMoveEntityPacket.Pos(200, (short) i, (short) 0, (short) 0, true));
            }
            ClientboundBundlePacket bundlePacket = new ClientboundBundlePacket(subs);
            consolidator.sendPacket(ch, bundlePacket, null, true);
            assertEquals(2, recorder.flushCalls.get(), "12-subpacket BundlePacket exceeding threshold=8 flushes once after unpacking");
            assertEquals(2, recorder.flushedBatches.size());
            // PacketBundleUnpacker 输出：Delimiter + 12 subPackets + Delimiter = 14 帧，全在同一批次
            assertEquals(14, recorder.flushedBatches.get(1).size());
        } finally {
            consolidator.close();
            ch.finishAndReleaseAll();
        }
    }

    @Test
    void loginAndConfigurationStagesBypassConsolidatorAndProtocolSwitchFlushesCleanly() throws Exception {
        // 1. 验证原版 Connection 在 LOGIN -> CONFIGURATION -> PLAY 协议切换路径完全不被 FlushConsolidator 干扰
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        try (ServerSocket sock = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             SocketChannel peer = SocketChannel.open(sock.getLocalSocketAddress());
             var accepted = sock.accept()) {

            NioSocketChannel ch = new NioSocketChannel(peer);
            Connection conn = new Connection(PacketFlow.SERVERBOUND);
            Connection.configureSerialization(ch.pipeline(), PacketFlow.SERVERBOUND, false, null);
            conn.configurePacketHandler(ch.pipeline());
            group.register(ch).sync();
            ch.eventLoop().submit(() -> {}).sync();

            conn.setupOutboundProtocol(LoginProtocols.CLIENTBOUND);
            ClientboundLoginFinishedPacket loginFinished =
                    new ClientboundLoginFinishedPacket(new GameProfile(UUID.randomUUID(), "TestPlayer"));
            assertTrue(loginFinished.isTerminal());
            conn.send(loginFinished);
            ch.eventLoop().submit(() -> {}).sync();

            // 正常切换到 CONFIGURATION，不得抛出 UnsupportedOperationException
            assertDoesNotThrow(() -> conn.setupOutboundProtocol(ConfigurationProtocols.CLIENTBOUND));
            assertTrue(ch.isActive());

            ch.close().sync();
        } finally {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
        }

        // 2. 验证切出 PLAY 阶段时 flushBeforeProtocolSwitch 会立刻刷出残留包并清理脏状态
        FlushBoundaryRecorder recorder = new FlushBoundaryRecorder();
        EmbeddedChannel ch = newPlayEmbeddedChannel(recorder);
        TestDuck duck = new TestDuck(ch, playProtocol);
        FlushConsolidator consolidator = new FlushConsolidator(duck, 256);
        try {
            for (int i = 0; i < 5; i++) {
                consolidator.sendPacket(ch,
                        new ClientboundMoveEntityPacket.Pos(300, (short) i, (short) 0, (short) 0, true),
                        null, true);
            }
            assertEquals(0, recorder.flushCalls.get());
            assertEquals(5, consolidator.unflushedPackets());

            consolidator.flushBeforeProtocolSwitch(ch);
            assertEquals(1, recorder.flushCalls.get(), "Protocol switch must flush leftover PLAY packets");
            assertEquals(0, consolidator.unflushedPackets());
            assertEquals(0, FlushConsolidator.dirtyConnectionCount());
        } finally {
            consolidator.close();
            ch.finishAndReleaseAll();
        }
    }
}
