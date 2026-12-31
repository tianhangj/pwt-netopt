package pwt.netopt.fabric;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import net.minecraft.SharedConstants;
import net.minecraft.core.RegistryAccess;
import net.minecraft.core.particles.ParticleTypes;
import net.minecraft.core.registries.BuiltInRegistries;
import net.minecraft.network.Connection;
import net.minecraft.network.HandlerNames;
import net.minecraft.network.PacketEncoder;
import net.minecraft.network.ProtocolInfo;
import net.minecraft.network.RegistryFriendlyByteBuf;
import net.minecraft.network.protocol.Packet;
import net.minecraft.network.protocol.PacketFlow;
import net.minecraft.network.protocol.common.ClientboundKeepAlivePacket;
import net.minecraft.network.protocol.game.ClientGamePacketListener;
import net.minecraft.network.protocol.game.ClientboundBundleDelimiterPacket;
import net.minecraft.network.protocol.game.ClientboundBundlePacket;
import net.minecraft.network.protocol.game.ClientboundContainerSetSlotPacket;
import net.minecraft.network.protocol.game.ClientboundLevelParticlesPacket;
import net.minecraft.network.protocol.game.ClientboundMoveEntityPacket;
import net.minecraft.network.protocol.game.ClientboundSetEntityMotionPacket;
import net.minecraft.network.protocol.game.ClientboundSoundPacket;
import net.minecraft.network.protocol.game.GameProtocols;
import net.minecraft.server.Bootstrap;
import net.minecraft.sounds.SoundEvents;
import net.minecraft.sounds.SoundSource;
import net.minecraft.world.item.ItemStack;
import net.minecraft.world.phys.Vec3;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import pwt.netopt.fabric.config.NetOptFabricConfig;
import pwt.netopt.fabric.network.ConnectionDuck;
import pwt.netopt.fabric.server.AsyncSendQueue;
import pwt.netopt.fabric.server.FlushConsolidator;
import pwt.netopt.fabric.server.PacketClassifier;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 验证 {@link AsyncSendQueue} 与 {@link PacketClassifier} 的 P1 修复：
 * <ul>
 *   <li>{@link ClientboundSetEntityMotionPacket} 绝不可被慢连接背压丢弃，仅粒子与音效等装饰性包可丢弃；</li>
 *   <li>背压丢弃装饰性包时必须通知 {@link ChannelFutureListener}（{@link CancellationException}），严禁挂起；</li>
 *   <li>跨多轮 {@code drainAndFlush} 拆分的 {@link ClientboundBundleDelimiterPacket} 保持 {@code inBundle == true}，
 *       在闭合分隔包到达前绝不提前 flush；</li>
 *   <li>{@code close()} / {@code discardRemaining()} 释放待发 Direct {@code ByteBuf} 并通知残余 listener（{@link ClosedChannelException}）。</li>
 * </ul>
 */
class AsyncSendQueueTest {
    private static ProtocolInfo<ClientGamePacketListener> playProtocol;
    private static Packet<?> bundleDelimiter;

    @BeforeAll
    static void bootstrapMinecraft() {
        SharedConstants.tryDetectVersion();
        Bootstrap.bootStrap();
        RegistryAccess reg = RegistryAccess.fromRegistryOfRegistries(BuiltInRegistries.REGISTRY);
        playProtocol = GameProtocols.CLIENTBOUND_TEMPLATE.bind(RegistryFriendlyByteBuf.decorator(reg));
        List<Packet<?>> delimiterHolder = new ArrayList<>(2);
        playProtocol.bundlerInfo().unbundlePacket(new ClientboundBundlePacket(List.of()), delimiterHolder::add);
        bundleDelimiter = delimiterHolder.getFirst();
    }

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

        TestDuck(Channel channel, ProtocolInfo<?> protocol) {
            this.channel = channel;
            this.protocol = protocol;
        }

        @Override public Channel netopt$getChannel() { return channel; }
        @Override public ProtocolInfo<?> netopt$getOutboundProtocol() { return protocol; }

        @Override
        public void netopt$directDoSendPacket(Packet<?> packet, ChannelFutureListener listener, boolean flush) {
            if (listener != null) {
                var future = flush ? channel.writeAndFlush(packet) : channel.write(packet);
                future.addListener(listener);
            } else if (flush) {
                channel.writeAndFlush(packet, channel.voidPromise());
            } else {
                channel.write(packet, channel.voidPromise());
            }
        }

        @Override public AsyncSendQueue netopt$getOrCreateAsyncQueue() { return null; }
        @Override public AsyncSendQueue netopt$getAsyncQueue() { return null; }
        @Override public FlushConsolidator netopt$getOrCreateFlushConsolidator() { return null; }
        @Override public FlushConsolidator netopt$getFlushConsolidator() { return null; }
        @Override public void netopt$markNetOptActive() {}
        @Override public boolean netopt$isNetOptActive() { return false; }
    }

    private static NetOptFabricConfig loadAsyncConfig(Path dir) throws Exception {
        Files.writeString(dir.resolve("pwt-netopt.toml"), """
                [server]
                send-mode = "ASYNC_QUEUE"
                queue-soft-limit = 1024
                queue-hard-limit = 4096
                queue-flush-threshold = 256
                """);
        NetOptFabricConfig cfg = new NetOptFabricConfig(dir);
        cfg.load();
        return cfg;
    }

    @Test
    void onlyDecorativeParticlesAndSoundsAreLowPriorityDroppable() {
        Packet<?> motion = new ClientboundSetEntityMotionPacket(1, new Vec3(0.5, 0.4, -0.3));
        Packet<?> particles = new ClientboundLevelParticlesPacket(
                ParticleTypes.FLAME, false, false, 0.0, 64.0, 0.0, 0.1f, 0.1f, 0.1f, 0.01f, 4);
        Packet<?> sound = new ClientboundSoundPacket(
                SoundEvents.UI_BUTTON_CLICK, SoundSource.MASTER, 0.0, 64.0, 0.0, 1.0f, 1.0f, 12345L);

        assertFalse(PacketClassifier.isLowPriorityDroppable(motion),
                "ClientboundSetEntityMotionPacket must NEVER be droppable (causes knockback/PvP desync)");
        assertTrue(PacketClassifier.isLowPriorityDroppable(particles),
                "ClientboundLevelParticlesPacket should remain droppable under backpressure");
        assertTrue(PacketClassifier.isLowPriorityDroppable(sound),
                "ClientboundSoundPacket should remain droppable under backpressure");
    }

    @Test
    void backpressureDropsDecorativePacketsWithListenerFailureButPreservesEntityMotion(@TempDir Path tempDir) throws Exception {
        NetOptFabricConfig cfg = loadAsyncConfig(tempDir);
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        try (ServerSocket sock = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             SocketChannel peer = SocketChannel.open(sock.getLocalSocketAddress());
             var accepted = sock.accept()) {

            NioSocketChannel ch = new NioSocketChannel(peer);
            FlushBoundaryRecorder recorder = new FlushBoundaryRecorder();
            ch.pipeline().addLast("recorder", recorder);
            ch.pipeline().addLast(HandlerNames.ENCODER, new PacketEncoder<>(playProtocol));
            group.register(ch).sync();

            Connection conn = new Connection(PacketFlow.SERVERBOUND);
            AsyncSendQueue queue = new AsyncSendQueue(conn, new TestDuck(ch, playProtocol), cfg);

            // 暂停 EventLoop，精确填充至 queueSoftLimit=1024 触发慢连接背压分支
            CountDownLatch eventLoopPaused = new CountDownLatch(1);
            CountDownLatch releaseEventLoop = new CountDownLatch(1);
            ch.eventLoop().execute(() -> {
                eventLoopPaused.countDown();
                try {
                    releaseEventLoop.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(eventLoopPaused.await(5, TimeUnit.SECONDS));

            for (int i = 0; i < 1024; i++) {
                assertTrue(queue.enqueue(
                        new ClientboundMoveEntityPacket.Pos(10, (short) i, (short) 0, (short) 0, true),
                        null,
                        false
                ));
            }
            assertEquals(1024, queue.queuedDepth());

            // 背压下粒子包与音效包必须被丢弃，并且其 listener 收到 CancellationException 失败通知
            CountDownLatch particleDone = new CountDownLatch(1);
            AtomicReference<Throwable> particleCause = new AtomicReference<>();
            Packet<?> particles = new ClientboundLevelParticlesPacket(
                    ParticleTypes.FLAME, false, false, 1.0, 64.0, 2.0, 0.2f, 0.2f, 0.2f, 0.05f, 8);
            assertTrue(queue.enqueue(particles, future -> {
                particleCause.set(future.cause());
                particleDone.countDown();
            }, false));

            CountDownLatch soundDone = new CountDownLatch(1);
            AtomicReference<Throwable> soundCause = new AtomicReference<>();
            Packet<?> sound = new ClientboundSoundPacket(
                    SoundEvents.UI_BUTTON_CLICK, SoundSource.PLAYERS, 1.0, 64.0, 2.0, 1.0f, 1.0f, 99L);
            assertTrue(queue.enqueue(sound, future -> {
                soundCause.set(future.cause());
                soundDone.countDown();
            }, false));

            assertEquals(2L, queue.droppedCount(), "Particles and sound packets must be dropped under backpressure");
            assertEquals(1024, queue.queuedDepth());

            // 击退/速度包绝对不得被背压丢弃
            CountDownLatch motionDone = new CountDownLatch(1);
            AtomicReference<Boolean> motionSuccess = new AtomicReference<>();
            Packet<?> motion = new ClientboundSetEntityMotionPacket(42, new Vec3(0.4, 0.35, -0.2));
            assertTrue(queue.enqueue(motion, future -> {
                motionSuccess.set(future.isSuccess());
                motionDone.countDown();
            }, false));
            assertEquals(2L, queue.droppedCount(), "Entity motion packet must NOT be dropped");
            assertEquals(1025, queue.queuedDepth());

            // 恢复 EventLoop 排空队列并验证回调与写出
            releaseEventLoop.countDown();
            queue.signalTickFlush();

            assertTrue(particleDone.await(5, TimeUnit.SECONDS), "Dropped particle listener must be notified");
            assertInstanceOf(CancellationException.class, particleCause.get());
            assertTrue(soundDone.await(5, TimeUnit.SECONDS), "Dropped sound listener must be notified");
            assertInstanceOf(CancellationException.class, soundCause.get());
            assertTrue(motionDone.await(5, TimeUnit.SECONDS), "Entity motion listener must complete");
            assertEquals(Boolean.TRUE, motionSuccess.get());

            ch.eventLoop().submit(() -> {}).sync();
            int totalWritten = recorder.flushedBatches.stream().mapToInt(List::size).sum();
            assertEquals(1025, totalWritten, "1024 move packets + 1 entity motion packet must be written");

            queue.close();
            ch.close().sync();
        } finally {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
        }
    }

    @Test
    void bundleDelimiterSplitAcrossTwoDrainTurnsPreservesInBundleAndHoldsFlush(@TempDir Path tempDir) throws Exception {
        NetOptFabricConfig cfg = loadAsyncConfig(tempDir);
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        try (ServerSocket sock = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             SocketChannel peer = SocketChannel.open(sock.getLocalSocketAddress());
             var accepted = sock.accept()) {

            NioSocketChannel ch = new NioSocketChannel(peer);
            FlushBoundaryRecorder recorder = new FlushBoundaryRecorder();
            ch.pipeline().addLast("recorder", recorder);
            ch.pipeline().addLast(HandlerNames.ENCODER, new PacketEncoder<>(playProtocol));
            group.register(ch).sync();

            Connection conn = new Connection(PacketFlow.SERVERBOUND);
            AsyncSendQueue queue = new AsyncSendQueue(conn, new TestDuck(ch, playProtocol), cfg);

            // Turn 1: 入队开启分隔符 + 2 个普通包 + 1 个 P0 KeepAlive（但尚未到达闭合分隔符）
            assertInstanceOf(ClientboundBundleDelimiterPacket.class, bundleDelimiter);
            assertTrue(queue.enqueue(bundleDelimiter, null, false));
            assertTrue(queue.enqueue(new ClientboundMoveEntityPacket.Pos(7, (short) 1, (short) 0, (short) 0, true), null, false));
            assertTrue(queue.enqueue(new ClientboundMoveEntityPacket.Pos(7, (short) 2, (short) 0, (short) 0, true), null, false));
            assertTrue(queue.enqueue(new ClientboundKeepAlivePacket(777L), null, true));

            // 等待 Turn 1 在 EventLoop 完整排空
            ch.eventLoop().submit(() -> {}).sync();
            ch.eventLoop().submit(() -> {}).sync();

            assertTrue(queue.isEmpty(), "Turn 1 entries should be drained from MPSC queue");
            assertTrue(queue.isInBundle(), "inBundle must remain true across drain turns until closing delimiter arrives");
            assertEquals(0, recorder.flushCalls.get(), "Must NOT flush mid-bundle even after Turn 1 + P0 packet");
            assertEquals(4, recorder.pending.size(), "All 4 Turn-1 packets must sit pending in channel buffer");

            // 中途再次触发 Tick Flush 也绝不可提前刷出未闭合 Bundle
            queue.signalTickFlush();
            ch.eventLoop().submit(() -> {}).sync();
            assertEquals(0, recorder.flushCalls.get(), "Tick flush must not split an open bundle");

            // Turn 2: 入队最后一个子包 + 闭合分隔符 -> 触发单次原子 Flush
            assertTrue(queue.enqueue(new ClientboundMoveEntityPacket.Pos(7, (short) 3, (short) 0, (short) 0, true), null, false));
            assertTrue(queue.enqueue(bundleDelimiter, null, false));

            ch.eventLoop().submit(() -> {}).sync();
            ch.eventLoop().submit(() -> {}).sync();

            assertFalse(queue.isInBundle(), "inBundle must reset to false on closing delimiter");
            assertEquals(1, recorder.flushCalls.get(), "Closing delimiter must flush entire bundle atomically once");
            assertEquals(1, recorder.flushedBatches.size());
            assertEquals(6, recorder.flushedBatches.getFirst().size(),
                    "All 6 packets across both drain turns must be delivered in one single atomic flush");

            queue.close();
            ch.close().sync();
        } finally {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
        }
    }

    @Test
    void closeDiscardsRemainingBuffersAndNotifiesPendingListenersWithClosedChannel(@TempDir Path tempDir) throws Exception {
        NetOptFabricConfig cfg = loadAsyncConfig(tempDir);
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        try (ServerSocket sock = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             SocketChannel peer = SocketChannel.open(sock.getLocalSocketAddress());
             var accepted = sock.accept()) {

            NioSocketChannel ch = new NioSocketChannel(peer);
            ch.pipeline().addLast(HandlerNames.ENCODER, new PacketEncoder<>(playProtocol));
            group.register(ch).sync();

            Connection conn = new Connection(PacketFlow.SERVERBOUND);
            AsyncSendQueue queue = new AsyncSendQueue(conn, new TestDuck(ch, playProtocol), cfg);

            CountDownLatch paused = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            ch.eventLoop().execute(() -> {
                paused.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(paused.await(5, TimeUnit.SECONDS));

            CountDownLatch listenerDone = new CountDownLatch(1);
            AtomicReference<Throwable> closeCause = new AtomicReference<>();
            // 选用 B 类可变包，同时验证 Direct ByteBuf 预编码缓存在 discardRemaining 中正确释放零泄漏
            Packet<?> slotPacket = new ClientboundContainerSetSlotPacket(0, 0, 0, ItemStack.EMPTY);
            assertTrue(queue.enqueue(slotPacket, future -> {
                closeCause.set(future.cause());
                listenerDone.countDown();
            }, true));
            assertEquals(1, queue.queuedDepth());

            queue.close();
            release.countDown();

            assertTrue(listenerDone.await(5, TimeUnit.SECONDS), "close() must fail pending listeners");
            assertInstanceOf(ClosedChannelException.class, closeCause.get());
            assertTrue(queue.isEmpty());
            assertFalse(queue.isInBundle());

            ch.close().sync();
        } finally {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
        }
    }

    /**
     * 复现复审报告 FabricServerCheck 场景：将通道标记为不可写后连续发送两条不同实体 ID 的速度包，
     * 两条包均不得被丢弃，恢复可写后两个回调全部完成。
     */
    @Test
    void unwritableChannelPreservesAllEntityMotionPacketsAndCompletesCallbacks(@TempDir Path tempDir) throws Exception {
        NetOptFabricConfig cfg = loadAsyncConfig(tempDir);
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        try (ServerSocket sock = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             SocketChannel peer = SocketChannel.open(sock.getLocalSocketAddress());
             var accepted = sock.accept()) {

            NioSocketChannel ch = new NioSocketChannel(peer);
            FlushBoundaryRecorder recorder = new FlushBoundaryRecorder();
            ch.pipeline().addLast("recorder", recorder);
            ch.pipeline().addLast(HandlerNames.ENCODER, new PacketEncoder<>(playProtocol));
            group.register(ch).sync();

            Connection conn = new Connection(PacketFlow.SERVERBOUND);
            AsyncSendQueue queue = new AsyncSendQueue(conn, new TestDuck(ch, playProtocol), cfg);

            // 模拟背压不可写
            ch.eventLoop().submit(() -> ch.unsafe().outboundBuffer().setUserDefinedWritability(1, false)).sync();
            assertFalse(ch.isWritable());

            CountDownLatch bothCallbacks = new CountDownLatch(2);
            AtomicInteger successCount = new AtomicInteger();
            for (int entityId : new int[]{112, 113}) {
                assertTrue(queue.enqueue(
                        new ClientboundSetEntityMotionPacket(entityId, new Vec3(0.05, 0.5, 0.1)),
                        f -> {
                            if (f.isSuccess()) successCount.incrementAndGet();
                            bothCallbacks.countDown();
                        },
                        true
                ));
            }
            assertEquals(0L, queue.droppedCount(), "Entity motion packets must never be dropped when channel is unwritable");

            // 恢复可写并触发排空 -> 两条速度包及其回调均完整执行
            ch.eventLoop().submit(() -> ch.unsafe().outboundBuffer().setUserDefinedWritability(1, true)).sync();
            queue.signalTickFlush();
            assertTrue(bothCallbacks.await(5, TimeUnit.SECONDS), "Both entity motion callbacks must complete");
            assertEquals(2, successCount.get());
            assertEquals(0L, queue.droppedCount());

            queue.close();
            ch.close().sync();
        } finally {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
        }
    }
}
