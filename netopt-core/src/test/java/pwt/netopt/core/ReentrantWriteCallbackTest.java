package pwt.netopt.core;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Test;
import pwt.netopt.core.codec.NetOptBatchZstdEncoder;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.NetOptFrameDecoder;
import pwt.netopt.core.protocol.NetOptSignal;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 验证 P0 写完成回调同步重入 {@code write()}、组合 Promise、写出失败防失步关连接以及通道关闭时未刷 Promise 失败传播。
 */
class ReentrantWriteCallbackTest {

    @Test
    void loopbackTcpReentrantWriteCallbackSucceedsAcrossAllModes() throws Exception {
        for (boolean tagged : new boolean[]{false, true}) {
            for (boolean useTimer : new boolean[]{false, true}) {
                for (boolean defer : new boolean[]{false, true}) {
                    runSinglePromiseLoopbackCase(tagged, useTimer, defer);
                }
            }
        }
    }

    private static void runSinglePromiseLoopbackCase(boolean tagged, boolean useTimer, boolean defer) throws Exception {
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        NetOptCodecConfig config = NetOptCodecConfig.defaultS2c(
                true,
                true,
                tagged ? NetOptCodecConfig.SessionCacheConfig.DEFAULT : NetOptCodecConfig.SessionCacheConfig.DISABLED
        );
        try (ServerSocket ss = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             SocketChannel peer = SocketChannel.open(ss.getLocalSocketAddress());
             var accepted = ss.accept()) {
            accepted.setSoTimeout(1000);
            NioSocketChannel ch = new NioSocketChannel(peer);
            NetOptBatchZstdEncoder encoder = new NetOptBatchZstdEncoder(config);
            ch.pipeline().addLast(encoder);
            group.register(ch).sync();

            ChannelPromise first = ch.newPromise();
            ChannelPromise second = ch.newPromise();
            AtomicInteger callbackCount = new AtomicInteger();

            byte[] pkt1 = new byte[]{0x01};
            byte[] pkt2 = new byte[]{0x02, 0x03, 0x04};

            first.addListener(f -> {
                assertTrue(f.isSuccess(), "First write promise must succeed");
                Runnable next = () -> {
                    callbackCount.incrementAndGet();
                    ch.writeAndFlush(Unpooled.wrappedBuffer(pkt2), second);
                };
                if (defer) {
                    ch.eventLoop().execute(next);
                } else {
                    next.run();
                }
            });

            ch.eventLoop().submit(() -> {
                ch.writeAndFlush(Unpooled.wrappedBuffer(pkt1), first);
                if (!useTimer) {
                    encoder.requestTickFlush();
                }
            }).sync();

            assertTrue(first.await(2, TimeUnit.SECONDS), "first promise timed out");
            assertTrue(first.isSuccess());

            // 触发第二包的 flush（无论是定时还是显式）
            if (!useTimer) {
                ch.eventLoop().submit(() -> {
                    encoder.requestTickFlush();
                    ch.flush();
                }).sync();
            }
            assertTrue(second.await(2, TimeUnit.SECONDS),
                    "second promise must never be orphaned (tagged=" + tagged + ", timer=" + useTimer + ", defer=" + defer + ")");
            assertTrue(second.isSuccess());
            assertEquals(1, callbackCount.get());

            ch.close().sync();

            // 读尽对端收到的全部线缆字节并解码校验严格按序恢复 pkt1, pkt2
            byte[] wireBytes = readAllBytes(accepted.getInputStream());
            assertTrue(wireBytes.length > 0);
            EmbeddedChannel rx = new EmbeddedChannel(new NetOptFrameDecoder(config, false));
            try {
                rx.writeInbound(Unpooled.wrappedBuffer(wireBytes));
                List<String> decoded = new ArrayList<>();
                ByteBuf out;
                while ((out = rx.readInbound()) != null) {
                    decoded.add(ByteBufUtil.hexDump(out));
                    out.release();
                }
                assertEquals(List.of("01", "020304"), decoded,
                        "Re-entered packet must arrive intact in order (tagged=" + tagged + ", timer=" + useTimer + ", defer=" + defer + ")");
            } finally {
                rx.finishAndReleaseAll();
            }
        } finally {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
        }
    }

    @Test
    void loopbackTcpCombinedPromiseReentrantWritePreservesAllPackets() throws Exception {
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        NetOptCodecConfig config = NetOptCodecConfig.defaultS2c(true, true, NetOptCodecConfig.SessionCacheConfig.DEFAULT);
        try (ServerSocket ss = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             SocketChannel peer = SocketChannel.open(ss.getLocalSocketAddress());
             var accepted = ss.accept()) {
            accepted.setSoTimeout(1000);
            NioSocketChannel ch = new NioSocketChannel(peer);
            NetOptBatchZstdEncoder encoder = new NetOptBatchZstdEncoder(config);
            ch.pipeline().addLast(encoder);
            group.register(ch).sync();

            ChannelPromise p1 = ch.newPromise();
            ChannelPromise p2 = ch.newPromise();
            ChannelPromise p3 = ch.newPromise();
            ChannelPromise p4 = ch.newPromise();

            // 组合批次中的 p1 与 p2 各自同步重入写入 p3 和 p4
            p1.addListener(f -> ch.write(Unpooled.wrappedBuffer(new byte[]{0x31, 0x32}), p3));
            p2.addListener(f -> ch.write(Unpooled.wrappedBuffer(new byte[]{0x41, 0x42, 0x43}), p4));

            ch.eventLoop().submit(() -> {
                ch.write(Unpooled.wrappedBuffer(new byte[]{0x11}), p1);
                ch.write(Unpooled.wrappedBuffer(new byte[]{0x22}), p2);
                encoder.requestTickFlush();
            }).sync();

            assertTrue(p1.await(2, TimeUnit.SECONDS) && p1.isSuccess());
            assertTrue(p2.await(2, TimeUnit.SECONDS) && p2.isSuccess());
            assertTrue(p3.await(2, TimeUnit.SECONDS) && p3.isSuccess());
            assertTrue(p4.await(2, TimeUnit.SECONDS) && p4.isSuccess());

            ch.close().sync();

            byte[] wireBytes = readAllBytes(accepted.getInputStream());
            EmbeddedChannel rx = new EmbeddedChannel(new NetOptFrameDecoder(config, false));
            try {
                rx.writeInbound(Unpooled.wrappedBuffer(wireBytes));
                List<String> decoded = new ArrayList<>();
                ByteBuf out;
                while ((out = rx.readInbound()) != null) {
                    decoded.add(ByteBufUtil.hexDump(out));
                    out.release();
                }
                assertEquals(List.of("11", "22", "3132", "414243"), decoded);
            } finally {
                rx.finishAndReleaseAll();
            }
        } finally {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
        }
    }

    @Test
    void statefulWriteFailureClosesChannelToPreventDesyncForBothVoidAndTrackedPromises() {
        for (boolean useVoidPromise : new boolean[]{true, false}) {
            AtomicBoolean failNextWrite = new AtomicBoolean(true);
            ChannelOutboundHandlerAdapter failingTransport = new ChannelOutboundHandlerAdapter() {
                @Override
                public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                    ReferenceCountUtil.release(msg);
                    if (failNextWrite.get()) {
                        promise.tryFailure(new IOException("Simulated TCP write failure"));
                    } else {
                        promise.trySuccess();
                    }
                }
            };

            NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(true, true, NetOptCodecConfig.SessionCacheConfig.DEFAULT)
                    .withLargePacket(NetOptCodecConfig.LargePacketConfig.DEFAULT);
            NetOptBatchZstdEncoder encoder = new NetOptBatchZstdEncoder(cfg);
            EmbeddedChannel ch = new EmbeddedChannel(failingTransport, encoder);
            ch.freezeTime();
            try {
                // 写一个会触发流式 Zstd 压缩的包（>= 48 B），修改有状态上下文
                byte[] payload = new byte[128];
                Arrays.fill(payload, (byte) 'Z');
                ChannelPromise promise = useVoidPromise ? ch.voidPromise() : ch.newPromise();
                ch.write(Unpooled.wrappedBuffer(payload), promise);
                ch.writeOutbound(NetOptSignal.FLUSH_NOW);
                ch.runPendingTasks();

                assertFalse(ch.isOpen(),
                        "Channel must be closed on stateful write failure to prevent Zstd/cache desync (voidPromise=" + useVoidPromise + ")");
                if (!useVoidPromise) {
                    assertTrue(promise.isDone());
                    assertFalse(promise.isSuccess());
                }
            } finally {
                ch.finishAndReleaseAll();
            }
        }

        // 同样验证大包直发路径上的写出失败会立即关闭通道
        ChannelOutboundHandlerAdapter failingTransport = new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                ReferenceCountUtil.release(msg);
                promise.tryFailure(new IOException("Simulated large write failure"));
            }
        };
        NetOptCodecConfig largeCfg = NetOptCodecConfig.defaultS2c(true, true, NetOptCodecConfig.SessionCacheConfig.DEFAULT_CDC)
                .withLargePacket(NetOptCodecConfig.LargePacketConfig.DEFAULT);
        EmbeddedChannel largeCh = new EmbeddedChannel(failingTransport, new NetOptBatchZstdEncoder(largeCfg));
        largeCh.freezeTime();
        try {
            byte[] largePkt = new byte[12 * 1024];
            new Random(99).nextBytes(largePkt);
            largeCh.write(Unpooled.wrappedBuffer(largePkt), largeCh.voidPromise());
            largeCh.runPendingTasks();
            assertFalse(largeCh.isOpen(), "Large-packet stateful write failure must close channel even with voidPromise");
        } finally {
            largeCh.finishAndReleaseAll();
        }
    }

    @Test
    void channelCloseFailsPendingBufferedPromises() {
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(true, true);
        EmbeddedChannel ch = new EmbeddedChannel(new NetOptBatchZstdEncoder(cfg));
        ch.freezeTime();
        try {
            ChannelPromise p1 = ch.newPromise();
            ChannelPromise p2 = ch.newPromise();
            ch.write(Unpooled.wrappedBuffer(new byte[]{1, 2, 3}), p1);
            ch.write(Unpooled.wrappedBuffer(new byte[]{4, 5, 6}), p2);
            assertFalse(p1.isDone());
            assertFalse(p2.isDone());

            ch.close();
            assertTrue(p1.isDone() && !p1.isSuccess(), "p1 must fail when channel closes before batch flush");
            assertTrue(p2.isDone() && !p2.isSuccess(), "p2 must fail when channel closes before batch flush");
        } finally {
            ch.finishAndReleaseAll();
        }
    }

    /**
     * 完整覆盖复审报告中的 CacheTcp 全部 10 组真实 TCP 回环场景：
     * 空缓存 4,096 B、满 2,048 槽后 4,096 B（含/不含 RESET_WINDOW）、空缓存 17,000 B，同步重入与延迟重入均须严格收到 [1, 2, 2]。
     */
    @Test
    void loopbackTcpCacheReentrantAllTenReviewCasesPreserveExactOrderAndSlots() throws Exception {
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        try {
            for (boolean full : new boolean[]{false, true}) {
                for (boolean reset : new boolean[]{false, true}) {
                    for (boolean defer : new boolean[]{false, true}) {
                        runCacheTcpCase(group, full, defer, 4096, reset);
                    }
                }
            }
            for (boolean defer : new boolean[]{false, true}) {
                runCacheTcpCase(group, false, defer, 17000, false);
            }
        } finally {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
        }
    }

    private static void runCacheTcpCase(
            NioEventLoopGroup group,
            boolean full,
            boolean defer,
            int size,
            boolean reset
    ) throws Exception {
        var cache = NetOptCodecConfig.SessionCacheConfig.DEFAULT;
        var config = NetOptCodecConfig.defaultS2c(true, true, cache);
        var encoder = new NetOptBatchZstdEncoder(config);
        var decoder = new NetOptFrameDecoder(config, false);
        var rx = new EmbeddedChannel(decoder);
        try (ServerSocket ss = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             SocketChannel peer = SocketChannel.open(ss.getLocalSocketAddress());
             var sock = ss.accept()) {
            sock.setSoTimeout(5000);
            var tx = new NioSocketChannel(peer);
            tx.pipeline().addLast(encoder);
            group.register(tx).sync();

            if (full) {
                tx.eventLoop().submit(() -> {
                    for (int i = 0; i < cache.maxSlots(); i++) {
                        tx.write(syntheticIdPacket(1000 + i, 4096));
                    }
                    encoder.requestTickFlush();
                    tx.flush();
                }).sync();
            }

            ChannelPromise first = tx.newPromise();
            ChannelPromise second = tx.newPromise();
            ChannelPromise third = tx.newPromise();
            first.addListener(f -> {
                Runnable write = () -> tx.writeAndFlush(syntheticIdPacket(2, size), second);
                if (defer) {
                    tx.eventLoop().execute(write);
                } else {
                    write.run();
                }
            });

            tx.eventLoop().submit(() -> {
                tx.writeAndFlush(syntheticIdPacket(1, 4), first);
                encoder.requestTickFlush();
            }).sync();
            assertTrue(first.await(3, TimeUnit.SECONDS) && first.isSuccess());

            tx.eventLoop().submit(() -> {
                encoder.requestTickFlush();
                tx.flush();
                if (reset) {
                    encoder.scheduleReset();
                }
                tx.writeAndFlush(syntheticIdPacket(2, size), third);
                encoder.requestTickFlush();
                tx.flush();
            }).sync();
            assertTrue(second.await(3, TimeUnit.SECONDS) && second.isSuccess());
            assertTrue(third.await(3, TimeUnit.SECONDS) && third.isSuccess());

            int txSlots = encoder.sessionCacheEntryCount();
            tx.close().sync();

            byte[] wire = readAllBytes(sock.getInputStream());
            rx.writeInbound(Unpooled.wrappedBuffer(wire));
            List<Integer> ids = new ArrayList<>();
            ByteBuf b;
            while ((b = rx.readInbound()) != null) {
                ids.add(b.readInt());
                b.release();
            }
            int skip = full ? cache.maxSlots() : 0;
            for (int i = 0; i < skip; i++) {
                assertEquals(1000 + i, ids.get(i), "warmup mismatch at " + i);
            }
            assertEquals(List.of(1, 2, 2), ids.subList(skip, ids.size()),
                    "Mismatch for full=" + full + ", defer=" + defer + ", size=" + size + ", reset=" + reset);
            assertEquals(txSlots, decoder.sessionCacheEntryCount());
        } finally {
            rx.finishAndReleaseAll();
        }
    }

    /**
     * 验证容量溢出触发的 flushBatch 同步回调重入同一大包内容时，绝不会出现 REF 早于 STORE 抵达对端的缓存失步。
     */
    @Test
    void capacityOverflowFlushReentrantCallbackWithSamePayloadDoesNotDesyncCache() {
        var cache = NetOptCodecConfig.SessionCacheConfig.DEFAULT;
        // maxBatchBytes = 8192, flushThresholdBytes = 8192，写入 5000B 后再写 5000B 会先触发 flushBatch 腾出批次空间
        NetOptCodecConfig cfg = new NetOptCodecConfig(
                true, true, 20, 3, 3, 48, 256, 8192, 8192, 8, Integer.MAX_VALUE,
                8 * 1024 * 1024, 16 * 1024 * 1024, false, cache
        );
        // 使用同步完成下游 Handler 真实触发 flushBatch(ctx, false) 栈内的同步回调重入
        ChannelOutboundHandlerAdapter syncCompletingDownstream = new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                ctx.write(msg, ctx.voidPromise());
                promise.trySuccess();
            }
        };
        NetOptBatchZstdEncoder encoder = new NetOptBatchZstdEncoder(cfg);
        NetOptFrameDecoder decoder = new NetOptFrameDecoder(cfg, false);
        EmbeddedChannel enc = new EmbeddedChannel(syncCompletingDownstream, encoder);
        EmbeddedChannel dec = new EmbeddedChannel(decoder);
        enc.freezeTime();
        try {
            byte[] pkt1 = new byte[5000];
            new Random(101).nextBytes(pkt1);
            byte[] pkt2 = new byte[5000];
            new Random(202).nextBytes(pkt2);

            ChannelPromise p1 = enc.newPromise();
            ChannelPromise pReentrant = enc.newPromise();
            ChannelPromise p2 = enc.newPromise();

            // 当 pkt2 触发刷出 pkt1 且 p1 在 flushBatch 栈内立即同步完成时，p1 的回调重入发送与 pkt2 相同内容的包
            p1.addListener(f -> enc.write(Unpooled.wrappedBuffer(pkt2), pReentrant));

            enc.write(Unpooled.wrappedBuffer(pkt1), p1);
            enc.write(Unpooled.wrappedBuffer(pkt2), p2);
            enc.writeOutbound(NetOptSignal.FLUSH_NOW);
            enc.flushOutbound();

            assertTrue(p1.isSuccess());
            assertTrue(pReentrant.isSuccess());
            assertTrue(p2.isSuccess());

            ByteBuf wire;
            while ((wire = enc.readOutbound()) != null) {
                dec.writeInbound(wire);
            }

            List<byte[]> received = new ArrayList<>();
            ByteBuf out;
            while ((out = dec.readInbound()) != null) {
                byte[] copy = new byte[out.readableBytes()];
                out.readBytes(copy);
                out.release();
                received.add(copy);
            }
            assertEquals(3, received.size());
            assertArrayEquals(pkt1, received.get(0));
            assertArrayEquals(pkt2, received.get(1));
            assertArrayEquals(pkt2, received.get(2));
            assertEquals(encoder.sessionCacheEntryCount(), decoder.sessionCacheEntryCount());
            assertEquals(encoder.sessionCacheUsedBytes(), decoder.sessionCacheUsedBytes());
        } finally {
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    /**
     * 验证有状态写出失败时，通道在通知调用方失败监听器之前即已关闭，防止调用方在失败回调中向已失步流同步重入写入。
     */
    @Test
    void statefulWriteFailureClosesChannelBeforeUserListenerRuns() {
        ChannelOutboundHandlerAdapter failingTransport = new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                ReferenceCountUtil.release(msg);
                promise.tryFailure(new IOException("Forced write failure"));
            }
        };
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(true, true, NetOptCodecConfig.SessionCacheConfig.DEFAULT);
        EmbeddedChannel ch = new EmbeddedChannel(failingTransport, new NetOptBatchZstdEncoder(cfg));
        ch.freezeTime();
        try {
            byte[] payload = new byte[256];
            Arrays.fill(payload, (byte) 'K');
            AtomicBoolean channelWasOpenInUserListener = new AtomicBoolean(true);
            ChannelPromise userPromise = ch.newPromise();
            userPromise.addListener(f -> channelWasOpenInUserListener.set(ch.isOpen()));

            ch.write(Unpooled.wrappedBuffer(payload), userPromise);
            ch.writeOutbound(NetOptSignal.FLUSH_NOW);
            ch.runPendingTasks();

            assertTrue(userPromise.isDone() && !userPromise.isSuccess());
            assertFalse(channelWasOpenInUserListener.get(),
                    "Channel must already be closed before caller's failure listener runs");
        } finally {
            ch.finishAndReleaseAll();
        }
    }

    private static ByteBuf syntheticIdPacket(int id, int n) {
        return Unpooled.buffer(n).writeInt(id).writeZero(n - 4);
    }

    private static byte[] readAllBytes(InputStream in) throws IOException {
        return in.readAllBytes();
    }
}
