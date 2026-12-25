package pwt.netopt.velocity;

import com.velocitypowered.api.proxy.Player;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerAdapter;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import pwt.netopt.core.codec.NetOptBatchZstdEncoder;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.NetOptFrameDecoder;
import pwt.netopt.core.protocol.AckPayload;
import pwt.netopt.core.protocol.NegotiatePayload;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.core.protocol.NetOptSignal;
import pwt.netopt.core.protocol.VarIntCodec;
import pwt.netopt.velocity.pipeline.NetOptPipelineSwitcher;
import pwt.netopt.velocity.pipeline.NetOptSession;
import pwt.netopt.velocity.stats.SqliteTrafficStorage;
import pwt.netopt.velocity.stats.TrafficAggregator;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class PipelineSwitcherTest {

    private static Player fakePlayer(UUID uuid, String name) {
        return (Player) Proxy.newProxyInstance(
                Player.class.getClassLoader(),
                new Class[]{Player.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getUniqueId" -> uuid;
                    case "getUsername" -> name;
                    default -> null;
                }
        );
    }

    @Test
    void replacesFrameAndCompressionInsideCipherOutsideVia(@TempDir Path tempDir) throws Exception {
        var logger = LoggerFactory.getLogger("test");
        try (SqliteTrafficStorage storage = new SqliteTrafficStorage(tempDir, logger)) {
            storage.init();
            TrafficAggregator agg = new TrafficAggregator(storage, logger);
            NetOptPipelineSwitcher switcher = new NetOptPipelineSwitcher(logger, agg, true);

            NetOptSession session = new NetOptSession(fakePlayer(UUID.randomUUID(), "TestPlayer"));
            session.setCurrentServerName("survival");

            EmbeddedChannel ch = new EmbeddedChannel();
            ch.pipeline().addLast("cipher-decoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("cipher-encoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("frame-decoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("frame-encoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("compression-decoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("compression-encoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("via-decoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("minecraft-decoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("handler", new ChannelHandlerAdapter() {});

            AtomicBoolean done = new AtomicBoolean(false);
            switcher.switchToNetOpt(ch, session, NetOptCodecConfig.defaultS2c(true, true), () -> done.set(true));
            ch.runPendingTasks();

            assertTrue(done.get());
            assertEquals(NetOptSession.State.ACTIVE, session.state());

            List<String> names = ch.pipeline().names();
            assertFalse(names.contains("frame-decoder"));
            assertFalse(names.contains("frame-encoder"));
            assertFalse(names.contains("compression-decoder"));
            assertFalse(names.contains("compression-encoder"));

            int cipherIdx = names.indexOf("cipher-encoder");
            int decIdx = names.indexOf(NetOptConstants.HANDLER_FRAME_DECODER);
            int encIdx = names.indexOf(NetOptConstants.HANDLER_FRAME_ENCODER);
            int viaIdx = names.indexOf("via-decoder");
            assertTrue(cipherIdx < decIdx && decIdx < encIdx && encIdx < viaIdx,
                    "Unexpected pipeline order: " + names);

            ch.finishAndReleaseAll();
        }
    }

    @Test
    void encoderStaysOnPlaintextSideWhenCipherEncoderFollowsFrameDecoder(@TempDir Path tempDir) throws Exception {
        var logger = LoggerFactory.getLogger("test");
        try (SqliteTrafficStorage storage = new SqliteTrafficStorage(tempDir, logger)) {
            storage.init();
            TrafficAggregator agg = new TrafficAggregator(storage, logger);
            NetOptPipelineSwitcher switcher = new NetOptPipelineSwitcher(logger, agg, false);

            NetOptSession session = new NetOptSession(fakePlayer(UUID.randomUUID(), "CipherSplitPlayer"));
            session.setCurrentServerName("survival");

            EmbeddedChannel ch = new EmbeddedChannel();
            ch.pipeline().addLast("cipher-decoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("frame-decoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("compression-decoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("minecraft-decoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("cipher-encoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("compression-encoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("minecraft-encoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("handler", new ChannelHandlerAdapter() {});

            AtomicBoolean done = new AtomicBoolean(false);
            switcher.switchToNetOpt(ch, session, NetOptCodecConfig.defaultS2c(true, true), () -> done.set(true));
            ch.runPendingTasks();

            assertTrue(done.get());
            List<String> names = ch.pipeline().names();
            int cipherDecIdx = names.indexOf("cipher-decoder");
            int decIdx = names.indexOf(NetOptConstants.HANDLER_FRAME_DECODER);
            int mcDecIdx = names.indexOf("minecraft-decoder");
            int cipherEncIdx = names.indexOf("cipher-encoder");
            int encIdx = names.indexOf(NetOptConstants.HANDLER_FRAME_ENCODER);
            int mcEncIdx = names.indexOf("minecraft-encoder");

            assertTrue(cipherDecIdx < decIdx && decIdx < mcDecIdx, "Decoder misplaced: " + names);
            assertTrue(cipherEncIdx < encIdx && encIdx < mcEncIdx, "Encoder misplaced outside cipher-encoder: " + names);

            ch.finishAndReleaseAll();
        }
    }

    @Test
    void vanillaProbesMeasureS2cAndC2sRawVsWireAccurately(@TempDir Path tempDir) throws Exception {
        var logger = LoggerFactory.getLogger("test");
        try (SqliteTrafficStorage storage = new SqliteTrafficStorage(tempDir, logger)) {
            storage.init();
            TrafficAggregator agg = new TrafficAggregator(storage, logger);
            NetOptPipelineSwitcher switcher = new NetOptPipelineSwitcher(logger, agg, false);

            NetOptSession session = new NetOptSession(fakePlayer(UUID.randomUUID(), "VanillaPlayer"));
            session.setCurrentServerName("lobby");

            // 模拟 Velocity 真实管线顺序：inbound(frame-decoder -> compression-decoder -> minecraft-decoder)
            // 与 outbound(compression-encoder -> minecraft-encoder) 分离布置
            EmbeddedChannel ch = new EmbeddedChannel();
            ch.pipeline().addLast("frame-decoder", new ChannelInboundHandlerAdapter() {});
            ch.pipeline().addLast("compression-decoder", new ChannelInboundHandlerAdapter() {
                @Override
                public void channelRead(ChannelHandlerContext ctx, Object msg) {
                    // 模拟把 100 B 压缩载荷解压为 400 B 原始载荷
                    if (msg instanceof ByteBuf in) {
                        in.release();
                        ctx.fireChannelRead(Unpooled.wrappedBuffer(new byte[400]));
                    }
                }
            });
            ch.pipeline().addLast("minecraft-decoder", new ChannelInboundHandlerAdapter() {});
            ch.pipeline().addLast("compression-encoder", new ChannelOutboundHandlerAdapter() {
                @Override
                public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                    // 模拟把 1000 B 原始包压缩并加帧长头为 250 B 线上字节
                    if (msg instanceof ByteBuf in) {
                        in.release();
                        ctx.write(Unpooled.wrappedBuffer(new byte[250]), promise);
                    } else {
                        ctx.write(msg, promise);
                    }
                }
            });
            ch.pipeline().addLast("minecraft-encoder", new ChannelOutboundHandlerAdapter() {});

            switcher.injectVanillaProbes(ch, session);
            ch.runPendingTasks();

            assertTrue(session.isProbeAttached());
            List<String> names = ch.pipeline().names();
            assertTrue(names.indexOf(NetOptPipelineSwitcher.VANILLA_S2C_WIRE_PROBE)
                    < names.indexOf("compression-encoder"));
            assertTrue(names.indexOf("compression-encoder")
                    < names.indexOf(NetOptPipelineSwitcher.VANILLA_S2C_RAW_PROBE));
            assertTrue(names.indexOf(NetOptPipelineSwitcher.VANILLA_C2S_WIRE_PROBE)
                    < names.indexOf("compression-decoder"));
            assertTrue(names.indexOf("compression-decoder")
                    < names.indexOf(NetOptPipelineSwitcher.VANILLA_C2S_RAW_PROBE));

            // 发送 4 个 S2C 包（每个 1000 B 原始 -> 250 B 线上）
            for (int i = 0; i < 4; i++) {
                ch.writeOutbound(Unpooled.wrappedBuffer(new byte[1000]));
                ByteBuf out = ch.readOutbound();
                assertNotNull(out);
                assertEquals(250, out.readableBytes());
                out.release();
            }

            // 接收 2 个 C2S 包（每个 100 B 压缩帧体，含 1 B VarInt 长度 = 101 B 线上 -> 400 B 原始）
            for (int i = 0; i < 2; i++) {
                ch.writeInbound(Unpooled.wrappedBuffer(new byte[100]));
                ByteBuf in = ch.readInbound();
                assertNotNull(in);
                assertEquals(400, in.readableBytes());
                in.release();
            }

            agg.flushToDatabase();
            List<SqliteTrafficStorage.ModeSummaryRow> rows = storage.queryModeComparison("lobby", 0);
            assertEquals(1, rows.size());
            SqliteTrafficStorage.ModeSummaryRow row = rows.getFirst();
            assertEquals("VANILLA", row.protocolMode());
            assertEquals(4000, row.s2cRaw());
            assertEquals(1000, row.s2cWire());
            assertEquals(4, row.s2cPackets());
            assertEquals(4, row.s2cFrames());
            assertEquals(75.0, row.s2cSavePct(), 0.01);

            long expectedC2sWire = 2L * (VarIntCodec.encodedSize(100) + 100);
            assertEquals(800, row.c2sRaw());
            assertEquals(expectedC2sWire, row.c2sWire());
            assertEquals(2, row.c2sPackets());

            ch.finishAndReleaseAll();
        }
    }

    @Test
    void backendTickFlushMountsBeforeHandlerAndFlushesImmediately(@TempDir Path tempDir) throws Exception {
        var logger = LoggerFactory.getLogger("test");
        try (SqliteTrafficStorage storage = new SqliteTrafficStorage(tempDir, logger)) {
            storage.init();
            TrafficAggregator agg = new TrafficAggregator(storage, logger);
            NetOptPipelineSwitcher switcher = new NetOptPipelineSwitcher(logger, agg, false);

            for (boolean flushOnChannelFlush : new boolean[]{false, true}) {
                EmbeddedChannel client = new EmbeddedChannel();
                client.freezeTime();
                EmbeddedChannel backend = new EmbeddedChannel();
                backend.freezeTime();

                NetOptSession session = new NetOptSession(fakePlayer(UUID.randomUUID(), "FlushPlayer"));
                NetOptBatchZstdEncoder encoder = new NetOptBatchZstdEncoder(
                        NetOptCodecConfig.defaultS2c(true, true).withFlushOnChannelFlush(flushOnChannelFlush));
                client.pipeline().addLast(NetOptConstants.HANDLER_FRAME_ENCODER, encoder);
                session.setActiveEncoder(encoder);
                session.forceState(NetOptSession.State.ACTIVE);

                // 模拟 Velocity MinecraftConnection：消费 channelReadComplete 后不继续向后传播
                AtomicInteger handlerReadCompletes = new AtomicInteger();
                backend.pipeline().addLast("handler", new ChannelInboundHandlerAdapter() {
                    @Override
                    public void channelReadComplete(ChannelHandlerContext ctx) {
                        handlerReadCompletes.incrementAndGet();
                        client.flush();
                        // 刻意不调用 super.channelReadComplete(ctx)，还原 Velocity 真实行为
                    }
                });

                switcher.attachBackendTickFlush(backend, session);
                backend.runPendingTasks();

                List<String> names = backend.pipeline().names();
                assertTrue(names.indexOf(NetOptPipelineSwitcher.BACKEND_TICK_FLUSH) < names.indexOf("handler"),
                        "Tick flush listener must be placed before Velocity handler: " + names);

                client.write(Unpooled.wrappedBuffer(new byte[10]));
                backend.pipeline().fireChannelReadComplete();
                client.runPendingTasks();

                assertEquals(1, handlerReadCompletes.get(), "Velocity handler must still receive channelReadComplete");
                assertEquals(0, encoder.bufferedPackets(),
                        "10B sample must flush immediately on readComplete even when flushOnChannelFlush=" + flushOnChannelFlush);
                assertEquals(1, client.outboundMessages().size());

                backend.finishAndReleaseAll();
                client.finishAndReleaseAll();
            }
        }
    }

    @Test
    void switchFailureTerminatesSessionAndDoesNotInvokeOnSuccess(@TempDir Path tempDir) throws Exception {
        var logger = LoggerFactory.getLogger("test");
        try (SqliteTrafficStorage storage = new SqliteTrafficStorage(tempDir, logger)) {
            storage.init();
            TrafficAggregator agg = new TrafficAggregator(storage, logger);
            NetOptPipelineSwitcher switcher = new NetOptPipelineSwitcher(logger, agg, false);

            NetOptSession session = new NetOptSession(fakePlayer(UUID.randomUUID(), "BrokenSwitchPlayer"));
            EmbeddedChannel ch = new EmbeddedChannel();
            // 预先关闭 Channel 模拟切换前连接失效
            ch.close();

            AtomicBoolean successCalled = new AtomicBoolean(false);
            AtomicReference<Throwable> failureRef = new AtomicReference<>();
            switcher.switchToNetOpt(
                    ch,
                    session,
                    NetOptCodecConfig.defaultS2c(true, true),
                    () -> successCalled.set(true),
                    failureRef::set
            );
            ch.runPendingTasks();

            assertFalse(successCalled.get(), "onSuccess must not run when switch fails");
            assertNotNull(failureRef.get(), "onFailure must be invoked");
            assertEquals(NetOptSession.State.DISCONNECTED, session.state());
            assertFalse(ch.isOpen());
        }
    }

    @Test
    void midSwitchExceptionClosesChannelAndReportsFailure(@TempDir Path tempDir) throws Exception {
        var logger = LoggerFactory.getLogger("test");
        try (SqliteTrafficStorage storage = new SqliteTrafficStorage(tempDir, logger)) {
            storage.init();
            TrafficAggregator agg = new TrafficAggregator(storage, logger);
            NetOptPipelineSwitcher switcher = new NetOptPipelineSwitcher(logger, agg, false);

            NetOptSession session = new NetOptSession(fakePlayer(UUID.randomUUID(), "PartialSwitchPlayer"));
            EmbeddedChannel ch = new EmbeddedChannel();
            // 预先放入同名编码器，制造安装 decoder 后安装 encoder 时的 IllegalArgumentException (Duplicate handler name)
            ch.pipeline().addLast("frame-decoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast(NetOptConstants.HANDLER_FRAME_ENCODER, new ChannelHandlerAdapter() {});

            AtomicBoolean successCalled = new AtomicBoolean(false);
            AtomicReference<Throwable> failureRef = new AtomicReference<>();
            switcher.switchToNetOpt(
                    ch,
                    session,
                    NetOptCodecConfig.defaultS2c(true, true),
                    () -> successCalled.set(true),
                    failureRef::set
            );
            ch.runPendingTasks();

            assertFalse(successCalled.get(), "onSuccess must not run after partial switch failure");
            assertNotNull(failureRef.get(), "onFailure must receive the mid-switch exception");
            assertEquals(NetOptSession.State.DISCONNECTED, session.state());
            assertFalse(ch.isOpen(), "Channel must be closed after partial switch failure");
        }
    }

    @Test
    void sessionCacheNegotiationAndEndToEndStatsRecordTrueRawBytesAndCacheHits(@TempDir Path tempDir) throws Exception {
        var logger = LoggerFactory.getLogger("test-cache-switch");
        try (SqliteTrafficStorage storage = new SqliteTrafficStorage(tempDir, logger)) {
            storage.init();
            TrafficAggregator agg = new TrafficAggregator(storage, logger);
            NetOptPipelineSwitcher switcher = new NetOptPipelineSwitcher(logger, agg, true);

            // 服务端配置 2048 槽 / 32 MB，客户端回报上限 512 槽 / 16 MB -> 最终交集 512 槽 / 16 MB
            var serverCache = NetOptCodecConfig.SessionCacheConfig.of(2048, 32 * 1024 * 1024, 4096, 512 * 1024);
            NetOptCodecConfig serverBase = NetOptCodecConfig.defaultS2c(true, true, serverCache);
            NegotiatePayload neg = NegotiatePayload.create(
                    serverBase.zstdEnabled(), serverBase.windowLog(), serverBase.maxBatchBytes(), serverBase.sessionCache());
            NegotiatePayload decodedNeg = NegotiatePayload.fromBytes(neg.toBytes());

            AckPayload ack = new AckPayload(NetOptConstants.PROTOCOL_VERSION, NetOptConstants.CAP_ALL, 512, 16 * 1024 * 1024);
            AckPayload decodedAck = AckPayload.fromBytes(ack.toBytes());

            byte negotiatedCaps = (byte) (decodedNeg.caps() & decodedAck.acceptedCaps());
            var effectiveCache = decodedNeg.sessionCache()
                    .intersectClientLimits(decodedAck.maxSlots(), decodedAck.maxCacheBytes());
            assertTrue(effectiveCache.enabled());
            assertEquals(512, effectiveCache.maxSlots());
            assertEquals(16 * 1024 * 1024, effectiveCache.maxCacheBytes());

            NetOptCodecConfig serverActive = serverBase.withNegotiated(
                    negotiatedCaps, decodedNeg.windowLog(), decodedNeg.maxBatchBytes(), effectiveCache);
            NetOptCodecConfig clientActive = NetOptCodecConfig.fromNegotiatedCaps(
                    negotiatedCaps, decodedNeg.windowLog(), decodedNeg.maxBatchBytes(), effectiveCache);

            NetOptSession session = new NetOptSession(fakePlayer(UUID.randomUUID(), "CachePlayer"));
            session.setCurrentServerName("survival");
            session.setAcceptedCaps(negotiatedCaps);
            session.setNegotiatedSessionCache(effectiveCache);

            EmbeddedChannel velocityCh = new EmbeddedChannel();
            velocityCh.freezeTime();
            velocityCh.pipeline().addLast("cipher-decoder", new ChannelHandlerAdapter() {});
            velocityCh.pipeline().addLast("cipher-encoder", new ChannelHandlerAdapter() {});
            velocityCh.pipeline().addLast("frame-decoder", new ChannelHandlerAdapter() {});
            velocityCh.pipeline().addLast("frame-encoder", new ChannelHandlerAdapter() {});
            velocityCh.pipeline().addLast("compression-decoder", new ChannelHandlerAdapter() {});
            velocityCh.pipeline().addLast("compression-encoder", new ChannelHandlerAdapter() {});
            velocityCh.pipeline().addLast("via-encoder", new ChannelHandlerAdapter() {});
            velocityCh.pipeline().addLast("minecraft-encoder", new ChannelHandlerAdapter() {});

            AtomicBoolean switched = new AtomicBoolean(false);
            switcher.switchToNetOpt(velocityCh, session, serverActive, () -> switched.set(true));
            velocityCh.runPendingTasks();
            assertTrue(switched.get());
            assertEquals(NetOptSession.State.ACTIVE, session.state());
            assertTrue(session.activeEncoder().isSessionCacheEnabled());

            EmbeddedChannel clientCh = new EmbeddedChannel(new NetOptFrameDecoder(clientActive, false));
            try {
                byte[] chunk16k = new byte[16 * 1024];
                byte[] chunk80k = new byte[80 * 1024];
                java.util.Random rng = new java.util.Random(4242L);
                rng.nextBytes(chunk16k);
                rng.nextBytes(chunk80k);

                // 发送两次 16KB + 两次 80KB（后两次均应命中 S2C 会话缓存）
                for (byte[] pkt : List.of(chunk16k, chunk16k, chunk80k, chunk80k)) {
                    velocityCh.writeOneOutbound(Unpooled.wrappedBuffer(pkt));
                    velocityCh.writeOutbound(NetOptSignal.FLUSH_NOW);
                    ByteBuf wire;
                    while ((wire = velocityCh.readOutbound()) != null) {
                        clientCh.writeInbound(wire);
                    }
                    ByteBuf restored = clientCh.readInbound();
                    assertNotNull(restored);
                    byte[] actual = new byte[restored.readableBytes()];
                    restored.readBytes(actual);
                    restored.release();
                    assertArrayEquals(pkt, actual);
                }

                agg.flushToDatabase();
                List<SqliteTrafficStorage.ModeSummaryRow> rows = storage.queryModeComparison("survival", 0);
                assertEquals(1, rows.size());
                SqliteTrafficStorage.ModeSummaryRow row = rows.getFirst();
                long expectedRaw = 2L * chunk16k.length + 2L * chunk80k.length;
                assertEquals(expectedRaw, row.s2cRaw(), "s2c_raw must count full original packet bytes");
                assertEquals(4, row.s2cPackets());
                assertEquals(2, row.s2cCacheHits());
                assertEquals((long) chunk16k.length + chunk80k.length, row.s2cCacheHitBytes());
                assertEquals(50.0, row.s2cCacheHitRatePct(), 0.01);
                assertTrue(row.s2cWire() < expectedRaw);
            } finally {
                velocityCh.finishAndReleaseAll();
                clientCh.finishAndReleaseAll();
            }
        }
    }
}
