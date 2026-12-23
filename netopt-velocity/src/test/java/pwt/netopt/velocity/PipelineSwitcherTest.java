package pwt.netopt.velocity;

import com.velocitypowered.api.proxy.Player;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.velocity.pipeline.NetOptPipelineSwitcher;
import pwt.netopt.velocity.pipeline.NetOptSession;
import pwt.netopt.velocity.stats.SqliteTrafficStorage;
import pwt.netopt.velocity.stats.TrafficAggregator;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class PipelineSwitcherTest {

    @Test
    void replacesFrameAndCompressionInsideCipherOutsideVia(@TempDir Path tempDir) throws Exception {
        var logger = LoggerFactory.getLogger("test");
        try (SqliteTrafficStorage storage = new SqliteTrafficStorage(tempDir, logger)) {
            storage.init();
            TrafficAggregator agg = new TrafficAggregator(storage, logger);
            NetOptPipelineSwitcher switcher = new NetOptPipelineSwitcher(logger, agg, true);

            UUID uuid = UUID.randomUUID();
            Player fakePlayer = (Player) Proxy.newProxyInstance(
                    Player.class.getClassLoader(),
                    new Class[]{Player.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "getUniqueId" -> uuid;
                        case "getUsername" -> "TestPlayer";
                        default -> null;
                    }
            );
            NetOptSession session = new NetOptSession(fakePlayer);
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

            UUID uuid = UUID.randomUUID();
            Player fakePlayer = (Player) Proxy.newProxyInstance(
                    Player.class.getClassLoader(),
                    new Class[]{Player.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "getUniqueId" -> uuid;
                        case "getUsername" -> "CipherSplitPlayer";
                        default -> null;
                    }
            );
            NetOptSession session = new NetOptSession(fakePlayer);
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
    void vanillaProbeDoesNotMutateByteBufs(@TempDir Path tempDir) throws Exception {
        var logger = LoggerFactory.getLogger("test");
        try (SqliteTrafficStorage storage = new SqliteTrafficStorage(tempDir, logger)) {
            storage.init();
            TrafficAggregator agg = new TrafficAggregator(storage, logger);
            NetOptPipelineSwitcher switcher = new NetOptPipelineSwitcher(logger, agg, false);

            UUID uuid = UUID.randomUUID();
            Player fakePlayer = (Player) Proxy.newProxyInstance(
                    Player.class.getClassLoader(),
                    new Class[]{Player.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "getUniqueId" -> uuid;
                        case "getUsername" -> "VanillaPlayer";
                        default -> null;
                    }
            );
            NetOptSession session = new NetOptSession(fakePlayer);
            session.setCurrentServerName("lobby");

            EmbeddedChannel ch = new EmbeddedChannel();
            ch.pipeline().addLast("compression-decoder", new ChannelHandlerAdapter() {});
            ch.pipeline().addLast("minecraft-decoder", new ChannelHandlerAdapter() {});

            switcher.injectVanillaProbes(ch, session);
            ch.runPendingTasks();

            assertTrue(session.isProbeAttached());
            assertTrue(ch.pipeline().names().contains(NetOptPipelineSwitcher.VANILLA_WIRE_PROBE));
            assertTrue(ch.pipeline().names().contains(NetOptPipelineSwitcher.VANILLA_RAW_PROBE));

            ByteBuf sample = Unpooled.wrappedBuffer(new byte[]{1, 2, 3, 4, 5});
            ch.writeOutbound(sample);
            ByteBuf out = ch.readOutbound();
            assertEquals(5, out.readableBytes());
            out.release();

            ch.finishAndReleaseAll();
        }
    }
}
