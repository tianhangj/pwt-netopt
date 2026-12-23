package pwt.netopt.velocity.pipeline;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelPipeline;
import org.slf4j.Logger;
import pwt.netopt.core.codec.NetOptBatchZstdEncoder;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.NetOptFrameDecoder;
import pwt.netopt.core.codec.TrafficObserver;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.velocity.stats.TrafficAggregator;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 负责在 Netty EventLoop 线程原子切换 Velocity 公网/后端 Pipeline：
 * <ul>
 *   <li>NetOpt 玩家：在 {@code cipher} 内侧、{@code via/minecraft-decoder} 外侧原子替换原 {@code frame}/{@code compression}；</li>
 *   <li>Vanilla 回退玩家：在原版 {@code compression} 内外挂载只读计数探针以精确对比压缩比；</li>
 *   <li>后端连接：在 {@code channelReadComplete} 触发公网 {@link NetOptBatchZstdEncoder#requestTickFlush()} 实现 Tick 对齐零等待合帧。</li>
 * </ul>
 */
public final class NetOptPipelineSwitcher {
    public static final String PONG_PROBE_NAME = "pwt-netopt-pong-probe";
    public static final String VANILLA_WIRE_PROBE = "pwt-netopt-vanilla-wire";
    public static final String VANILLA_RAW_PROBE = "pwt-netopt-vanilla-raw";
    public static final String BACKEND_TICK_FLUSH = "pwt-netopt-tick-flush";

    private final Logger logger;
    private final TrafficAggregator aggregator;
    private final boolean debugPipeline;
    private final AtomicBoolean loggedSampleSwitch = new AtomicBoolean(false);

    public NetOptPipelineSwitcher(Logger logger, TrafficAggregator aggregator, boolean debugPipeline) {
        this.logger = logger;
        this.aggregator = aggregator;
        this.debugPipeline = debugPipeline;
    }

    /**
     * 在客户端 Channel 的 EventLoop 线程中原子替换 {@code frame}/{@code compression} 为 NetOpt 传输层。
     */
    public void switchToNetOpt(Channel channel, NetOptSession session, NetOptCodecConfig codecConfig, Runnable onDone) {
        Runnable switchTask = () -> {
            try {
                if (!channel.isActive()) {
                    onDone.run();
                    return;
                }
                ChannelPipeline pipeline = channel.pipeline();
                removeIfPresent(pipeline, PONG_PROBE_NAME);
                removeIfPresent(pipeline, VANILLA_WIRE_PROBE);
                removeIfPresent(pipeline, VANILLA_RAW_PROBE);

                if (pipeline.get(NetOptConstants.HANDLER_FRAME_DECODER) != null) {
                    onDone.run();
                    return;
                }

                TrafficObserver observer = new TrafficObserver() {
                    @Override
                    public void onS2cFrame(long rawBytes, long wireBytes, int packetCount, int frameCount) {
                        aggregator.recordS2c(
                                session.currentServerName(),
                                session.uuid().toString(),
                                session.username(),
                                "NETOPT",
                                rawBytes, wireBytes, packetCount, frameCount
                        );
                    }

                    @Override
                    public void onC2sFrame(long rawBytes, long wireBytes, int packetCount) {
                        aggregator.recordC2s(
                                session.currentServerName(),
                                session.uuid().toString(),
                                session.username(),
                                "NETOPT",
                                rawBytes, wireBytes, packetCount
                        );
                    }
                };

                NetOptFrameDecoder decoder = new NetOptFrameDecoder(codecConfig, true, observer);
                NetOptBatchZstdEncoder encoder = new NetOptBatchZstdEncoder(codecConfig, observer);

                // 分别按入站/出站锚点替换，严格保证双方都在 cipher 明文侧、via/minecraft-codec 外侧
                List<String> names = pipeline.names();
                String cipherDecAnchor = findFirstContaining(names, "cipher-decoder", "cipher");
                String cipherEncAnchor = findFirstContaining(names, "cipher-encoder", "cipher");
                String decoderAnchor = findFirstContaining(names, "via-decoder", "minecraft-decoder", "decoder");
                String encoderAnchor = findFirstContaining(names, "via-encoder", "minecraft-encoder", "encoder");

                String oldFrameDec = findExactOrContaining(names, "frame-decoder");
                String oldFrameEnc = findExactOrContaining(names, "frame-encoder");
                String oldCompDec = findExactOrContaining(names, "compression-decoder");
                String oldCompEnc = findExactOrContaining(names, "compression-encoder");

                if (oldFrameDec != null) {
                    pipeline.addAfter(oldFrameDec, NetOptConstants.HANDLER_FRAME_DECODER, decoder);
                } else if (oldCompDec != null) {
                    pipeline.addBefore(oldCompDec, NetOptConstants.HANDLER_FRAME_DECODER, decoder);
                } else if (cipherDecAnchor != null) {
                    pipeline.addAfter(cipherDecAnchor, NetOptConstants.HANDLER_FRAME_DECODER, decoder);
                } else if (decoderAnchor != null) {
                    pipeline.addBefore(decoderAnchor, NetOptConstants.HANDLER_FRAME_DECODER, decoder);
                } else {
                    pipeline.addFirst(NetOptConstants.HANDLER_FRAME_DECODER, decoder);
                }

                if (oldCompEnc != null) {
                    pipeline.addBefore(oldCompEnc, NetOptConstants.HANDLER_FRAME_ENCODER, encoder);
                } else if (oldFrameEnc != null) {
                    pipeline.addAfter(oldFrameEnc, NetOptConstants.HANDLER_FRAME_ENCODER, encoder);
                } else if (cipherEncAnchor != null) {
                    pipeline.addAfter(cipherEncAnchor, NetOptConstants.HANDLER_FRAME_ENCODER, encoder);
                } else if (encoderAnchor != null) {
                    pipeline.addBefore(encoderAnchor, NetOptConstants.HANDLER_FRAME_ENCODER, encoder);
                } else {
                    pipeline.addAfter(NetOptConstants.HANDLER_FRAME_DECODER, NetOptConstants.HANDLER_FRAME_ENCODER, encoder);
                }

                removeIfPresent(pipeline, oldFrameDec);
                removeIfPresent(pipeline, oldFrameEnc);
                removeIfPresent(pipeline, oldCompDec);
                removeIfPresent(pipeline, oldCompEnc);

                session.setActiveEncoder(encoder);
                session.forceState(NetOptSession.State.ACTIVE);

                if (debugPipeline && loggedSampleSwitch.compareAndSet(false, true)) {
                    logger.info("[pwt-netopt Debug] 玩家 {} 已切换 Pipeline: {}", session.username(), pipeline.names());
                }
            } catch (Throwable t) {
                logger.error("[pwt-netopt] 玩家 {} 切换 NetOpt Pipeline 失败", session.username(), t);
            } finally {
                onDone.run();
            }
        };

        if (channel.eventLoop().inEventLoop()) {
            switchTask.run();
        } else {
            channel.eventLoop().execute(switchTask);
        }
    }

    /**
     * 为原版豁免玩家注入只读流量探针（wire 侧 + raw 侧），不改变任何线上字节。
     */
    public void injectVanillaProbes(Channel channel, NetOptSession session) {
        if (channel == null || !channel.isActive() || session.isProbeAttached()) {
            return;
        }
        channel.eventLoop().execute(() -> {
            if (!channel.isActive() || session.isProbeAttached()) {
                return;
            }
            ChannelPipeline pipeline = channel.pipeline();
            List<String> names = pipeline.names();
            String uuidStr = session.uuid().toString();

            VanillaTrafficProbeHandler wireProbe = new VanillaTrafficProbeHandler(
                    aggregator, session::currentServerName, uuidStr, session.username(), true
            );
            VanillaTrafficProbeHandler rawProbe = new VanillaTrafficProbeHandler(
                    aggregator, session::currentServerName, uuidStr, session.username(), false
            );

            String compDec = findExactOrContaining(names, "compression-decoder", "compression-encoder");
            String frameDec = findExactOrContaining(names, "frame-decoder", "frame-encoder");
            String mcDec = findExactOrContaining(names, "via-decoder", "minecraft-decoder");

            if (compDec != null) {
                if (pipeline.get(VANILLA_WIRE_PROBE) == null) {
                    pipeline.addBefore(compDec, VANILLA_WIRE_PROBE, wireProbe);
                }
                if (pipeline.get(VANILLA_RAW_PROBE) == null) {
                    pipeline.addAfter(compDec, VANILLA_RAW_PROBE, rawProbe);
                }
            } else if (frameDec != null) {
                if (pipeline.get(VANILLA_WIRE_PROBE) == null) {
                    pipeline.addAfter(frameDec, VANILLA_WIRE_PROBE, wireProbe);
                }
                if (mcDec != null && pipeline.get(VANILLA_RAW_PROBE) == null) {
                    pipeline.addBefore(mcDec, VANILLA_RAW_PROBE, rawProbe);
                }
            }
            session.setProbeAttached(true);
            if (debugPipeline) {
                logger.info("[pwt-netopt Debug] VANILLA 玩家 {} 探针已注入: {}", session.username(), pipeline.names());
            }
        });
    }

    /**
     * 挂载后端子服 {@code channelReadComplete} 监听器，实现 Tick 对齐的零等待批帧 Flush。
     */
    public void attachBackendTickFlush(Channel backendChannel, NetOptSession session) {
        if (backendChannel == null || !backendChannel.isActive()) {
            return;
        }
        backendChannel.eventLoop().execute(() -> {
            if (!backendChannel.isActive()) {
                return;
            }
            ChannelPipeline pipeline = backendChannel.pipeline();
            removeIfPresent(pipeline, BACKEND_TICK_FLUSH);
            pipeline.addLast(BACKEND_TICK_FLUSH, new ChannelInboundHandlerAdapter() {
                @Override
                public void channelReadComplete(ChannelHandlerContext ctx) throws Exception {
                    NetOptBatchZstdEncoder encoder = session.activeEncoder();
                    if (encoder != null && session.state() == NetOptSession.State.ACTIVE) {
                        encoder.requestTickFlush();
                    }
                    super.channelReadComplete(ctx);
                }
            });
            session.setBackendChannel(backendChannel);
        });
    }

    /**
     * 临时插入 Pong 哨兵拦截器（1-RTT 瞬时判定未装模组原版客户端）。
     */
    public void attachPongProbe(Channel channel,
                                VelocityChannelAccessor accessor,
                                int magicId,
                                Runnable onPongReceived) {
        if (channel == null || !channel.isActive()) {
            return;
        }
        channel.eventLoop().execute(() -> {
            if (!channel.isActive()) {
                return;
            }
            ChannelPipeline pipeline = channel.pipeline();
            removeIfPresent(pipeline, PONG_PROBE_NAME);
            ChannelInboundHandlerAdapter probe = new ChannelInboundHandlerAdapter() {
                @Override
                public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
                    if (accessor.isMatchingPongPacket(msg, magicId)) {
                        removeIfPresent(ctx.pipeline(), PONG_PROBE_NAME);
                        onPongReceived.run();
                        // 消费探测 Pong，避免干扰 Velocity 自身会话状态机
                        return;
                    }
                    super.channelRead(ctx, msg);
                }
            };
            if (pipeline.get("handler") != null) {
                pipeline.addBefore("handler", PONG_PROBE_NAME, probe);
            } else {
                pipeline.addLast(PONG_PROBE_NAME, probe);
            }
        });
    }

    public void removePongProbe(Channel channel) {
        if (channel == null || !channel.isActive()) {
            return;
        }
        channel.eventLoop().execute(() -> removeIfPresent(channel.pipeline(), PONG_PROBE_NAME));
    }

    private static void removeIfPresent(ChannelPipeline pipeline, String name) {
        if (name != null && pipeline.get(name) != null) {
            pipeline.remove(name);
        }
    }

    private static String findFirstContaining(List<String> names, String... keywords) {
        for (String kw : keywords) {
            for (String n : names) {
                if (n.toLowerCase().contains(kw)) {
                    return n;
                }
            }
        }
        return null;
    }

    private static String findExactOrContaining(List<String> names, String... candidates) {
        for (String c : candidates) {
            if (names.contains(c)) {
                return c;
            }
        }
        return findFirstContaining(names, candidates);
    }
}
