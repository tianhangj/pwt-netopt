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
import java.util.function.Consumer;

/**
 * 负责在 Netty EventLoop 线程原子切换 Velocity 公网/后端 Pipeline：
 * <ul>
 *   <li>NetOpt 玩家：在 {@code cipher} 内侧、{@code via/minecraft-decoder} 外侧原子替换原 {@code frame}/{@code compression}；</li>
 *   <li>Vanilla 回退玩家：为 S2C 与 C2S 分别在压缩编码器/解码器内外挂载只读计数探针以精确对比压缩比；</li>
 *   <li>后端连接：在 {@code handler}（Velocity {@code MinecraftConnection}）之前监听 {@code channelReadComplete} 并先向后传播再触发公网批帧 Flush。</li>
 * </ul>
 */
public final class NetOptPipelineSwitcher {
    public static final String PONG_PROBE_NAME = "pwt-netopt-pong-probe";
    public static final String VANILLA_S2C_WIRE_PROBE = "pwt-netopt-vanilla-s2c-wire";
    public static final String VANILLA_S2C_RAW_PROBE = "pwt-netopt-vanilla-s2c-raw";
    public static final String VANILLA_C2S_WIRE_PROBE = "pwt-netopt-vanilla-c2s-wire";
    public static final String VANILLA_C2S_RAW_PROBE = "pwt-netopt-vanilla-c2s-raw";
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
     * 兼容调用方签名：切换失败时自动关闭会话并触发回调。
     */
    public void switchToNetOpt(Channel channel, NetOptSession session, NetOptCodecConfig codecConfig, Runnable onDone) {
        switchToNetOpt(channel, session, codecConfig, onDone, err -> onDone.run());
    }

    /**
     * 在客户端 Channel 的 EventLoop 线程中原子替换 {@code frame}/{@code compression} 为 NetOpt 传输层。
     * <p>
     * 若切换过程中发生异常或部分失败，绝不放行至半切换状态：立即释放新建原生资源、关闭连接并回调 {@code onFailure}。
     */
    public void switchToNetOpt(Channel channel,
                               NetOptSession session,
                               NetOptCodecConfig codecConfig,
                               Runnable onSuccess,
                               Consumer<Throwable> onFailure) {
        if (channel == null || !channel.isActive()) {
            session.forceState(NetOptSession.State.DISCONNECTED);
            if (onFailure != null) {
                onFailure.accept(new IllegalStateException("Client channel is null or inactive before switch"));
            }
            return;
        }
        Runnable switchTask = () -> {
            NetOptFrameDecoder decoder = null;
            NetOptBatchZstdEncoder encoder = null;
            boolean decoderAdded = false;
            boolean encoderAdded = false;
            try {
                if (!channel.isActive()) {
                    throw new IllegalStateException("Client channel became inactive before pipeline switch");
                }
                ChannelPipeline pipeline = channel.pipeline();
                // 保留 PONG_PROBE_NAME 直至消费迟到的探测 Pong 或 ServerPostConnectEvent 进入 PLAY，避免晚到的哨兵 Pong 泄漏到后端
                removeVanillaProbes(pipeline);

                if (pipeline.get(NetOptConstants.HANDLER_FRAME_DECODER) != null) {
                    if (onSuccess != null) {
                        onSuccess.run();
                    }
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

                    @Override
                    public void onS2cCacheEvent(long rawBytes, boolean hit) {
                        onS2cCacheEvent(rawBytes, hit, !hit, 0, true);
                    }

                    @Override
                    public void onS2cCacheEvent(long rawBytes, boolean hit, boolean store, int evictedCount, boolean largeCandidate) {
                        aggregator.recordS2cCacheEvent(
                                session.currentServerName(),
                                session.uuid().toString(),
                                session.username(),
                                "NETOPT",
                                rawBytes,
                                hit,
                                store,
                                evictedCount,
                                largeCandidate
                        );
                    }
                };

                decoder = new NetOptFrameDecoder(codecConfig, true, observer);
                encoder = new NetOptBatchZstdEncoder(codecConfig, observer);
                // P1: 切换发生在 CONFIGURATION 阶段，启用即时刷出保障 FinishConfiguration 等控制帧绝不因 0ms 配置卡住，
                // 进入 PLAY（ServerPostConnectEvent）后再恢复微批策略。
                encoder.setImmediateFlushMode(true);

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
                decoderAdded = true;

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
                encoderAdded = true;

                removeIfPresent(pipeline, oldFrameDec);
                removeIfPresent(pipeline, oldFrameEnc);
                removeIfPresent(pipeline, oldCompDec);
                removeIfPresent(pipeline, oldCompEnc);

                session.setActiveEncoder(encoder);
                session.forceState(NetOptSession.State.ACTIVE);

                if (debugPipeline && loggedSampleSwitch.compareAndSet(false, true)) {
                    NetOptCodecConfig.SessionCacheConfig sc = codecConfig.sessionCache();
                    NetOptCodecConfig.LargePacketConfig lc = codecConfig.largePacket();
                    logger.info("[pwt-netopt Debug] 玩家 {} 已切换 Pipeline (largeSplit={} w={} l={} cdc={}, sessionCache={}, slots={}, maxMB={}): {}",
                            session.username(),
                            lc.enabled(),
                            lc.windowLog(),
                            lc.compressionLevel(),
                            lc.cdcEnabled(),
                            sc.enabled(),
                            sc.maxSlots(),
                            sc.maxCacheBytes() / (1024 * 1024),
                            pipeline.names());
                }
                if (onSuccess != null) {
                    onSuccess.run();
                }
            } catch (Throwable t) {
                logger.error("[pwt-netopt] 玩家 {} 切换 NetOpt Pipeline 失败，终止会话防止半切换状态", session.username(), t);
                if (decoder != null && !decoderAdded) {
                    decoder.close();
                }
                if (encoder != null && !encoderAdded) {
                    encoder.close();
                }
                session.forceState(NetOptSession.State.DISCONNECTED);
                try {
                    if (channel.isOpen()) {
                        channel.close();
                    }
                } catch (Throwable ignored) {
                }
                if (onFailure != null) {
                    onFailure.accept(t);
                }
            }
        };

        if (channel.eventLoop().inEventLoop()) {
            switchTask.run();
        } else {
            channel.eventLoop().execute(switchTask);
        }
    }

    /**
     * 为原版回退（VANILLA）玩家分别注入出站（S2C）与入站（C2S）只读流量探针，不改变任何线上字节。
     * <ul>
     *   <li>S2C：围绕 {@code compression-encoder}（或 {@code frame-encoder}）布置 raw/wire 探针；</li>
     *   <li>C2S：围绕 {@code compression-decoder}（或紧随 {@code frame-decoder}）布置 wire/raw 探针。</li>
     * </ul>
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

            // 1. 出站 S2C 探针：围绕 compression-encoder（优先）或 frame-encoder
            String compEnc = findExactOrContaining(names, "compression-encoder");
            String frameEnc = findExactOrContaining(names, "frame-encoder");
            String s2cAnchor = compEnc != null ? compEnc : frameEnc;
            if (s2cAnchor != null) {
                if (pipeline.get(VANILLA_S2C_WIRE_PROBE) == null) {
                    pipeline.addBefore(s2cAnchor, VANILLA_S2C_WIRE_PROBE, new VanillaTrafficProbeHandler(
                            aggregator, session::currentServerName, uuidStr, session.username(),
                            VanillaTrafficProbeHandler.Role.S2C_WIRE
                    ));
                }
                if (pipeline.get(VANILLA_S2C_RAW_PROBE) == null) {
                    pipeline.addAfter(s2cAnchor, VANILLA_S2C_RAW_PROBE, new VanillaTrafficProbeHandler(
                            aggregator, session::currentServerName, uuidStr, session.username(),
                            VanillaTrafficProbeHandler.Role.S2C_RAW
                    ));
                }
            }

            // 2. 入站 C2S 探针：围绕 compression-decoder，或无压缩时紧随 frame-decoder
            names = pipeline.names();
            String compDec = findExactOrContaining(names, "compression-decoder");
            String frameDec = findExactOrContaining(names, "frame-decoder");
            if (compDec != null) {
                if (pipeline.get(VANILLA_C2S_WIRE_PROBE) == null) {
                    pipeline.addBefore(compDec, VANILLA_C2S_WIRE_PROBE, new VanillaTrafficProbeHandler(
                            aggregator, session::currentServerName, uuidStr, session.username(),
                            VanillaTrafficProbeHandler.Role.C2S_WIRE
                    ));
                }
                if (pipeline.get(VANILLA_C2S_RAW_PROBE) == null) {
                    pipeline.addAfter(compDec, VANILLA_C2S_RAW_PROBE, new VanillaTrafficProbeHandler(
                            aggregator, session::currentServerName, uuidStr, session.username(),
                            VanillaTrafficProbeHandler.Role.C2S_RAW
                    ));
                }
            } else if (frameDec != null) {
                if (pipeline.get(VANILLA_C2S_WIRE_PROBE) == null) {
                    pipeline.addAfter(frameDec, VANILLA_C2S_WIRE_PROBE, new VanillaTrafficProbeHandler(
                            aggregator, session::currentServerName, uuidStr, session.username(),
                            VanillaTrafficProbeHandler.Role.C2S_UNCOMPRESSED
                    ));
                }
            }

            session.setProbeAttached(true);
            if (debugPipeline) {
                logger.info("[pwt-netopt Debug] VANILLA 玩家 {} 探针已注入: {}", session.username(), pipeline.names());
            }
        });
    }

    /**
     * 挂载后端子服 {@code channelReadComplete} 监听器，实现 Tick/读批次对齐的零等待批帧 Flush。
     * <p>
     * 必须挂在 Velocity {@code handler}（{@code MinecraftConnection}）之前：因为 Velocity 的
     * {@code MinecraftConnection.channelReadComplete} 消费事件后不会向后传播。
     * 本监听先调用 {@code super.channelReadComplete(ctx)} 让 {@code MinecraftConnection} 完成本轮处理，再触发公网批帧 Flush。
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
            ChannelInboundHandlerAdapter tickFlushHandler = new ChannelInboundHandlerAdapter() {
                @Override
                public void channelReadComplete(ChannelHandlerContext ctx) throws Exception {
                    super.channelReadComplete(ctx);
                    NetOptBatchZstdEncoder encoder = session.activeEncoder();
                    if (encoder != null && session.state() == NetOptSession.State.ACTIVE) {
                        encoder.requestTickFlush();
                    }
                }
            };
            if (pipeline.get("handler") != null) {
                pipeline.addBefore("handler", BACKEND_TICK_FLUSH, tickFlushHandler);
            } else {
                pipeline.addLast(BACKEND_TICK_FLUSH, tickFlushHandler);
            }
            session.setBackendChannel(backendChannel);
        });
    }

    /**
     * 临时插入顺序感知的 ACK + Pong 哨兵拦截器（1-RTT 瞬时判定未装模组原版客户端）。
     * <p>
     * <ul>
     *   <li>在 Netty EventLoop 入站路径按字节流顺序记录 {@code pwt_netopt:ack_v1} 已到达（早于 Velocity 异步事件派发），
     *       避免 ACK 尚未在事件线程执行时被紧随其后的探测 Pong 抢先触发未安装分支误踢；</li>
     *   <li>始终在代理本地消费匹配的哨兵 Pong（不向后端转发），并在消费后自移除；</li>
     *   <li>若 ACK 正在处理或后续校验失败，仍由正常 ACK 载荷校验与握手超时兜底。</li>
     * </ul>
     */
    public void attachPongProbe(Channel channel,
                                VelocityChannelAccessor accessor,
                                int magicId,
                                Runnable onPongReceived) {
        attachPongProbe(channel, accessor, magicId, NetOptConstants.CHANNEL_ACK, onPongReceived);
    }

    public void attachPongProbe(Channel channel,
                                VelocityChannelAccessor accessor,
                                int magicId,
                                String ackChannel,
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
                private boolean ackSeenOnWire;

                @Override
                public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
                    if (ackChannel != null && accessor.isPluginMessageForChannel(msg, ackChannel)) {
                        ackSeenOnWire = true;
                    }
                    if (accessor.isMatchingPongPacket(msg, magicId)) {
                        removeIfPresent(ctx.pipeline(), PONG_PROBE_NAME);
                        // 仅当入站流中尚未出现 ACK 时判定为未装模组；否则仅消费哨兵 Pong，放行异步 ACK 处理
                        if (!ackSeenOnWire && onPongReceived != null) {
                            onPongReceived.run();
                        }
                        // 消费探测 Pong，避免干扰 Velocity 自身会话状态机或泄漏到后端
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

    private static void removeVanillaProbes(ChannelPipeline pipeline) {
        removeIfPresent(pipeline, VANILLA_S2C_WIRE_PROBE);
        removeIfPresent(pipeline, VANILLA_S2C_RAW_PROBE);
        removeIfPresent(pipeline, VANILLA_C2S_WIRE_PROBE);
        removeIfPresent(pipeline, VANILLA_C2S_RAW_PROBE);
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
