package pwt.netopt.velocity;

import com.google.inject.Inject;
import com.velocitypowered.api.event.EventTask;
import com.velocitypowered.api.event.Subscribe;
import com.velocitypowered.api.event.connection.DisconnectEvent;
import com.velocitypowered.api.event.connection.PluginMessageEvent;
import com.velocitypowered.api.event.player.ServerPostConnectEvent;
import com.velocitypowered.api.event.player.configuration.PlayerConfigurationEvent;
import com.velocitypowered.api.event.proxy.ProxyInitializeEvent;
import com.velocitypowered.api.event.proxy.ProxyShutdownEvent;
import com.velocitypowered.api.plugin.Plugin;
import com.velocitypowered.api.plugin.annotation.DataDirectory;
import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.ProxyServer;
import com.velocitypowered.api.proxy.ServerConnection;
import com.velocitypowered.api.proxy.messages.MinecraftChannelIdentifier;
import com.velocitypowered.api.scheduler.ScheduledTask;
import io.netty.channel.Channel;
import net.kyori.adventure.text.Component;
import net.kyori.adventure.text.minimessage.MiniMessage;
import org.slf4j.Logger;
import pwt.netopt.core.codec.NetOptBatchZstdEncoder;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.ZstdNativeAvailability;
import pwt.netopt.core.protocol.AckPayload;
import pwt.netopt.core.protocol.NegotiateParamsPayload;
import pwt.netopt.core.protocol.NegotiatePayload;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.velocity.command.NetOptCommand;
import pwt.netopt.velocity.config.VelocityPluginConfig;
import pwt.netopt.velocity.pipeline.NetOptPipelineSwitcher;
import pwt.netopt.velocity.pipeline.NetOptSession;
import pwt.netopt.velocity.pipeline.VelocityChannelAccessor;
import pwt.netopt.velocity.stats.SqliteTrafficStorage;
import pwt.netopt.velocity.stats.TrafficAggregator;

import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * {@code pwt-netopt} Velocity 代理插件主入口。
 * <p>
 * 不拦截 STATUS / LOGIN 阶段，{@link PluginMessageEvent} 仅消费 {@code pwt_netopt:} 命名空间，
 * 与 LuckPerms-Velocity、VelocityWhitelist、ServerListPlus、Essential-Playerinfo-Plugin、pwt-nickname 完全共存。
 */
@Plugin(
        id = "pwt-netopt",
        name = "pwt-netopt",
        version = "1.0.0",
        description = "Pure transport-layer network optimization (Tick-aligned micro-batching + streaming Zstd + zero-PacketEvents SQLite stats)",
        authors = {"PWT"}
)
public final class NetOptVelocityPlugin {
    private static final MinecraftChannelIdentifier CH_NEGOTIATE =
            MinecraftChannelIdentifier.from(NetOptConstants.CHANNEL_NEGOTIATE);
    private static final MinecraftChannelIdentifier CH_PARAMS_V2 =
            MinecraftChannelIdentifier.from(NetOptConstants.CHANNEL_PARAMS_V2);
    private static final MinecraftChannelIdentifier CH_ACK =
            MinecraftChannelIdentifier.from(NetOptConstants.CHANNEL_ACK);
    private static final MinecraftChannelIdentifier CH_SWITCH =
            MinecraftChannelIdentifier.from(NetOptConstants.CHANNEL_SWITCH);
    private static final MinecraftChannelIdentifier CH_SWITCH_READY =
            MinecraftChannelIdentifier.from(NetOptConstants.CHANNEL_SWITCH_READY);
    private static final byte[] EMPTY_BYTES = new byte[0];

    private final ProxyServer proxy;
    private final Logger logger;
    private final Path dataDirectory;
    private final VelocityPluginConfig config;
    private final VelocityChannelAccessor channelAccessor;
    private final Map<UUID, NetOptSession> sessions = new ConcurrentHashMap<>();

    private SqliteTrafficStorage storage;
    private TrafficAggregator aggregator;
    private NetOptPipelineSwitcher switcher;
    private ScheduledTask flushTask;
    private ScheduledTask onlineTickTask;

    @Inject
    public NetOptVelocityPlugin(ProxyServer proxy, Logger logger, @DataDirectory Path dataDirectory) {
        this.proxy = proxy;
        this.logger = logger;
        this.dataDirectory = dataDirectory;
        this.config = new VelocityPluginConfig(dataDirectory);
        this.channelAccessor = new VelocityChannelAccessor(logger);
    }

    @Subscribe
    public void onProxyInitialize(ProxyInitializeEvent event) {
        try {
            config.load();
            storage = new SqliteTrafficStorage(dataDirectory, logger);
            storage.init();
            storage.purgeOlderThanDays(config.statsRetentionDays());
            aggregator = new TrafficAggregator(storage, logger);
            switcher = new NetOptPipelineSwitcher(logger, aggregator, config.debugPipeline());
        } catch (Exception e) {
            logger.error("[pwt-netopt] 初始化失败！", e);
            return;
        }

        // 注册仅属于 pwt_netopt: 的通道（含版本化 params_v2）
        proxy.getChannelRegistrar().register(CH_NEGOTIATE, CH_PARAMS_V2, CH_ACK, CH_SWITCH, CH_SWITCH_READY);

        // 注册 /netopt 管理与统计指令
        proxy.getCommandManager().register(
                proxy.getCommandManager().metaBuilder("netopt").plugin(this).build(),
                new NetOptCommand(this, proxy, config, aggregator, storage, sessions, dataDirectory.resolve("exports"))
        );

        // 定时刷盘 SQLite 与在线秒数累计
        flushTask = proxy.getScheduler()
                .buildTask(this, aggregator::flushToDatabase)
                .delay(config.statsFlushIntervalSeconds(), TimeUnit.SECONDS)
                .repeat(config.statsFlushIntervalSeconds(), TimeUnit.SECONDS)
                .schedule();

        onlineTickTask = proxy.getScheduler()
                .buildTask(this, () -> {
                    for (Player p : proxy.getAllPlayers()) {
                        NetOptSession s = sessions.get(p.getUniqueId());
                        if (s != null) {
                            NetOptSession.State st = s.state();
                            if (st != NetOptSession.State.ACTIVE && st != NetOptSession.State.VANILLA_FALLBACK) {
                                continue;
                            }
                        }
                        String protocolMode = (s != null) ? s.protocolMode() : "VANILLA";
                        String srv = p.getCurrentServer()
                                .map(sc -> sc.getServerInfo().getName())
                                .orElse(s != null ? s.currentServerName() : "unknown");
                        aggregator.recordOnlineSeconds(srv, p.getUniqueId().toString(), p.getUsername(), protocolMode, 5L);
                    }
                })
                .delay(5, TimeUnit.SECONDS)
                .repeat(5, TimeUnit.SECONDS)
                .schedule();

        NetOptCodecConfig codec = config.codecConfig();
        NetOptCodecConfig.SessionCacheConfig cacheCfg = codec.sessionCache();
        NetOptCodecConfig.LargePacketConfig largeCfg = codec.largePacket();
        NetOptCodecConfig.AdaptiveFlushConfig adaptiveCfg = codec.adaptiveFlush();
        logger.info("[pwt-netopt] 已启动 (policy={}, zstd={}, pingProbe={}, orderedAckProbe={}, flushOnChannelFlush={}, backendReadCompleteFlush={}, flushIntervalMs={}, adaptiveFlush={} ({}..{}ms), largeSplit={} (w={}, l={}, threshold={}B, cdc={}), sessionCache={} (slots={}, maxMB={}))",
                config.policy(),
                ZstdNativeAvailability.isAvailable() && codec.zstdEnabled(),
                channelAccessor.supportsPingProbe(),
                channelAccessor.supportsOrderedAckProbe(),
                codec.flushOnChannelFlush(),
                config.backendReadCompleteFlush(),
                codec.flushIntervalMs(),
                adaptiveCfg.enabled(),
                adaptiveCfg.minIntervalMs(),
                adaptiveCfg.maxIntervalMs(),
                largeCfg.enabled(),
                largeCfg.windowLog(),
                largeCfg.compressionLevel(),
                largeCfg.thresholdBytes(),
                largeCfg.cdcEnabled(),
                cacheCfg.enabled(),
                cacheCfg.maxSlots(),
                cacheCfg.maxCacheBytes() / (1024 * 1024));
    }

    @Subscribe
    public void onProxyShutdown(ProxyShutdownEvent event) {
        if (flushTask != null) flushTask.cancel();
        if (onlineTickTask != null) onlineTickTask.cancel();
        if (aggregator != null) aggregator.flushToDatabase();
        if (storage != null) storage.close();
        sessions.values().forEach(NetOptSession::close);
        sessions.clear();
    }

    @Subscribe
    public EventTask onPlayerConfiguration(PlayerConfigurationEvent event) {
        if (switcher == null) {
            return null;
        }
        Player player = event.player();
        NetOptSession session = sessions.computeIfAbsent(player.getUniqueId(), k -> new NetOptSession(player));

        // 切服场景：已激活 NetOpt 的玩家开启配置阶段即时刷出保障并调度 Zstd 滑动窗口重置，不阻塞配置阶段
        if (session.state() == NetOptSession.State.ACTIVE) {
            NetOptBatchZstdEncoder encoder = session.activeEncoder();
            if (encoder != null) {
                encoder.setImmediateFlushMode(true);
                encoder.scheduleReset();
            }
            return null;
        }
        if (session.state() == NetOptSession.State.VANILLA_FALLBACK) {
            return null;
        }

        // P1-6：发包前先确保具备可切换条件（拿到活跃客户端 Channel），避免无 Channel 时挂起无超时的 EventTask
        Channel clientChannel = channelAccessor.getClientChannel(player);
        if (clientChannel == null || !clientChannel.isActive()) {
            logger.error("[pwt-netopt] 玩家 {} 无法获取活跃 Netty Channel，跳过 NetOpt 切换。", player.getUsername());
            session.forceState(NetOptSession.State.VANILLA_FALLBACK);
            if (!isExempt(player)) {
                session.forceState(NetOptSession.State.DISCONNECTED);
                player.disconnect(Component.text("pwt-netopt 代理内部通道访问失败，请联系管理员检查 Velocity 版本兼容性。"));
            }
            return null;
        }

        // 首次进入 CONFIGURATION：执行 1-RTT 探测 + Stop-and-Wait 协议切换
        if (!session.compareAndSetState(NetOptSession.State.NEW, NetOptSession.State.NEGOTIATING)) {
            return null;
        }

        session.setClientChannel(clientChannel);

        CompletableFuture<Void> gate = new CompletableFuture<>();
        session.beginNegotiation(gate);

        // 断线兜底：通道关闭时立即释放挂起的 EventTask
        clientChannel.closeFuture().addListener(f -> session.completeNegotiation());

        // P1-2：固化协商快照，确保 negotiate_v1 通告的 windowLog/maxBatchBytes/caps/sessionCache/largeWindowLog 与最终激活严格一致（免疫 /netopt reload）
        NetOptCodecConfig baseCfg = config.codecConfig();
        NegotiatePayload negotiate = NegotiatePayload.create(
                baseCfg.zstdEnabled(),
                baseCfg.windowLog(),
                baseCfg.maxBatchBytes(),
                baseCfg.sessionCache(),
                baseCfg.largePacket()
        );
        session.setNegotiationSnapshot(new NetOptSession.NegotiationSnapshot(
                baseCfg,
                negotiate.caps(),
                negotiate.windowLog(),
                negotiate.maxBatchBytes(),
                negotiate.sessionCache(),
                negotiate.largeWindowLog()
        ));

        // 1. 挂载顺序感知的 1-RTT ACK+Pong 哨兵探针（仅在同时支持 Ping 包与 PluginMessagePacket 顺序探测时启用，
        //    避免无法观测入站 ACK 顺序的代理版本发生竞态误踢）
        boolean usePingProbe = channelAccessor.supportsPingProbe() && channelAccessor.supportsOrderedAckProbe();
        if (usePingProbe) {
            switcher.attachPongProbe(
                    clientChannel,
                    channelAccessor,
                    NetOptConstants.PING_SENTINEL_MAGIC,
                    NetOptConstants.CHANNEL_ACK,
                    () -> handleUnmoddedOrTimeout(session)
            );
        }

        // 2. 下发固定 6 字节 v1 格式的 pwt_netopt:negotiate_v1
        player.sendPluginMessage(CH_NEGOTIATE, negotiate.toBytes());

        // 3. 紧随下发 Ping(magicId) 实现 1-RTT 瞬时判定未装模组客户端
        if (usePingProbe) {
            Object pingPkt = channelAccessor.createPingPacket(NetOptConstants.PING_SENTINEL_MAGIC);
            if (pingPkt != null) {
                clientChannel.eventLoop().execute(() -> {
                    if (clientChannel.isActive()) {
                        clientChannel.writeAndFlush(pingPkt);
                    }
                });
            }
        }

        // 4. 独立于 Channel 的 Velocity 调度器兜底超时定时器（默认 3000 ms）
        ScheduledTask timeout = proxy.getScheduler()
                .buildTask(this, () -> handleUnmoddedOrTimeout(session))
                .delay(config.handshakeTimeoutMs(), TimeUnit.MILLISECONDS)
                .schedule();
        session.setTimeoutCanceller(timeout::cancel);

        return EventTask.resumeWhenComplete(gate);
    }

    @Subscribe
    public void onPluginMessage(PluginMessageEvent event) {
        String id = event.getIdentifier().getId();
        if (!id.startsWith(NetOptConstants.NAMESPACE + ":")) {
            return; // 严禁干扰其他插件通道（Essential-Playerinfo-Plugin、pwt-nickname 等）
        }
        event.setResult(PluginMessageEvent.ForwardResult.handled());

        if (!(event.getSource() instanceof Player player)) {
            return;
        }
        NetOptSession session = sessions.get(player.getUniqueId());
        if (session == null) {
            return;
        }

        if (NetOptConstants.CHANNEL_ACK.equals(id)) {
            handleAck(session, event.getData());
        } else if (NetOptConstants.CHANNEL_SWITCH_READY.equals(id)) {
            handleSwitchReady(session);
        }
    }

    private void handleAck(NetOptSession session, byte[] data) {
        if (!session.compareAndSetState(NetOptSession.State.NEGOTIATING, NetOptSession.State.SWITCHING)) {
            return;
        }
        session.cancelTimeout();
        Channel ch = session.clientChannel();
        // P0: 严禁在此处提前移除 Pong 探针——保留探针以在本地消费稍后抵达的哨兵 Pong，防止其泄漏到后端。
        // 探针将在消费匹配 Pong 后自移除，或在进入 PLAY（ServerPostConnectEvent）/ 断线时清理。

        AckPayload ack;
        try {
            ack = AckPayload.fromBytes(data);
        } catch (Exception e) {
            logger.warn("[pwt-netopt] 玩家 {} 发送了非法 ack_v1 载荷: {}", session.username(), e.getMessage());
            handleFallbackOrKick(session, "非法的 pwt-netopt 握手载荷");
            return;
        }

        if (ack.protocolVersion() != NetOptConstants.PROTOCOL_VERSION) {
            logger.warn("[pwt-netopt] 玩家 {} 协议版本不匹配: client={}, server={}",
                    session.username(), ack.protocolVersion(), NetOptConstants.PROTOCOL_VERSION);
            handleFallbackOrKick(session, null);
            return;
        }

        NetOptSession.NegotiationSnapshot snapshot = session.negotiationSnapshot();
        if (snapshot == null || ch == null || !ch.isActive()) {
            session.forceState(NetOptSession.State.DISCONNECTED);
            session.completeNegotiation();
            return;
        }

        // 双方能力交集（基于握手快照而非可变实时配置）
        byte negotiatedCaps = (byte) (snapshot.announcedCaps() & ack.acceptedCaps());
        if ((negotiatedCaps & (NetOptConstants.CAP_ZSTD_STREAM | NetOptConstants.CAP_BATCH_FRAME)) == 0) {
            handleFallbackOrKick(session, null);
            return;
        }

        // P1-4：将模组安装准入与可用压缩能力分离。
        // 客户端已返回合法 ack_v1 证明已安装模组；若任一端缺少 Zstd，默认不切换为无压缩 batch-only（避免流量暴涨 4-7x），
        // 而是不发送 switch_v1，双方保留原版 zlib 压缩并静默继续游玩。
        if ((negotiatedCaps & NetOptConstants.CAP_ZSTD_STREAM) == 0 && !config.allowBatchOnlyFallback()) {
            session.forceState(NetOptSession.State.VANILLA_FALLBACK);
            switcher.injectVanillaProbes(ch, session);
            logger.warn("[pwt-netopt] 玩家 {} 已安装模组但双方无共同 Zstd 能力 (serverCaps=0x{}, clientCaps=0x{})，保留原版压缩不切换传输层。",
                    session.username(),
                    String.format("%02X", snapshot.announcedCaps()),
                    String.format("%02X", ack.acceptedCaps()));
            session.completeNegotiation();
            return;
        }

        // S2C 会话缓存参数交集与能力位依赖收敛：
        // - 支持 CAP_EXT_PARAMS 的新版客户端：直接按客户端上限取交集，并通过 params_v2 明确下发最终参数；
        // - 未置位 CAP_EXT_PARAMS 的旧版 cff4468 客户端：以 SessionCacheConfig.DEFAULT 为客户端基线安全收紧上限，不下发 params_v2；
        // - 缓存被禁用或交集失效时同时清除 CAP_SESSION_CACHE 与 CAP_CDC_CACHE；
        // - 未启用 CAP_LARGE_SPLIT 时清除 CAP_CDC_CACHE。
        boolean useExtParams = (negotiatedCaps & NetOptConstants.CAP_EXT_PARAMS) != 0;
        NetOptCodecConfig.SessionCacheConfig effectiveCache = NetOptCodecConfig.SessionCacheConfig.DISABLED;
        if ((negotiatedCaps & NetOptConstants.CAP_SESSION_CACHE) != 0 && snapshot.announcedSessionCache().enabled()) {
            effectiveCache = useExtParams
                    ? snapshot.announcedSessionCache().intersectClientLimits(ack.maxSlots(), ack.maxCacheBytes())
                    : snapshot.announcedSessionCache().intersectLegacyV2Client(ack.maxSlots(), ack.maxCacheBytes());
            if (!effectiveCache.enabled()) {
                negotiatedCaps = (byte) (negotiatedCaps & ~(NetOptConstants.CAP_SESSION_CACHE | NetOptConstants.CAP_CDC_CACHE));
            }
        } else {
            negotiatedCaps = (byte) (negotiatedCaps & ~(NetOptConstants.CAP_SESSION_CACHE | NetOptConstants.CAP_CDC_CACHE));
        }
        if ((negotiatedCaps & NetOptConstants.CAP_LARGE_SPLIT) == 0) {
            negotiatedCaps = (byte) (negotiatedCaps & ~NetOptConstants.CAP_CDC_CACHE);
        }

        session.setAcceptedCaps(negotiatedCaps);
        session.setNegotiatedSessionCache(effectiveCache);

        // 重设 switch_ready 独立兜底超时，发送版本化扩展参数（如有）与 Stop-and-Wait 屏障包 switch_v1
        ScheduledTask switchTimeout = proxy.getScheduler()
                .buildTask(this, () -> {
                    if (session.state() == NetOptSession.State.SWITCHING) {
                        logger.warn("[pwt-netopt] 玩家 {} 等待 switch_ready_v1 超时，断开连接。", session.username());
                        session.forceState(NetOptSession.State.DISCONNECTED);
                        session.player().disconnect(renderKickMessage());
                        session.completeNegotiation();
                    }
                })
                .delay(config.handshakeTimeoutMs(), TimeUnit.MILLISECONDS)
                .schedule();
        session.setTimeoutCanceller(switchTimeout::cancel);

        if (useExtParams) {
            NegotiateParamsPayload paramsPayload = new NegotiateParamsPayload(
                    NetOptConstants.PROTOCOL_VERSION,
                    negotiatedCaps,
                    effectiveCache,
                    snapshot.announcedLargeWindowLog()
            );
            session.player().sendPluginMessage(CH_PARAMS_V2, paramsPayload.toBytes());
        }
        session.player().sendPluginMessage(CH_SWITCH, EMPTY_BYTES);
    }

    private void handleSwitchReady(NetOptSession session) {
        if (session.state() != NetOptSession.State.SWITCHING) {
            return;
        }
        session.cancelTimeout();

        Channel ch = session.clientChannel();
        NetOptSession.NegotiationSnapshot snapshot = session.negotiationSnapshot();
        if (ch == null || !ch.isActive() || snapshot == null) {
            session.forceState(NetOptSession.State.DISCONNECTED);
            session.player().disconnect(Component.text("pwt-netopt 传输层切换时连接状态异常，请重连。"));
            session.completeNegotiation();
            return;
        }

        // P1-2：严格使用握手开始时固化的快照构建编解码器，与客户端收到的 negotiate_v1 / ack_v1 交集参数 100% 一致
        NetOptCodecConfig activeCfg = snapshot.codecConfig().withNegotiated(
                session.acceptedCaps(),
                snapshot.announcedWindowLog(),
                snapshot.announcedMaxBatchBytes(),
                session.negotiatedSessionCache(),
                snapshot.announcedLargeWindowLog()
        );

        // P1-6：切换失败时断开会话并释放 gate，严禁以半切换状态继续进入 PLAY
        switcher.switchToNetOpt(
                ch,
                session,
                activeCfg,
                session::completeNegotiation,
                err -> {
                    logger.error("[pwt-netopt] 玩家 {} 传输层切换失败，已断开会话。", session.username(), err);
                    session.player().disconnect(Component.text("pwt-netopt 传输层切换失败，请重新连接。"));
                    session.completeNegotiation();
                }
        );
    }

    private void handleUnmoddedOrTimeout(NetOptSession session) {
        if (!session.compareAndSetState(NetOptSession.State.NEGOTIATING, NetOptSession.State.VANILLA_FALLBACK)) {
            return;
        }
        handleFallbackOrKickAfterTransition(session);
    }

    private void handleFallbackOrKick(NetOptSession session, String customReason) {
        session.forceState(NetOptSession.State.VANILLA_FALLBACK);
        if (customReason != null && config.policy() == VelocityPluginConfig.Policy.REQUIRED && !isExempt(session.player())) {
            session.forceState(NetOptSession.State.DISCONNECTED);
            session.player().disconnect(Component.text(customReason));
            session.completeNegotiation();
            return;
        }
        handleFallbackOrKickAfterTransition(session);
    }

    private void handleFallbackOrKickAfterTransition(NetOptSession session) {
        session.cancelTimeout();
        Player player = session.player();
        if (isExempt(player)) {
            Channel ch = session.clientChannel();
            if (ch != null) {
                // 保留 PONG_PROBE_NAME 直至消费延迟到达的哨兵 Pong 或进入 PLAY（ServerPostConnectEvent）再清理
                switcher.injectVanillaProbes(ch, session);
            }
            logger.info("[pwt-netopt] 玩家 {} 未启用 NetOpt，按豁免策略静默回退原版。", session.username());
        } else {
            session.forceState(NetOptSession.State.DISCONNECTED);
            player.disconnect(renderKickMessage());
            logger.info("[pwt-netopt] 已拦截未安装模组客户端: {}", session.username());
        }
        session.completeNegotiation();
    }

    private boolean isExempt(Player player) {
        if (config.policy() == VelocityPluginConfig.Policy.OPTIONAL) {
            return true;
        }
        if (config.isOptionalPlayer(player.getUniqueId(), player.getUsername())) {
            return true;
        }
        return player.hasPermission(config.optionalPermission());
    }

    private Component renderKickMessage() {
        return MiniMessage.miniMessage().deserialize(config.kickMessage());
    }

    @Subscribe
    public void onServerPostConnect(ServerPostConnectEvent event) {
        Player player = event.getPlayer();
        NetOptSession session = sessions.get(player.getUniqueId());
        if (session == null || switcher == null) {
            return;
        }
        // 已完成 CONFIGURATION 进入 PLAY：清理可能仍驻留的 Pong 哨兵探针
        Channel clientCh = session.clientChannel();
        if (clientCh != null) {
            switcher.removePongProbe(clientCh);
        }
        Optional<ServerConnection> current = player.getCurrentServer();
        current.ifPresent(sc -> {
            session.setCurrentServerName(sc.getServerInfo().getName());
            if (session.state() == NetOptSession.State.ACTIVE) {
                if (config.backendReadCompleteFlush()) {
                    Channel backendCh = channelAccessor.getBackendChannel(sc);
                    if (backendCh != null) {
                        switcher.attachBackendTickFlush(backendCh, session);
                    }
                }
                NetOptBatchZstdEncoder encoder = session.activeEncoder();
                if (encoder != null) {
                    encoder.setImmediateFlushMode(false);
                }
            }
        });
    }

    @Subscribe
    public void onDisconnect(DisconnectEvent event) {
        NetOptSession session = sessions.remove(event.getPlayer().getUniqueId());
        if (session != null) {
            session.close();
        }
    }
}
