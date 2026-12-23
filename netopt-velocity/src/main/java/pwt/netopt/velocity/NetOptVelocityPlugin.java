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

        // 注册仅属于 pwt_netopt: 的通道
        proxy.getChannelRegistrar().register(CH_NEGOTIATE, CH_ACK, CH_SWITCH, CH_SWITCH_READY);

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
                        String srv = p.getCurrentServer()
                                .map(sc -> sc.getServerInfo().getName())
                                .orElse(s != null ? s.currentServerName() : "unknown");
                        aggregator.recordOnlineSeconds(srv, p.getUniqueId().toString(), p.getUsername(), 5L);
                    }
                })
                .delay(5, TimeUnit.SECONDS)
                .repeat(5, TimeUnit.SECONDS)
                .schedule();

        logger.info("[pwt-netopt] 已启动 (policy={}, zstd={}, pingProbe={})",
                config.policy(),
                ZstdNativeAvailability.isAvailable() && config.codecConfig().zstdEnabled(),
                channelAccessor.supportsPingProbe());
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

        // 切服场景：已激活 NetOpt 的玩家直接调度 Zstd 滑动窗口重置，不阻塞配置阶段
        if (session.state() == NetOptSession.State.ACTIVE) {
            NetOptBatchZstdEncoder encoder = session.activeEncoder();
            if (encoder != null) {
                encoder.scheduleReset();
            }
            return null;
        }
        if (session.state() == NetOptSession.State.VANILLA_FALLBACK) {
            return null;
        }

        // 首次进入 CONFIGURATION：执行 1-RTT 探测 + Stop-and-Wait 协议切换
        if (!session.compareAndSetState(NetOptSession.State.NEW, NetOptSession.State.NEGOTIATING)) {
            return null;
        }

        Channel clientChannel = channelAccessor.getClientChannel(player);
        session.setClientChannel(clientChannel);

        CompletableFuture<Void> gate = new CompletableFuture<>();
        session.beginNegotiation(gate);

        NetOptCodecConfig baseCfg = config.codecConfig();
        NegotiatePayload negotiate = NegotiatePayload.createDefault(baseCfg.zstdEnabled(), baseCfg.maxBatchBytes());

        // 1. 挂载 1-RTT Pong 哨兵探针（如果支持）
        if (clientChannel != null && channelAccessor.supportsPingProbe()) {
            switcher.attachPongProbe(
                    clientChannel,
                    channelAccessor,
                    NetOptConstants.PING_SENTINEL_MAGIC,
                    () -> handleUnmoddedOrTimeout(session)
            );
        }

        // 2. 下发 pwt_netopt:negotiate_v1
        player.sendPluginMessage(CH_NEGOTIATE, negotiate.toBytes());

        // 3. 紧随下发 Ping(magicId) 实现 1-RTT 瞬时判定未装模组客户端
        if (clientChannel != null && channelAccessor.supportsPingProbe()) {
            Object pingPkt = channelAccessor.createPingPacket(NetOptConstants.PING_SENTINEL_MAGIC);
            if (pingPkt != null) {
                clientChannel.eventLoop().execute(() -> {
                    if (clientChannel.isActive()) {
                        clientChannel.writeAndFlush(pingPkt);
                    }
                });
            }
        }

        // 4. 兜底超时定时器（默认 3000 ms）
        if (clientChannel != null) {
            session.setTimeoutTask(clientChannel.eventLoop().schedule(
                    () -> handleUnmoddedOrTimeout(session),
                    config.handshakeTimeoutMs(),
                    TimeUnit.MILLISECONDS
            ));
        }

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
        if (session.clientChannel() != null) {
            switcher.removePongProbe(session.clientChannel());
        }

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

        // 双方能力交集（若服务端或客户端任一端不支持 Zstd，则自动降级为 batch-only）
        byte serverCaps = config.codecConfig().zstdEnabled() ? NetOptConstants.CAP_ALL : NetOptConstants.CAP_BATCH_FRAME;
        byte negotiatedCaps = (byte) (serverCaps & ack.acceptedCaps());
        if (negotiatedCaps == 0) {
            handleFallbackOrKick(session, null);
            return;
        }
        session.setAcceptedCaps(negotiatedCaps);

        // 重设 switch_ready 兜底超时，发送 Stop-and-Wait 屏障包 switch_v1
        Channel ch = session.clientChannel();
        if (ch != null) {
            session.setTimeoutTask(ch.eventLoop().schedule(() -> {
                if (session.state() == NetOptSession.State.SWITCHING) {
                    logger.warn("[pwt-netopt] 玩家 {} 等待 switch_ready_v1 超时，断开连接。", session.username());
                    session.player().disconnect(renderKickMessage());
                    session.completeNegotiation();
                }
            }, config.handshakeTimeoutMs(), TimeUnit.MILLISECONDS));
        }

        session.player().sendPluginMessage(CH_SWITCH, EMPTY_BYTES);
    }

    private void handleSwitchReady(NetOptSession session) {
        if (session.state() != NetOptSession.State.SWITCHING) {
            return;
        }
        session.cancelTimeout();

        Channel ch = session.clientChannel();
        if (ch == null || !ch.isActive()) {
            session.completeNegotiation();
            return;
        }

        NetOptCodecConfig base = config.codecConfig();
        NetOptCodecConfig activeCfg = new NetOptCodecConfig(
                (session.acceptedCaps() & NetOptConstants.CAP_ZSTD_STREAM) != 0 && base.zstdEnabled(),
                (session.acceptedCaps() & NetOptConstants.CAP_BATCH_FRAME) != 0,
                base.windowLog(),
                base.compressionLevel(),
                base.fastCompressionLevel(),
                base.s2cCompressThreshold(),
                base.c2sCompressThreshold(),
                base.flushThresholdBytes(),
                base.maxBatchBytes(),
                base.flushIntervalMs(),
                base.adaptiveFastWatermarkBytes(),
                base.maxFrameBytes(),
                base.maxDecompressedBytes(),
                base.flushOnChannelFlush()
        );

        switcher.switchToNetOpt(ch, session, activeCfg, session::completeNegotiation);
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
                switcher.removePongProbe(ch);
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
        Optional<ServerConnection> current = player.getCurrentServer();
        current.ifPresent(sc -> {
            session.setCurrentServerName(sc.getServerInfo().getName());
            if (session.state() == NetOptSession.State.ACTIVE) {
                Channel backendCh = channelAccessor.getBackendChannel(sc);
                if (backendCh != null) {
                    switcher.attachBackendTickFlush(backendCh, session);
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
