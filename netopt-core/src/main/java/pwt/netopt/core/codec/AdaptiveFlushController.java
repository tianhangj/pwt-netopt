package pwt.netopt.core.codec;

import java.util.function.LongSupplier;

/**
 * 密度自适应动态微批 Flush 控制器（仅在 Netty EventLoop 线程调用，零堆分配）。
 * <p>
 * <ul>
 *   <li>使用 2 个 100 ms 滑动桶估算当前 S2C 发包速率（pkt/s）并追踪相邻包间隔；</li>
 *   <li>低密度/空闲突发首包（{@code gap >= idleGapMs}）立即使用 {@code minIntervalMs}（默认 1 ms）以降低尾延迟，无需等待 100 ms 桶衰减；</li>
 *   <li>在 {@code [lowDensityPps, highDensityPps]} 区间内线性插值到 {@code maxIntervalMs}（默认 8 ms）以提升高频批次合帧率；</li>
 *   <li>静态模式下若 {@code flushIntervalMs <= 0} 且既无 {@code flushOnChannelFlush} 也无 {@code externalFlushDriven}，
 *       强制返回 {@code 1 ms} 兜底（P1 防卡死保底）。</li>
 * </ul>
 */
public final class AdaptiveFlushController {
    private static final long WINDOW_NS = 100_000_000L; // 100 ms per bucket

    private final NetOptCodecConfig config;
    private final NetOptCodecConfig.AdaptiveFlushConfig adaptive;
    private final LongSupplier nanoTimeSupplier;
    private final long idleGapNs;

    private boolean initialized;
    private long windowStartNs;
    private int currentWindowCount;
    private int previousWindowCount;
    private long lastPacketNs;
    private long lastGapNs = Long.MAX_VALUE;

    public AdaptiveFlushController(NetOptCodecConfig config) {
        this(config, System::nanoTime);
    }

    public AdaptiveFlushController(NetOptCodecConfig config, LongSupplier nanoTimeSupplier) {
        this.config = config;
        this.adaptive = config.adaptiveFlush();
        this.nanoTimeSupplier = nanoTimeSupplier != null ? nanoTimeSupplier : System::nanoTime;
        this.idleGapNs = adaptive.enabled() ? adaptive.idleGapMs() * 1_000_000L : 0L;
    }

    /**
     * 记录一个 S2C 包到达，更新滑动窗口计数与相邻包间隔。
     */
    public void onPacketArrived() {
        if (!adaptive.enabled()) {
            return;
        }
        long nowNs = nanoTimeSupplier.getAsLong();
        if (!initialized) {
            initialized = true;
            windowStartNs = nowNs;
            lastPacketNs = nowNs;
            lastGapNs = Long.MAX_VALUE;
            currentWindowCount = 1;
            previousWindowCount = 0;
            return;
        }
        lastGapNs = Math.max(0L, nowNs - lastPacketNs);
        lastPacketNs = nowNs;
        advanceWindow(nowNs);
        currentWindowCount++;
    }

    /**
     * 计算下一次微批定时器的触发延时（毫秒）；仅在关闭自适应且开启 {@code flushOnChannelFlush} 且显式配置
     * {@code flushIntervalMs == 0} 时返回 {@code 0}。
     * <p>
     * 注意：{@code externalFlushDriven}（如后端 TCP {@code channelReadComplete}）无法覆盖代理自身发出的控制包或
     * {@code CONFIGURATION} 阶段，因此不能单独取消 1 ms 安全兜底定时器。
     */
    public int nextFlushDelayMs() {
        if (!adaptive.enabled()) {
            if (config.flushIntervalMs() > 0) {
                return config.flushIntervalMs();
            }
            if (!config.flushOnChannelFlush()) {
                return 1; // P1 stall-prevention hard floor
            }
            return 0;
        }

        int minMs = adaptive.minIntervalMs();
        int maxMs = adaptive.maxIntervalMs();
        if (minMs >= maxMs || !initialized) {
            return Math.max(1, minMs);
        }

        long nowNs = nanoTimeSupplier.getAsLong();
        double pps = estimatePps(nowNs);
        int lowPps = adaptive.lowDensityPps();
        int highPps = adaptive.highDensityPps();

        if (lastGapNs >= idleGapNs) {
            return minMs;
        }
        if (pps <= lowPps) {
            return minMs;
        }
        if (pps >= highPps || highPps <= lowPps) {
            return maxMs;
        }

        double ratio = (pps - lowPps) / (double) (highPps - lowPps);
        int interpolated = (int) Math.round(minMs + ratio * (maxMs - minMs));
        return Math.max(minMs, Math.min(maxMs, interpolated));
    }

    public int currentFlushIntervalMs() {
        return nextFlushDelayMs();
    }

    /**
     * 返回当前估算的发包速率（pkt/s），供诊断与单元测试观测。
     */
    public double currentEstimatedPps() {
        if (!adaptive.enabled() || !initialized) {
            return 0.0;
        }
        return estimatePps(nanoTimeSupplier.getAsLong());
    }

    private double estimatePps(long nowNs) {
        advanceWindow(nowNs);
        long elapsedInWindow = Math.max(0L, Math.min(WINDOW_NS, nowNs - windowStartNs));
        double prevWeight = (WINDOW_NS - elapsedInWindow) / (double) WINDOW_NS;
        double packetsInLast100Ms = currentWindowCount + previousWindowCount * prevWeight;
        return packetsInLast100Ms * 10.0;
    }

    private void advanceWindow(long nowNs) {
        long elapsed = nowNs - windowStartNs;
        if (elapsed >= 2L * WINDOW_NS) {
            previousWindowCount = 0;
            currentWindowCount = 0;
            windowStartNs = nowNs;
        } else if (elapsed >= WINDOW_NS) {
            previousWindowCount = currentWindowCount;
            currentWindowCount = 0;
            windowStartNs += WINDOW_NS;
        }
    }
}
