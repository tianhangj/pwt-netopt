package pwt.netopt.core.protocol;

/**
 * Netty Pipeline 内传递的控制信号枚举（无额外对象分配）。
 */
public enum NetOptSignal {
    /** 立即 Flush 当前批缓冲（例如 Tick 末到达、后端 channelReadComplete）。 */
    FLUSH_NOW,
    /** P0 低延迟高优包立即连同当前批缓冲一起 Flush。 */
    FLUSH_PRIORITY,
    /** 切服重置 Zstd 滑动窗口：先 Flush 旧窗口批次，再发送 FLAG_RESET_DICT 同步帧并重置压缩器。 */
    RESET_WINDOW,
    /** Bundle 开始边界：保护后续子包不被拆散到多个 Flush 周期。 */
    BUNDLE_START,
    /** Bundle 结束边界：恢复正常切帧策略并允许立即 Flush。 */
    BUNDLE_END
}
