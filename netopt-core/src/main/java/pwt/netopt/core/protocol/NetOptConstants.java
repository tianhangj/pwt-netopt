package pwt.netopt.core.protocol;

/**
 * pwt-netopt 协议常量与默认参数。
 */
public final class NetOptConstants {
    public static final int PROTOCOL_VERSION = 1;
    public static final String NAMESPACE = "pwt_netopt";

    // CONFIGURATION 阶段 CustomPayload 通道
    public static final String CHANNEL_NEGOTIATE = "pwt_netopt:negotiate_v1";
    public static final String CHANNEL_ACK = "pwt_netopt:ack_v1";
    public static final String CHANNEL_SWITCH = "pwt_netopt:switch_v1";
    public static final String CHANNEL_SWITCH_READY = "pwt_netopt:switch_ready_v1";

    // 能力位 (caps)
    public static final byte CAP_ZSTD_STREAM = 0x01;
    public static final byte CAP_BATCH_FRAME = 0x02;
    public static final byte CAP_ALL = (byte) (CAP_ZSTD_STREAM | CAP_BATCH_FRAME);

    // 帧头标志位 (flags)
    public static final byte FLAG_NONE = 0x00;
    public static final byte FLAG_COMPRESSED = 0x01;
    public static final byte FLAG_BATCH = 0x02;
    public static final byte FLAG_RESET_DICT = 0x04;

    // 1-RTT 探测 Ping 哨兵 Magic ID ("PWTN")
    public static final int PING_SENTINEL_MAGIC = 0x5057544E;

    // 默认流式 Zstd 与合帧参数
    public static final int MIN_WINDOW_LOG = 10;
    public static final int MAX_WINDOW_LOG = 22;
    public static final byte DEFAULT_WINDOW_LOG = 20; // 1 MB 滑动窗口
    public static final int DEFAULT_COMPRESSION_LEVEL = 3;
    /** 保留向后兼容常量（流式 Zstd 已禁用中途降级，始终稳定使用协商后的 compressionLevel）。 */
    public static final int FAST_COMPRESSION_LEVEL = DEFAULT_COMPRESSION_LEVEL;
    public static final int DEFAULT_BATCH_INITIAL_CAPACITY = 4096;
    public static final int DEFAULT_FLUSH_THRESHOLD_BYTES = 16 * 1024; // 16 KB
    public static final int DEFAULT_MAX_BATCH_BYTES = 64 * 1024; // 64 KB
    public static final int DEFAULT_S2C_COMPRESS_THRESHOLD = 48; // 48 B
    public static final int DEFAULT_C2S_COMPRESS_THRESHOLD = 256; // 256 B
    public static final int DEFAULT_FLUSH_INTERVAL_MS = 15; // 默认微批聚合时间窗 15ms
    /** 保留向后兼容常量（流式 Zstd 已禁用中途降级）。 */
    public static final int DEFAULT_ADAPTIVE_FAST_WATERMARK_BYTES = Integer.MAX_VALUE;

    // 安全限制
    public static final int DEFAULT_MAX_FRAME_BYTES = 8 * 1024 * 1024; // 8 MB
    public static final int DEFAULT_MAX_DECOMPRESSED_BYTES = 16 * 1024 * 1024; // 16 MB 防压缩炸弹
    public static final int MAX_VARINT_BYTES = 5;

    // Netty Pipeline 标准 Handler 名称
    public static final String HANDLER_FRAME_DECODER = "pwt-netopt-decoder";
    public static final String HANDLER_FRAME_ENCODER = "pwt-netopt-encoder";

    // 默认权限节点
    public static final String DEFAULT_OPTIONAL_PERMISSION = "netopt.optional";
    public static final String DEFAULT_ADMIN_PERMISSION = "netopt.admin";

    private NetOptConstants() {
    }
}
