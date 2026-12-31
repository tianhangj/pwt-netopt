package pwt.netopt.core.protocol;

/**
 * pwt-netopt 协议常量与默认参数。
 */
public final class NetOptConstants {
    public static final int PROTOCOL_VERSION = 1;
    public static final String NAMESPACE = "pwt_netopt";

    // CONFIGURATION 阶段 CustomPayload 通道
    public static final String CHANNEL_NEGOTIATE = "pwt_netopt:negotiate_v1";
    public static final String CHANNEL_PARAMS_V2 = "pwt_netopt:params_v2";
    public static final String CHANNEL_ACK = "pwt_netopt:ack_v1";
    public static final String CHANNEL_SWITCH = "pwt_netopt:switch_v1";
    public static final String CHANNEL_SWITCH_READY = "pwt_netopt:switch_ready_v1";

    // 能力位 (caps)
    public static final byte CAP_ZSTD_STREAM = 0x01;
    public static final byte CAP_BATCH_FRAME = 0x02;
    public static final byte CAP_SESSION_CACHE = 0x04;
    public static final byte CAP_LARGE_SPLIT = 0x08;
    public static final byte CAP_CDC_CACHE = 0x10;
    /** 支持通过版本化通道 {@code pwt_netopt:params_v2} 交换 v2/v3 扩展参数（保持 {@code negotiate_v1} 严格为原版 6 字节）。 */
    public static final byte CAP_EXT_PARAMS = 0x20;
    /** v1 基础能力集合（不含 v2 会话缓存与 v3 大小包分流，保留供向后兼容判断）。 */
    public static final byte CAP_V1_ALL = (byte) (CAP_ZSTD_STREAM | CAP_BATCH_FRAME);
    /** v2 能力集合（含会话大包缓存，不含 v3 大小包分流与 FastCDC）。 */
    public static final byte CAP_V2_ALL = (byte) (CAP_V1_ALL | CAP_SESSION_CACHE);
    /** v3 传输能力集合（不含 {@link #CAP_EXT_PARAMS} 协商通道位）。 */
    public static final byte CAP_V3_ALL = (byte) (CAP_V2_ALL | CAP_LARGE_SPLIT | CAP_CDC_CACHE);
    public static final byte CAP_ALL = (byte) (CAP_V3_ALL | CAP_EXT_PARAMS);

    // 帧头标志位 (flags)
    public static final byte FLAG_NONE = 0x00;
    public static final byte FLAG_COMPRESSED = 0x01;
    public static final byte FLAG_BATCH = 0x02;
    public static final byte FLAG_RESET_DICT = 0x04;
    /** 表示本帧解包后的每个子包/单包前带有 1 字节 CacheTag（或大包帧内为紧凑 2-bit token 流）。 */
    public static final byte FLAG_CACHE_TAGGED = 0x08;
    /** 表示本帧为 S2C 大包独立通道帧（独立流式 Zstd 窗口/高压缩等级，可选 FastCDC 块级缓存）。 */
    public static final byte FLAG_LARGE_FRAME = 0x10;

    // S2C 大包紧凑 2-bit token 操作码：VarInt((slotId << 2) | op)
    /** 明文块：[VarInt 0][VarInt len][bytes] */
    public static final int LARGE_TOKEN_PLAIN = 0;
    /** 存入缓存并还原：[VarInt((slot << 2) | 1)][VarInt len][bytes] */
    public static final int LARGE_TOKEN_STORE = 1;
    /** 引用已缓存块：[VarInt((slot << 2) | 2)] */
    public static final int LARGE_TOKEN_REF = 2;
    /** 显式驱逐旧槽位：[VarInt((slot << 2) | 3)] */
    public static final int LARGE_TOKEN_EVICT = 3;

    // S2C 会话缓存子包标记 (CacheTag)
    /** 明文直通：[tag][rawBytes] */
    public static final byte CACHE_TAG_PLAIN = 0x00;
    /** 写入槽位并向下游递交：[tag][VarInt slotId][rawBytes] */
    public static final byte CACHE_TAG_STORE = 0x01;
    /** 引用已缓存槽位回放：[tag][VarInt slotId] */
    public static final byte CACHE_TAG_REF = 0x02;
    /** 清空客户端所有缓存槽位（不向下游输出包）：[tag] */
    public static final byte CACHE_TAG_CLEAR = 0x03;
    /** 显式驱逐单个旧槽位（用于大包挤占多个小包时保持双端字节账本严格对齐，不向下游输出包）：[tag][VarInt slotId] */
    public static final byte CACHE_TAG_EVICT = 0x04;

    // S2C 会话缓存默认参数与安全上限
    public static final int DEFAULT_CACHE_MAX_SLOTS = 2048;
    public static final int DEFAULT_CACHE_MAX_BYTES = 32 * 1024 * 1024; // 32 MiB
    public static final int DEFAULT_CACHE_MIN_ENTRY_BYTES = 4096; // 4 KiB
    public static final int DEFAULT_CACHE_MAX_ENTRY_BYTES = 512 * 1024; // 512 KiB
    public static final int DEFAULT_CDC_CACHE_MAX_SLOTS = 16384;
    public static final int DEFAULT_CDC_CACHE_MIN_ENTRY_BYTES = 256;
    public static final int MAX_CACHE_SLOTS = 65536;
    public static final int MAX_CACHE_BYTES = 256 * 1024 * 1024; // 256 MiB 防恶意 OOM 上限

    // S2C 大小包分流与 FastCDC 默认参数
    public static final int DEFAULT_LARGE_WINDOW_LOG = 20; // 1 MiB 独立大包滑动窗口（推荐 20-21）
    public static final int DEFAULT_LARGE_COMPRESSION_LEVEL = 6; // 独立大包压缩等级（推荐 6-7，合法范围 -5..12）
    public static final int MIN_LARGE_COMPRESSION_LEVEL = -5;
    public static final int MAX_LARGE_COMPRESSION_LEVEL = 12;
    public static final int DEFAULT_LARGE_PACKET_THRESHOLD_BYTES = 8192; // 8 KiB 以上走大包通道
    public static final int DEFAULT_CDC_MIN_CHUNK_BYTES = 512;
    public static final int DEFAULT_CDC_AVG_CHUNK_BYTES = 2048;
    public static final int DEFAULT_CDC_MAX_CHUNK_BYTES = 8192;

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
    public static final int DEFAULT_FLUSH_INTERVAL_MS = 8; // 默认微批聚合时间窗 8ms
    public static final int DEFAULT_MIN_FLUSH_INTERVAL_MS = 1;
    public static final int DEFAULT_ADAPTIVE_LOW_DENSITY_PPS = 60;
    public static final int DEFAULT_ADAPTIVE_HIGH_DENSITY_PPS = 400;
    public static final int DEFAULT_ADAPTIVE_IDLE_GAP_MS = 120;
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
