# `pwt-netopt` 技术设计文档

> **项目定位**：面向 Minecraft Java Edition 26.1.2+（Fabric 双端，兼容 ViaVersion 26.1.2/26.2/26.3）与 Velocity 3.x 的纯传输层网络优化系统。  
> **核心目标**：主线程完全异步发包（降 MSPT/GC） + Tick 对齐微批合帧与流式 Zstd（降公网带宽、保持低延迟） + 全局强制/玩家级可选的原版无感 Fallback + 内置零 PacketEvents 精简流量统计。

---

## 1. 背景与实测流量基线

本设计基于生产环境 Velocity 代理连续 5 天（`2026-12-13 20:00` ~ `2026-12-18 20:00`，121 个活跃小时、531.11 人·小时、43 名独立玩家）的实测采集数据（来源：`velocity-traffic-stats` SQLite 数据库）。

### 1.1 关键基线指标

| 指标 | S2C（下行） | C2S（上行） | 工程推论 |
|---|---:|---:|---|
| 压缩前总流量 (Raw) | 523.58 GB | 1.01 GB | S2C 占总带宽 >99.5%，优化重心完全在 S2C |
| 公网实际流量 (Wire) | 85.31 GB | 402.64 MB | C2S 极小，保持零合批直通以保操作手感 |
| 总发包数 | 1,798,688,960 (1.80B) | 30,935,024 (30.94M) | S2C 存在极端高频小包风暴 |
| 人均平均吞吐 | 46.79 KB/s (`940.7 pkt/s`) | 0.22 KB/s (`16.2 pkt/s`) | `survival` 子服人均 `1,277.1 pkt/s` |
| 单玩家峰值（单小时均值） | **27,184 pkt/s** (`444.1 KB/s`) | — | 单 Tick 均值 ~1,359 包，瞬时突发可达 5,000+ 包 |
| 全服峰值（单小时均值） | **28,499 pkt/s** (`964.6 KB/s`) | — | 决定异步队列水位与背压设计 |

### 1.2 实测暴露的两大结构性瓶颈

1. **原版 `256 B` 压缩阈值下的“极端双峰与帧头膨胀”**：
   - **`<32 B` 小包**：14.1 亿包（**占总包数 78.52%**），Raw 14.95 GB → Wire **18.82 GB（压缩比 125.9%，净膨胀 +3.87 GB）**，占公网总流量 **22.06%**。
   - **`32–128 B` 小包**：3.59 亿包（**占总包数 19.95%**），Raw 26.05 GB → Wire **23.49 GB（压缩比 90.2%）**，占公网总流量 **27.54%**。
   - **合计 `<128 B` 小包占 98.47% 发包次数、49.60% 公网流量**，因低于 `256 B` 阈值完全无法压缩，且每包固定付出 **3 字节原版帧头**（`PacketLength 1B + DataLength(0) 1B + PacketID 1B`），全服仅帧头就消耗约 **5.40 GB（6.3%）**，外加 18 亿次独立 Netty `write` / 压缩检查 / 加密更新的 CPU 与 GC 开销。
   - **`>=8 KB` 大包**：仅 1,549 万包（**0.86% 包数**），主要是 `PLAY:CHUNK_DATA`（39.60 GB Wire，占总带宽 **46.42%**，当前单包 zlib 压缩比 8.8%）。
2. **主线程发包热点高度集中**：
   - `ENTITY` 大类占 **62.41% 总包数**（`ENTITY_VELOCITY` 27.48% + `ENTITY_RELATIVE_MOVE` 24.35%），紧随其后为 `PLAYER_INFO_UPDATE`（11.83%）、`UPDATE_SCORE`（4.76%）、`MULTI_BLOCK_CHANGE`（4.32%）、`TEAMS`（3.16%）和 `CUSTOM:tiscm:network/v1`（2.60%，5.20 GB Wire 裸奔）。

---

## 2. 总体拓扑与三端职责

生产环境拓扑为 **`Fabric Client ↔ (公网, Online-Mode 加密) ↔ Velocity ↔ (内网, 可控 Fabric) ↔ Fabric Sub-servers`**，同时支持无 Velocity 的 `Fabric Client ↔ Fabric Server` 直连模式。

### 2.1 三模块架构（`pwt.netopt`）

```text
pwt-netopt/
├── settings.gradle.kts
├── netopt-core/        # 纯 Java 21 + Netty + zstd-jni：帧协议、Zstd流式编解码、批帧拼拆、握手载荷
├── netopt-velocity/    # Velocity 3.x 插件：全服Required+玩家Optional、1-RTT协商、Tick对齐微批+Zstd、内置SQLite统计
└── netopt-fabric/      # Fabric 26.1.2+ 双端：服务端MPSC异步队列+强制免压、客户端被动协商+原子切Pipeline+原版Fallback
```

### 2.2 三端职责分工表

| 端 | 核心职责 | 压缩与分帧行为 |
|---|---|---|
| **`fabric-server`** | 1. 默认 `FLUSH_CONSOLIDATION` 每 Tick Flush 合并（保留 `ASYNC_QUEUE` 供 Spark A/B 对照），降低 syscall 与主线程/事件循环开销；<br>2. 单 Tick `BroadcastSerializationCache` 广播包一次序列化零拷贝复用；<br>3. Tick 末合并写出，向 Velocity 提供天然 Tick 边界。 | **后端模式（默认）**：模组直接强制无视原版压缩设置（两端统一免压，等效 `-1`），内网零压缩批量写出。<br>**直连模式**：启用 `netopt-core` 协商、批帧与流式 Zstd。 |
| **`velocity`** | 1. 全局 `REQUIRED` + 玩家级 `OPTIONAL`（配置文件 + LuckPerms `netopt.optional`）准入控制；<br>2. `CONFIGURATION` 阶段 1-RTT 探测与 Stop-and-Wait 协议切换；<br>3. 公网段微批合帧 + 流式 Zstd；<br>4. 内置零 PacketEvents 精简 SQLite 流量统计与 `/netopt` 管理指令。 | **公网段（Client ↔ Velocity）**：NetOpt 玩家走批帧 + 流式 Zstd；豁免玩家保持原版。<br>**内网段（Velocity ↔ Fabric）**：零压缩直连。 |
| **`fabric-client`** | 1. 被动响应 `pwt_netopt:negotiate_v1`，未装模组服务端 100% 原版 Fallback；<br>2. 原生 Zstd 库异常时自动降级；<br>3. 透明解包批帧并递交原版 `PacketDecoder`（兼容 ViaVersion 26.1.2/26.2/26.3 及所有上层模组）。 | **S2C**：流式 Zstd 解压 + 批帧拆分。<br>**C2S**：单包零等待直通，仅 `>= 256 B` 单包压缩。 |

---

## 3. 协议规范与零竞态握手

### 3.1 Pipeline 位置与 ViaVersion 跨版本兼容

`netopt-transport` 严格工作在**加密层内侧、协议编解码层（含 ViaVersion）外侧**，只处理不透明的 `[PacketID + Payload]` 字节块：

- **Velocity 侧**：`cipher` ↔ **`netopt-transport`（替换原 `frame` + `compression`）** ↔ `via-decoder/encoder` ↔ `minecraft-decoder/encoder`
- **Fabric 客户端**：`encrypt/decrypt` ↔ **`netopt-transport`（替换原 `splitter/prepender` + `compress/decompress`）** ↔ (`via-decoder/encoder`) ↔ `decoder/encoder`

由于不解析任何 Play 阶段 Packet ID，客户端在 `26.1.2 / 26.2 / 26.3` 及 ViaVersion/ViaFabricPlus 跨版本连接下无需任何版本分支适配。

### 3.2 协商通道与 1-RTT Stop-and-Wait 状态机

所有握手消息使用原版 `CONFIGURATION` 阶段的 `CustomPayload`（经 ViaVersion 透传）：

| 通道名 | 方向 | 载荷格式 | 作用 |
|---|---|---|---|
| `pwt_netopt:negotiate_v1` | S2C | 固定 6 B v1 前缀：`VarInt protoVer(1)` + `byte caps` + `byte windowLog(20)` + `VarInt maxBatchBytes(65536)`（严禁追加尾部字节以兼容 678267f 客户端；解码端仍兼容读取 cff4468 旧服务端内联尾部） | 服务端/Velocity 通告协议能力（小包窗口范围 `10..22`，默认 `20`） |
| `pwt_netopt:ack_v1` | C2S | v1：`VarInt protoVer(1)` + `byte acceptedCaps`<br>v2/v3 可选尾部（`CAP_SESSION_CACHE`）：`VarInt maxSlots` + `VarInt maxCacheBytes` | 客户端确认已安装模组并回报实际可用能力与缓存上限（若 `zstd-jni` 加载失败，清除 `CAP_ZSTD` 位） |
| `pwt_netopt:params_v2` | S2C | `VarInt protoVer(1)` + `byte negotiatedCaps`<br>可选缓存参数（`CAP_SESSION_CACHE`）：`VarInt maxSlots` + `VarInt maxCacheBytes` + `VarInt minEntryBytes` + `VarInt maxEntryBytes`<br>可选大包窗口（`CAP_LARGE_SPLIT`）：`byte largeWindowLog(20)` | 仅在双方均置位 `CAP_EXT_PARAMS` 时于 `switch_v1` 前下发最终协商的扩展缓存与大包窗口参数 |
| `pwt_netopt:switch_v1` | S2C | 空载荷（0 B） | 切换屏障：服务端发送此包后暂停下行，等待客户端就绪 |
| `pwt_netopt:switch_ready_v1` | C2S | 空载荷（0 B） | 客户端确认已静默并即将切换；写出完成后立即原子替换本端 Pipeline |

**能力位 `caps` 定义**：
- `bit 0 (0x01)`：`CAP_ZSTD_STREAM`（支持流式 Zstd）
- `bit 1 (0x02)`：`CAP_BATCH_FRAME`（支持批帧合包）
- `bit 2 (0x04)`：`CAP_SESSION_CACHE`（支持 S2C 会话内非对称 LRU 缓存）
- `bit 3 (0x08)`：`CAP_LARGE_SPLIT`（支持大小包分流独立流式 Zstd，`>= 8 KiB` 大包走独立高压缩流）
- `bit 4 (0x10)`：`CAP_CDC_CACHE`（支持大包纯字节 FastCDC 内容定义分块缓存，依赖 `CAP_LARGE_SPLIT` + `CAP_SESSION_CACHE`）
- `bit 5 (0x20)`：`CAP_EXT_PARAMS`（支持通过 `pwt_netopt:params_v2` 交换扩展参数，保持 `negotiate_v1` 严格 6 B 兼容旧客户端）

**完整握手的 4 步零竞态流程**：
1. **探测（1-RTT 瞬时判定）**：进入 `CONFIGURATION` 阶段后，Velocity 挂起配置完成流程，连续下发 `negotiate_v1` + 原版 `ClientboundPingPacket(magicId)`。
2. **分支判定**：
   - 若 Velocity **先收到 `ack_v1`**（客户端已装模组）：进入步骤 3。
   - 若 Velocity **先收到 `Pong(magicId)` 而未收到 `ack_v1`**（客户端未装模组，仅 1 RTT 即可瞬时识别，无需等待长超时；同时保留 3 秒兜底超时防异常断流）：
     - 检查玩家是否满足 `OPTIONAL` 豁免（UUID 在 `optional-players` 或拥有 LuckPerms 权限 `netopt.optional`）；
     - 豁免 → 放行并继续原版协议；
     - 未豁免 → `disconnect(kickMessage)`。
3. **Stop-and-Wait 屏障切换**：
   - Velocity 发送 `switch_v1` 后**不再向客户端写入任何字节**，等待 `switch_ready_v1`。
   - 客户端收到 `switch_v1`，写出 `switch_ready_v1`（此时仍为原版帧），在其 `ChannelFutureListener`（Netty EventLoop 线程）中原子将 `splitter/decompress/compress/prepender` 替换为 `NetOptFrameDecoder` 与 `NetOptFrameEncoder`。
4. **服务端切换与恢复**：
   - Velocity 在 EventLoop 收到 `switch_ready_v1` 后，原子替换本端 `frame`/`compression` Handler 为 `NetOptFrameDecoder` 与 `NetOptBatchZstdEncoder`，随后释放配置挂起，正常进入 `PLAY`。
5. **切服窗口重置**：
   - 玩家在 Velocity 内部切换子服时，公网 TCP 连接与 NetOpt Pipeline 保持不断；新子服进入 `CONFIGURATION` 时，Velocity 只需下发一个带 `FLAG_RESET_DICT (0x04)` 的空同步帧重置双方 Zstd 滑动窗口。

### 3.3 线缆帧格式（`NetOptFrame`）

```text
+--------------------+-------+------------------------------------------+
| frameLen (VarInt)  | flags | payload (frameLen - 1 bytes)             |
+--------------------+-------+------------------------------------------+
```

- `frameLen`：紧随其后的 `flags + payload` 总字节数（VarInt，最大保护上限如 `8 MB` 防恶意大包 OOM）。
- `flags`（1 byte）：
  - `bit 0 (0x01)`：`FLAG_COMPRESSED` — `1` 表示 `payload` 为 Zstd 流式压缩块（以 `ZSTD_e_flush` 结束，保留连接级滑动窗口）；`0` 表示明文直通。
  - `bit 1 (0x02)`：`FLAG_BATCH` — `1` 表示解压后的明文是批帧序列 `[VarInt subLen_1][pktBytes_1][VarInt subLen_2][pktBytes_2]...`；`0` 表示单个完整原版包 `[pktBytes]`（不可与 `FLAG_LARGE_FRAME` 组合）。
  - `bit 2 (0x04)`：`FLAG_RESET_DICT` — `1` 表示解压本帧前同时调用小包流与大包流 `ZstdDecompressCtx.reset()` 重置滑动窗口（保留 S2C 会话缓存）。
  - `bit 3 (0x08)`：`FLAG_CACHE_TAGGED` — 单独置位时为 v2 逐包缓存标签；与 `FLAG_LARGE_FRAME` 组合时为 v3 大包紧凑 2-bit token 流 `VarInt((slotId << 2) | op)`（`0=PLAIN`、`1=STORE`、`2=REF`、`3=EVICT`）。
  - `bit 4 (0x10)`：`FLAG_LARGE_FRAME` — `1` 表示本帧为 S2C 大包分流帧，压缩/解压使用独立的大包流式 Zstd 上下文（`largeZstd`），绝不污染小包流历史字典。

---

## 4. `netopt-core` 核心组件设计

1. **`ZstdStreamContext`（大小包分离的连接级原生流式上下文）**
   - 封装 `com.github.luben.zstd.ZstdCompressCtx` 与 `ZstdDecompressCtx`，直接通过 `compressDirectByteBuffer` / `decompressDirectByteBuffer` 操作 Netty Direct `ByteBuf`，避免中间 `byte[]` 堆拷贝。
   - **大小包双流分流参数（v3 默认启用，阈值 `8192 B`）**：
     - **小包流（`< 8 KiB`）**：默认 `level = 3`，`windowLog = 20`（可配 `10..22`），走无缓存标签微批合帧，兼顾高速与高压缩率，不再被大区块数据冲刷历史字典。
     - **大包独立流（`>= 8 KiB`）**：先排空前序小包缓冲以保严格 FIFO 顺序，再走独立连接级流式 Zstd（默认 `windowLog = 20`、`level = 6`，推荐配置 `w20–21 / l6–7`），通过 lazy 深搜索消除 Zstd 3 相对 libdeflate 6 的纯区块反胀并跨区块复用窗口；全命中短帧（`< 48 B`）直接明文直发且不推进大包流字典。
     - 窗口仅通过 `ctx.setWindowLog(windowLog)` 与 `dctx.setLongMax(windowLog)` 配置，不启用 LDM；切服 `FLAG_RESET_DICT` 同步重置小包与大包流并显式重设参数，但**保留**会话/CDC 缓存；协商阶段将 `NegotiatePayload` 与配置快照固化，免疫 `/netopt reload` 期间的参数不一致。
     - **写回调重入与失败一致性保护**：`NetOptBatchZstdEncoder` 在调用下游 `ctx.write*` 前先行退役旧批次与 Promise 快照（防止同步写完成回调重入 `write()` 丢包）；凡修改了有状态 Zstd 上下文或会话缓存的帧，写出失败或中途抛异常时立即关闭通道防止双端状态漂移。
     - **免压阈值**：S2C 合并后总明文 `< 48 B` 时设 `flags = 0x00` 直接明文发出；C2S 仅单包 `>= 256 B` 时压缩。
   - 生命周期：在 `channelInactive` / `handlerRemoved` 中幂等 `close()` 释放全部原生内存。
2. **`FastCdcChunker` & `SessionCacheSender/Receiver`（纯字节内容定义分块缓存）**
   - 服务端单端采用确定性 SplitMix64 Gear-Hash FastCDC 归一化双掩码切块（默认 `min = 512 B`、`avg = 2048 B`、`max = 8192 B`），零堆分配、不解析任何 Play Packet ID；
   - 默认单连接槽位数 `16,384`、总内存上限 `32 MiB`、`minEntryBytes = 256`；局部修改后的重访区块仅传输变更片段，未变片段发射紧凑 2-bit `REF` 引用；客户端纯执行端零哈希按槽位重组并 fail-closed 校验所有边界。
3. **`AdaptiveFlushController`（发包密度自适应动态合帧）**
   - EventLoop 线程内无锁 2×100ms 滑动窗口估算当前 S2C 发包速率与空闲间隔：低密度或空闲停顿（`>= 120 ms`，跨过 2 个以上 MC Tick）后首包立即使用 `minIntervalMs`（默认 `1 ms`）压低尾延迟，高频突发区间（`60–400 pkt/s`）平滑线性插值至 `maxIntervalMs`（默认 `8 ms`）最大化合帧压缩比；
   - 静态模式下若同时关闭自适应、外部读完刷出与通道 flush 触发，强制 `1 ms` 硬保底杜绝 `flush-interval-ms = 0` 导致的无限停摆。
4. **`BatchAccumulator`（批帧拼装器）**
   - 复用每连接一个 Direct `ByteBuf` 作为批缓冲区（初始 4 KB，上限 `maxBatchBytes = 65536`）。
   - 写入每个子包时先写 `VarInt(subLen)` 再拷贝包字节；若只有 1 个子包且触发立即 Flush，则直接跳过 `subLen` 发单包帧（`bit1 = 0`），省去 1–2 字节。
5. **`BundleTracker`（Bundle 原子性保护）**
   - 识别连续成对出现的 `BundleDelimiterPacket` 边界（在 `fabric-server` 侧直接通过包实例判断，在 Velocity 侧结合连接状态或标记位判断），处于 `inBundle == true` 时禁止中途因字节阈值或定时器切帧，确保一个 Bundle 在同一批帧中完整送达。

---

## 5. `netopt-fabric` 服务端设计（`fabric-server`）

### 5.1 内网强制免压
- 配置项 `server.mode = BEHIND_VELOCITY | STANDALONE`（默认 `BEHIND_VELOCITY`）。
- 在 `BEHIND_VELOCITY` 模式下，Mixin 拦截压缩阈值配置与 `Connection.setupCompression`，直接跳过原版/Krypton 压缩层安装，无需手动修改各子服 `server.properties`。

### 5.2 发送模式配置与默认每 Tick Flush 合并（`FLUSH_CONSOLIDATION`）
- 配置项 `server.send-mode = FLUSH_CONSOLIDATION | ASYNC_QUEUE | VANILLA`（默认 `FLUSH_CONSOLIDATION`），`server.flush-consolidation-threshold = 256`。
- **`FLUSH_CONSOLIDATION`（默认，零乱序风险）**：
  - 仅在稳定 `PLAY` 阶段生效；`HANDSHAKING` / `STATUS` / `LOGIN` / `CONFIGURATION` 阶段与协议切换期间一律走原版直通。
  - 严格保留原版 `Connection` 单一 EventLoop FIFO 写出路径，不绕过 `PacketEncoder`，不破坏 `packet.isTerminal()` 协议切换逻辑。
  - 非 P0 普通包抑制单包 `flush`（仅 `write`），并在以下时机触发 `channel.flush()`：
    1. `ServerTickEvents.END_SERVER_TICK` 统一遍历本 Tick 有待刷出数据的活跃连接执行一次 `flush`；
    2. 遇到 P0 即时包（`KeepAlive`、`PongResponse`、`BlockChangedAck`、`PlayerPosition`、`ContainerSetSlot`、`Disconnect`、`Ping`）或 `packet.isTerminal()` 时立即 `flush`；
    3. 单连接未刷包数达到 `flush-consolidation-threshold`（默认 `256`）或通道不可写时提前 `flush`。
  - **Bundle 原子性保护**：追踪 `ClientboundBundleDelimiterPacket` 与 `ClientboundBundlePacket` 边界，`inBundle` 期间禁止中途因阈值/P0/Tick 末触发 `flush`，直到 Bundle 结束再统一刷出。
  - 断线（`channelInactive`）或切出 `PLAY` 阶段（`setupOutboundProtocol`）时立即清理脏标记并刷出残留包，内置轻量诊断计数（总写出包数、总 flush 次数、平均 `packets / flush`）。

### 5.3 广播包单 Tick 一次序列化缓存（`BroadcastSerializationCache`）
- 配置项：`broadcast-cache-enabled = false`（默认关闭以零额外主线程开销，且 `send-mode = "VANILLA"` 时强制跳过）、`broadcast-cache-max-entries = 2048`、`broadcast-cache-max-bytes = 16777216`（16 MB 堆外缓存硬上限）。
- **2-Hit 晋升与安全共享上下文**：
  - 第 1 次见到某广播包实例时仅记录有界轻量哨兵（零 `ByteBuf` 分配、零主线程预编码），避免单接收者包白白消耗主线程 CPU；第 2 次在兼容上下文下见到同一实例时编码一次存入缓存，第 3 次及以后零拷贝复用；
  - 针对 MC 26.1.2 按连接调用 `CLIENTBOUND_TEMPLATE.bind(...)` 产生不同 `StreamCodec` 实例的情况，当连接无 ViaVersion/Translator 转换层时，按同服 `RegistryAccess` 作用域 + `(protocolId, flow, codec.getClass())` 安全跨连接共享；含转换层或未知上下文时严格退回 `codec` 实例身份校验。
- **严格作用域与零泄漏生命周期**：仅在服务器主线程、稳定 `PLAY` 阶段、无未完成协议切换、`!packet.isTerminal()` 且命中不可变广播包白名单时启用；每次命中返回 `retainedDuplicate()`，在 `END_SERVER_TICK` 与停服钩子的 `try/finally` 中全量 `release()` 并清空。

### 5.4 可选 Per-Connection 无锁异步发包管线（`ASYNC_QUEUE` 对照模式）
- **队列选型**：每连接挂载一个 `MpscUnboundedArrayQueue<OutboundEntry>`（JCTools，`chunkSize = 1024`，软上限 `32,768`）。
- **主线程零分配入队**：Mixin 拦截 `Connection.send(Packet<?>, ChannelFutureListener, boolean)`：
  - 主线程仅完成不可变性判断 + `queue.offer(entry)`，**不再创建 lambda / `ChannelPromise` / 逐包调用 `eventLoop.execute()`**。
  - 仅在以下 3 种时机通过 `AtomicBoolean flushSignaled.compareAndSet(false, true)` 向该连接的 **Netty EventLoop** 投递一次 `drainAndFlush()`：
    1. **P0 即时包入队**（`KeepAlive`、`PongResponse`、`BlockChangedAck`、`PlayerPosition`、`ContainerSetSlot`、`Disconnect`、协议切换包）；
    2. **队列深度达到批量阈值**（默认 `256` 包）；
    3. **Tick 结束统一唤醒**（`ServerTickEvents.END_SERVER_TICK` 遍历所有在线玩家连接统一触发）。
- **EventLoop 复用编码线程**：
  - `drainAndFlush()` 直接在该连接绑定的 Netty EventLoop 线程中循环出队、调用原版 `PacketCodec` 序列化到 Pooled Direct `ByteBuf`、合并写出后一次性 `ctx.flush()`。
  - **优势**：1）单连接天然 FIFO 严格保序；2）`ByteBuf` 分配、写出、释放全部在同一 EventLoop 线程，最大化命中 Netty ThreadLocal 内存池，显著降低服务端 GC 压力；3）Tick 末一次性 TCP write 为 Velocity 侧提供天然的 Tick 边界信号。

### 5.5 线程安全分级策略（`ASYNC_QUEUE` 模式）

| 分级 | 包类型示例 | 处理方式 |
|---|---|---|
| **A 类（直接异步）** | `ENTITY_VELOCITY`、`ENTITY_RELATIVE_MOVE`、`ENTITY_HEAD_LOOK`、`ENTITY_ROTATION`、`MULTI_BLOCK_CHANGE`、`UPDATE_SCORE`、`TEAMS`、`PLAYER_INFO_UPDATE`、`CHUNK_DATA`、`UPDATE_LIGHT` 等不可变值包（占总包数 >85%） | 直接将 `Packet` 对象入队，序列化全部在 EventLoop 线程执行。 |
| **B 类（主线程快照/预编码）** | `SET_SLOT`、`WINDOW_ITEMS`（可变 `ItemStack`）、`BLOCK_ENTITY_DATA`（可变 `CompoundTag`）、`ENTITY_METADATA`（可变列表） | 主线程快速深拷贝快照或预编码到 Pooled `ByteBuf` 后入队，网络写出仍全异步。 |
| **C 类（第三方 `CustomPayload`）** | `CUSTOM:tiscm:network/v1` 等所有模组包 | 默认主线程预编码进 `ByteBuf` 后入队；支持配置文件将已验证不可变的通道加入白名单放行至 A 类。 |
| **D 类（协议屏障）** | `StartConfiguration`、`FinishConfiguration`、`Disconnect`、`BundleDelimiterPacket` | 插入队列屏障标记，EventLoop 处理到屏障前强制完成前序 Drain，严禁越序。 |

### 5.6 慢连接背压保护（`ASYNC_QUEUE` 模式）
- 单连接队列积压 `> 16,384` 包或待发字节 `> 4 MB` 时，进入背压保护态：仅对该慢连接丢弃纯装饰性低优包（`ClientboundLevelParticlesPacket`、`ClientboundSoundPacket`，**严禁丢弃** `ClientboundSetEntityMotionPacket` 等玩家运动/击退同步包），明确向传入的 `ChannelFutureListener` 通知失败并记录告警指标，**绝不阻塞主线程**；同时将 `inBundle` 状态持久化为队列实例字段防止跨多轮 drain 拆散 Bundle；达到硬上限（如 `65,536` 包或持续超限）时主动断开异常卡死连接保护全服 Direct Memory。

---

## 6. `netopt-fabric` 客户端设计（`fabric-client`）

- **极简 Mixin 暴露面（跨 26.1.2 / 26.2 / 26.3）**：
  - 握手收发统一使用 Fabric API 的 `PayloadTypeRegistry` + `ClientConfigurationNetworking`；
  - 仅在 `Connection` 上保留极简 Accessor 获取 Netty `Channel`，用于收到 `switch_v1` 后在 EventLoop 原子替换 `splitter`、`decompress`、`compress`、`prepender`。
- **原版无感 Fallback**：未收到服务端 `negotiate_v1` 时，客户端不会执行任何 Pipeline 修改，100% 原版兼容进入任意第三方服务端。
- **原生库降级**：启动时预检测 `zstd-jni` 可用性；若失败则记录警告日志并在握手中清除 `CAP_ZSTD_STREAM` 位（降级为仅批帧或原版），绝不导致客户端启动/进服崩溃。
- **C2S 策略**：单包零等待直通，`< 256 B` 明文、`>= 256 B` 流式 Zstd。

---

## 7. `netopt-velocity` 代理端设计（`velocity`）

### 7.1 准入策略（全服 `REQUIRED` + 玩家级 `OPTIONAL`）
- 配置文件 `plugins/pwt-netopt/config.toml`：
  - `policy = "REQUIRED"`（默认全服强制）
  - `optional-players = []`（支持 UUID 与玩家名；正版模式下按 UUID 精确匹配）
  - `optional-permission = "netopt.optional"`（与现有 `LuckPerms-Velocity` 无缝协同）
  - `kick-message = "<red>本服务器需要安装 pwt-netopt 模组（v1.x）以优化网络延迟与带宽。</red>"`
  - `handshake-timeout-ms = 3000`
- 动态管理指令（权限 `netopt.admin`）：`/netopt allow <player>`、`/netopt revoke <player>`、`/netopt reload`、`/netopt status [player]`。

### 7.2 公网微批合帧、大小包分流与自适应低延迟 Flush
`NetOptBatchZstdEncoder` 挂载在 Velocity 公网连接的原 `compression-encoder` 位置，结合 v3 大小包分流与 4 重触发机制兼顾极致压缩与低延迟：
1. **发包密度自适应动态微批（主力默认）**：默认 `adaptive-flush = true`（`1–8 ms` 动态插值，`low-pps = 60`、`high-pps = 400`、`idle-gap = 120 ms`），发包稀疏或真正空闲首包低至 `1 ms` 快速写出，密集突发（含 50 ms Tick 周期性批次）平滑放宽至 `8 ms` 保高合帧率；静态模式与全部主动刷出均关闭时强制 `1 ms` 下限防停摆。
2. **字节阈值与大包分流切帧**：小包批缓冲达 `16 KB`（或 `max-batch-bytes = 64 KB`）立即切帧；`>= 8 KiB` 大包先排空前序小包再走独立大包流式 Zstd（默认 `w20 / l6`，推荐 `w20–21 / l6–7`）+ FastCDC 分块缓存（处于 `inBundle` 时仅 `write` 不提前 `flush`）。
3. **可选后端读完触发（`backend-read-complete-flush`）**：默认 `false` 避免内网 TCP 拆包打碎微批；当确认后端启用稳定的 Tick 合并刷出且追求极限低延迟时可按需开启。
4. **P0 即时包触发**：遇到关键低延迟信号（`FLUSH_PRIORITY`）或协议切换包，立即连同当前批缓冲一起 `ZSTD_e_flush` 写出。

### 7.3 内置精简 SQLite 流量统计（替代 `velocity-traffic-stats`）
- **完全移除 `PacketEvents` 前置依赖**，不再按包类型拆表，直接基于 Netty Handler 精确计量，并在 `TrafficAggregator` 中引入**事务化待提交重传缓冲**：`flushToDatabase()` 先汇总至 pending 缓冲，仅在 SQLite 事务 commit 成功后清空，写库失败时保留积压并在下次刷盘自动重试（零漏记、零重复入账）。
- **明确区分口径**：独立统计 `s2c_cache_candidates`、`s2c_cache_candidate_bytes`、`s2c_cache_hits`、`s2c_cache_hit_bytes`、`s2c_cache_evictions`，在 `/netopt status`、`/netopt stats` 与 CSV 导出中分别展示「相对未压缩原包节省」「相对 VANILLA 节省」与「候选大包/分块命中率」。
- **SQLite (WAL) 表结构**（`plugins/pwt-netopt/traffic-stats.db`）：
  ```sql
  CREATE TABLE IF NOT EXISTS hourly_player_traffic (
      hour_ts       INTEGER NOT NULL,
      server_name   TEXT    NOT NULL,
      player_uuid   TEXT    NOT NULL,
      protocol_mode TEXT    NOT NULL, -- 'NETOPT' 或 'VANILLA'
      player_name   TEXT    NOT NULL,
      s2c_raw       INTEGER NOT NULL DEFAULT 0,
      s2c_wire      INTEGER NOT NULL DEFAULT 0,
      s2c_packets   INTEGER NOT NULL DEFAULT 0,
      s2c_frames    INTEGER NOT NULL DEFAULT 0,
      c2s_raw       INTEGER NOT NULL DEFAULT 0,
      c2s_wire      INTEGER NOT NULL DEFAULT 0,
      c2s_packets   INTEGER NOT NULL DEFAULT 0,
      PRIMARY KEY (hour_ts, server_name, player_uuid, protocol_mode)
  );

  CREATE TABLE IF NOT EXISTS hourly_player_online (
      hour_ts       INTEGER NOT NULL,
      server_name   TEXT    NOT NULL,
      player_uuid   TEXT    NOT NULL,
      protocol_mode TEXT    NOT NULL,
      player_name   TEXT    NOT NULL,
      active_sec    INTEGER NOT NULL DEFAULT 0,
      PRIMARY KEY (hour_ts, server_name, player_uuid, protocol_mode)
  );
  ```
- **统计指令**：`/netopt stats [server|all] [hours]`（同屏对比 `NETOPT` vs `VANILLA` 压缩比、人均 KB/s、平均每帧合包数）、`/netopt top [server|all] [hours]`、`/netopt player <name> [hours]`、`/netopt export [hours]`。

### 7.4 现有 Velocity 插件兼容矩阵
- **需移除**：`velocity-traffic-stats-1.2.1.jar`、`packetevents-velocity-2.15.1.jar`（已被内置统计完全替代）。
- **完全兼容**：`LuckPerms-Velocity-5.5.71.jar`（权限协同）、`VelocityWhitelist-0.3.0.jar`（LOGIN 阶段）、`ServerListPlus-3.5.0-Universal.jar`（STATUS 阶段）、`Essential-Playerinfo-Plugin-3.1.0-snapshot.jar`、`pwt-nickname-1.0.0.jar`。
- **GraalVM Native Image 预留**：无运行时字节码生成，配置无反射解析，`shadowJar` 不 relocate `org.sqlite`（保留 JNI 绑定）；`MethodHandle` 反射点集中于单类便于生成 `reachability-metadata.json`。

---

## 8. 实施路线图与验收目标

| 阶段 | 交付内容 | 验收标准 |
|---|---|---|
| **Phase 1：`netopt-core`** | 协议常量、握手载荷编解码、`NetOptFrame` 分帧、`ZstdStreamContext`、`BatchAccumulator`、JUnit 5 + Netty `EmbeddedChannel` 单元测试 | 单包/批帧/切服重置全通过；`PARANOID` 级别零 `ByteBuf` 泄漏；离线回放典型小包+区块流验证 Zstd 吞吐与压缩比 |
| **Phase 2：`netopt-velocity`** | 1-RTT 探测与 Stop-and-Wait 切换、全服 `REQUIRED` + 玩家 `OPTIONAL`（含 LuckPerms）、Tick 对齐微批 + Zstd、内置 SQLite 统计与 `/netopt` 指令 | 与现有 5 个保留插件共同启动无报错；原版客户端拦截/豁免、切服重置全部通过 |
| **Phase 3：`netopt-fabric`** | 服务端 MPSC 异步发包队列 + 强制免压 + 背压保护；客户端被动协商 + 原子切换 Pipeline + 跨版本兼容（26.1.2/26.2/26.3）+ 原版 Fallback | 装模组客户端可无感进入原版服；连接 Velocity 正常激活 NetOpt；ViaVersion 跨版本联调无异常 |
| **Phase 4：生产灰度与调优** | 接入 `Test` / `survival` 子服进行 A/B 对比（Spark MSPT + `/netopt stats`） | 公网 S2C 带宽预期降低 **40%–55%+**，单玩家高包率场景主线程发包占用显著下降，Ping/操作延迟无可见回退 |
