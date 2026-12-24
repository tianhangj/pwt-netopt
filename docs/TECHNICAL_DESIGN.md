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
| `pwt_netopt:negotiate_v1` | S2C | `VarInt protoVer(1)` + `byte caps` + `byte windowLog(20)` + `VarInt maxBatchBytes(65536)` | 服务端/Velocity 通告协议能力（窗口范围 `10..22`，默认 `20`） |
| `pwt_netopt:ack_v1` | C2S | `VarInt protoVer(1)` + `byte acceptedCaps` | 客户端确认已安装模组并回报实际可用能力（若 `zstd-jni` 加载失败，清除 `CAP_ZSTD` 位） |
| `pwt_netopt:switch_v1` | S2C | 空载荷（0 B） | 切换屏障：服务端发送此包后暂停下行，等待客户端就绪 |
| `pwt_netopt:switch_ready_v1` | C2S | 空载荷（0 B） | 客户端确认已静默并即将切换；写出完成后立即原子替换本端 Pipeline |

**能力位 `caps` 定义**：
- `bit 0 (0x01)`：`CAP_ZSTD_STREAM`（支持流式 Zstd）
- `bit 1 (0x02)`：`CAP_BATCH_FRAME`（支持批帧合包）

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
  - `bit 1 (0x02)`：`FLAG_BATCH` — `1` 表示解压后的明文是批帧序列 `[VarInt subLen_1][pktBytes_1][VarInt subLen_2][pktBytes_2]...`；`0` 表示单个完整原版包 `[pktBytes]`。
  - `bit 2 (0x04)`：`FLAG_RESET_DICT` — `1` 表示解压本帧前先调用 `ZstdDecompressCtx.reset()` 重置滑动窗口。

---

## 4. `netopt-core` 核心组件设计

1. **`ZstdStreamContext`（连接级原生上下文）**
   - 封装 `com.github.luben.zstd.ZstdCompressCtx` 与 `ZstdDecompressCtx`，直接通过 `compressDirectByteBuffer` / `decompressDirectByteBuffer` 操作 Netty Direct `ByteBuf`，避免中间 `byte[]` 堆拷贝。
   - **压缩参数**：
     - 默认 `level = 3`，`windowLog = 20`（1 MB 滑动窗口，可配置范围 `10..22`）。相较原默认 `windowLog = 16`（64 KB，装不下 2 个原始区块）与 `level = 1`，大窗口结合 `level = 3` 的匹配深度可实现跨区块字典复用，显著消除纯区块反胀并进一步压低混合下行流量，同时编码耗时仍明显快于 `libdeflate` 6。
     - 窗口仅通过 `ctx.setWindowLog(windowLog)` 与 `dctx.setLongMax(windowLog)` 配置，不启用 LDM；切服重置窗口后显式重设参数；协商阶段将 `NegotiatePayload` 与配置快照固化，免疫 `/netopt reload` 期间的窗口不一致。
     - **自适应低延迟降级**：当待压缩批缓冲或队列积压超过高水位（48 KB）时，动态切换至 `level = -1`（Zstd fast 模式）优先保低延迟；回落后恢复默认等级 `3`。
     - **免压阈值**：S2C 合并后总明文 `< 48 B` 时设 `flags = 0x00` 直接明文发出；C2S 仅单包 `>= 256 B` 时压缩。
   - 生命周期：在 `channelInactive` / `handlerRemoved` 中幂等 `close()` 释放原生内存。
2. **`BatchAccumulator`（批帧拼装器）**
   - 复用每连接一个 Direct `ByteBuf` 作为批缓冲区（初始 4 KB，上限 `maxBatchBytes = 65536`）。
   - 写入每个子包时先写 `VarInt(subLen)` 再拷贝包字节；若只有 1 个子包且触发立即 Flush，则直接跳过 `subLen` 发单包帧（`bit1 = 0`），省去 1–2 字节。
3. **`BundleTracker`（Bundle 原子性保护）**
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
- 配置项：`broadcast-cache-enabled = true`、`broadcast-cache-max-entries = 2048`、`broadcast-cache-max-bytes = 16777216`（16 MB 堆外缓存硬上限）。
- **严格作用域**：仅在服务器主线程、稳定 `PLAY` 阶段、无未完成协议切换、`!packet.isTerminal()` 且命中纯不可变、无玩家私有上下文的广播包白名单（实体位移/速度/转头、单/多方块与方块事件、世界事件、移除实体、卸载区块、计分板/队伍、区块与光照包）时启用；严禁缓存含可变引用（`ItemStack`、`CompoundTag` 等）、第三方 `CustomPayload`、`Bundle` 包或终止包。
- **零拷贝复用与零泄漏生命周期**：以 `IdentityHashMap<Packet<?>, CacheEntry>`（附带出站 `StreamCodec` 实例校验）为键，首次遇到广播包时编码至 Pooled Direct `ByteBuf` 存入缓存，同 Tick 后续玩家命中时取出 `retainedDuplicate()` 写出至 `HandlerNames.ENCODER` 下游（绕过重复编码，严格遵循 `FLUSH_CONSOLIDATION` 与 `channel.isWritable()` 顺序）；在 `END_SERVER_TICK` 与停服钩子的 `try/finally` 中全量 `release()` 并清空，杜绝跨 Tick 滞留与堆外内存泄漏。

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
- 单连接队列积压 `> 16,384` 包或待发字节 `> 4 MB` 时，进入背压保护态：仅对该慢连接丢弃可恢复的低优包（`WORLD_FX` 粒子/音效、非玩家自身的低优先 `ENTITY_VELOCITY`），并记录告警指标，**绝不阻塞主线程**；达到硬上限（如 `65,536` 包或持续超限超时）时主动断开异常卡死连接保护全服 Direct Memory。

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

### 7.2 公网微批合帧与低延迟 Flush
`NetOptBatchZstdEncoder` 挂载在 Velocity 公网连接的原 `compression-encoder` 位置，采用 4 重触发机制兼顾极致压缩与低延迟：
1. **Tick 对齐即时触发（主力）**：监听后端子服连接的 `channelReadComplete`，后端 `fabric-server` Tick 末一次性写出到达后，立刻对公网连接触发 `flushBatch()`（几乎 **0 ms 额外等待**）。
2. **P0 即时包触发**：遇到关键低延迟包或协议切换包，立即连同当前批缓冲一起 `ZSTD_e_flush` 写出。
3. **字节阈值切帧**：普通批缓冲达 `16 KB` 或大包（区块）累计达 `64 KB` 立即切帧写出（处于 `inBundle` 时延后至 Bundle 结束）。
4. **兜底微批定时器**：`8 ms` 定时 Flush，覆盖非连续包或未装模组的普通后端服。

### 7.3 内置精简 SQLite 流量统计（替代 `velocity-traffic-stats`）
- **完全移除 `PacketEvents` 前置依赖**，不再按包类型拆表，直接基于 Netty Handler 精确计量：
  - **NetOpt 玩家**：在 `NetOptBatchZstdEncoder` / `NetOptFrameDecoder` 内直接记录压缩前 `raw`、压缩后 `wire`、`packets`（批内逻辑包数）与 `frames`（实际公网批帧数）。
  - **Vanilla Fallback 玩家**：在原版 `compression` 层内外挂极简只读 `ByteBuf.readableBytes()` 计数探针。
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
      hour_ts     INTEGER NOT NULL,
      server_name TEXT    NOT NULL,
      player_uuid TEXT    NOT NULL,
      player_name TEXT    NOT NULL,
      active_sec  INTEGER NOT NULL DEFAULT 0,
      PRIMARY KEY (hour_ts, server_name, player_uuid)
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
