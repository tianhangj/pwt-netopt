# AGENTS.md — `pwt-netopt` 开发与架构约束指南

本文件面向参与 `pwt-netopt` 开发的 AI Agent 与工程师。修改或新增任何代码前，请务必先阅读本文件与 [docs/TECHNICAL_DESIGN.md](docs/TECHNICAL_DESIGN.md)。

---

## 1. 项目定位与模块划分

`pwt-netopt` 是一个面向 **Minecraft Java Edition 26.1.2+ (Fabric)** 与 **Velocity 3.x** 的纯传输层网络优化工程，目标是在保持服务端低延迟与原版机制一致性的前提下：
1. 通过无锁队列将 `fabric-server` 主线程发包完全异步化，消除高频小包（实测单玩家峰值 `27,184 pkt/s`）对主线程 MSPT 与 GC 的冲击；
2. 通过 **Tick 对齐微批合帧（Batch Frame）+ 流式 Zstd（64 KB 滚动窗口）** 消除原版 `256 B` 阈值下 `98.47%` 小包裸奔膨胀，大幅压低公网带宽；
3. 支持 **Velocity 全局 `REQUIRED` + 玩家级 `OPTIONAL`（配置/LuckPerms 权限豁免）**，并保证客户端可无感 Fallback 回原版协议进入未安装服务端；
4. 在 `netopt-velocity` 内置零 `PacketEvents` 依赖的精简 SQLite 流量统计，直接替代原 `velocity-traffic-stats`。

### 多模块结构（包名根：`pwt.netopt`）

| 模块 | 目标环境 | 职责边界 |
|---|---|---|
| `netopt-core` | 纯 Java 21 + Netty + `zstd-jni` | **严禁引入 Minecraft / Fabric / Velocity 依赖**。负责协议常量、握手载荷编解码、`NetOptFrame` 分帧、流式 Zstd 上下文封装、批帧拼装/拆解器。 |
| `netopt-velocity` | Velocity 3.x + Java 21 | 公网段（`Client ↔ Velocity`）协商、全服 `REQUIRED`/玩家 `OPTIONAL` 准入、Tick 对齐微批合帧 + 流式 Zstd、切服窗口重置、内置 SQLite (WAL) 流量统计与 `/netopt` 指令。 |
| `netopt-fabric` | Fabric 26.1.2+ (Client & Server) | **服务端**：MPSC 异步发包队列、EventLoop 复用编码、后端模式无视原版压缩配置（强制 `-1`）、直连模式复用 `netopt-core`。<br>**客户端**：被动协商、原子替换 Netty Pipeline、原生库降级、无感原版 Fallback。 |

---

## 2. 不可违背的架构红线（Hard Invariants）

### 2.1 纯传输层原则与 ViaVersion 跨版本兼容（26.1.2 / 26.2 / 26.3）
- **`netopt-transport` 严禁解析或硬编码 Play 阶段 Packet ID**。它必须作为透明字节传输层工作在 `cipher`（加密层）与 `via`（ViaVersion/ViaFabricPlus）/ `minecraft-codec` 之间。
- 协议协商必须仅使用 `CONFIGURATION` 阶段的 `CustomPayload`（通道前缀 `pwt_netopt:`）与原版 `Ping/Pong` 哨兵包，确保 ViaVersion 跨版本透明透传。
- 客户端 `fabric.mod.json` 与 Mixin 暴露面必须极简化，只触碰最稳定的 `Connection` 与 Fabric API 网络接口，避免因 26.1.2 → 26.2 → 26.3 内部类变动导致失效。

### 2.2 零竞态 Pipeline 切换（Stop-and-Wait Barrier）
- **严禁在未收到 `pwt_netopt:switch_ready_v1` 之前向客户端发送任何新协议帧**。
- **严禁在 Minecraft 主渲染线程/主游戏线程直接修改 Netty Pipeline**；所有 `pipeline().replace(...)` / `addBefore(...)` 操作必须在目标 `Channel` 对应的 **Netty EventLoop 线程**中、且紧随切换屏障包写出完成（`ChannelFutureListener`）后原子执行。
- **严禁主动注入非标字节**：客户端未收到服务端 `pwt_netopt:negotiate_v1` 时，必须保持 100% 原版 Netty Pipeline。
- **`zstd-jni` 故障安全**：客户端或服务端若因平台/安全软件导致原生 Zstd 库加载失败，**不得抛异常崩溃**，必须优雅降级为 `batch-only`（仅合帧不压缩）或回退原版。

### 2.3 主线程异步队列线程安全红线（`fabric-server`）
- **绝对禁止在主线程阻塞等待网络 I/O 或慢连接**：队列满或慢连接积压时，仅对该连接触发低优先级包降级/丢弃，严禁反压主线程。
- **禁止逐包提交 `eventLoop.execute(lambda)`**：必须使用每连接独立的无锁 `MpscUnboundedArrayQueue` + `AtomicBoolean flushSignaled` CAS 合并唤醒，且由**该连接所属的 Netty EventLoop 线程**直接执行 Drain、序列化与写出（保证 FIFO 保序与 Pooled `ByteBuf` 同线程回收）。
- **可变对象快照隔离**：
  - 仅允许已确认不可变的值对象包（A 类：`ENTITY_*`、`MULTI_BLOCK_CHANGE`、`UPDATE_SCORE`、`TEAMS`、`PLAYER_INFO_UPDATE`、`CHUNK_DATA` 等）延迟到 EventLoop 线程序列化；
  - 含可变引用包（B 类：`ItemStack`、`CompoundTag` 等）以及未列入不可变白名单的第三方 `CustomPayload`（C 类），必须在主线程完成不可变快照或预编码进 Pooled `ByteBuf` 后再入队，严禁把可变游戏状态暴露给异步线程读取。
- **Bundle 原子性保护**：切帧与 Flush 逻辑必须追踪 `BundleDelimiterPacket` 边界（`inBundle` 状态），禁止将一个 Bundle 拆散到两个网络 Flush 周期中。

### 2.4 低延迟与 C2S 策略
- **C2S 零合批直通**：上行包始终单包即时写出（`bit1 = 0`），`< 256 B` 直接免压透传（`flags = 0x00`），避免操作延迟或放置方块手感变黏。
- **S2C P0 包零等待**：`KeepAlive`、`PongResponse`、`BlockChangedAck`、`PlayerPosition`、`ContainerSetSlot`、`Disconnect` 与协议阶段切换包必须立即触发 Flush，不得等待 Tick 末或微批定时器。

### 2.5 依赖、打包与 GraalVM Native Image 约束
- **严禁引入 `PacketEvents` 依赖**。
- **SQLite JNI 打包**：在 `netopt-velocity` 的 `shadowJar` 中，**严禁 relocate `org.sqlite`**，否则 `org.xerial:sqlite-jdbc` JNI 绑定会失效。
- **Native Image 友好**：`netopt-core` 与 `netopt-velocity` 中避免运行时动态字节码生成与复杂反射；Velocity 获取 Netty `Channel` 时仅在启动/首次调用处使用集中封装的 `MethodHandle` 缓存；配置文件采用无反射解析（TOML / `java.util.Properties`）。
- **现有插件共存**：`netopt-velocity` 不得拦截 `STATUS`（ServerListPlus）或 `LOGIN`（VelocityWhitelist）阶段；`PluginMessageEvent` 监听仅消费 `pwt_netopt:` 命名空间，放行其他插件消息（如 `Essential-Playerinfo-Plugin`、`pwt-nickname`）。

---

## 3. 编码规范与资源管理

1. **Java 版本**：统一使用 **Java 21** 语法（`record`、`switch` 表达式等），无外部重型框架依赖。
2. **Direct `ByteBuf` 零泄漏**：所有自定义 Netty Handler 必须严格配对 `ReferenceCountUtil.release(...)`（使用 `try / finally`），并在单元测试中开启 `-Dio.netty.leakDetection.level=PARANOID` 验证零泄漏。
3. **原生内存释放**：每个连接持有的 `ZstdCompressCtx` / `ZstdDecompressCtx` 必须在 `handlerRemoved` 与 `channelInactive` 中幂等 `close()`，防止断线泄漏原生内存。
4. **日志与可观测性**：默认不打印逐包调试日志；提供 `debug-pipeline` 配置开关仅在首个连接或显式开启时打印 Pipeline 顺序与协商状态转换。

---

## 4. 变更与验收检查清单

每次提交或完成一个里程碑前，必须核对：
- [ ] `netopt-core` 单元测试全部通过：单包免压、批帧拼拆、流式 Zstd 跨帧字典复用、切服 `RESET` 帧同步、`PARANOID` 级 `ByteBuf` 零泄漏。
- [ ] 协商与 Fallback 验收：
  - 未装模组客户端进 `REQUIRED` 服 → 1 RTT 内被拦截并显示自定义文案；
  - 拥有 `netopt.optional` 权限或白名单的未装模组客户端 → 1 RTT 内静默回退原版并正常游玩；
  - 已装模组客户端进未装模组的原版/第三方服 → 零报错、100% 原版行为；
  - 已装模组客户端在 Velocity 多子服之间来回切换 → Zstd 窗口正常重置、无解包异常。
- [ ] 性能与流量验收：通过 `/netopt stats` 对比 `NETOPT` 与 `VANILLA` 实测压缩比、平均每帧合包数、人均 KB/s，并配合 Spark 确认 `fabric-server` 主线程发包占比显著下降且无新增卡顿或 GC 尖刺。
