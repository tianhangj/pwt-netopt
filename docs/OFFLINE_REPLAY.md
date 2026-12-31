# pwt-netopt 离线流量回放

打开 [v1 交互报告](../run/replay/v1/baseline.html) 可以切换场景、方向和配置。每行都经过项目实际编码器和解码器的逐包校验。原始输入保存在 [run/replay/v1](../run/replay/v1/)，不随 Gradle `clean` 删除。该目录被 Git 忽略，换机器时请保留 [v1 数据包](../run/replay/pwt-replay-v1.zip)，解压到 `run/replay`。

这些是按生产统计约束生成的**离线传输样本**。SQLite 中没有原始报文、微秒时间线、玩家移动轨迹或区块重访记录。文件可用于测量传输层，不能直接发给游戏客户端，也不能用于推断真实玩家的缓存命中率。

## 复测

在项目根目录的 PowerShell 中运行。只回放已有样本时无需服务端、客户端、SQLite 或网络。Gradle 依赖需要已缓存在本机。脚本会在 `../../java` 下查找 JDK 25 和 21，也可传入 `-Java25` 和 `-Java21` 指定目录。

```powershell
# 日常回归，八个场景，当前默认配置，正式计时三轮
.\tools\replay\replay.ps1

# 完整的 11 组下行配置
.\tools\replay\replay.ps1 -Presets all

# 只测缓存重访，五轮取中位数
.\tools\replay\replay.ps1 -Cases 'explore,revisit,changed' -Presets 'default,off,whole,cdc1k' -Rounds 5

# 自定义大包流参数。下例用等级 8、窗口 log 20、CDC 目标 2048 B、32 MiB 缓存
.\tools\replay\replay.ps1 -Cases 'mean,explore' -Presets 'default,l8w20c2048m32'

# 单独做泄漏检查，避免用带检测开销的时间判断性能
.\tools\replay\replay.ps1 -Cases 'quiet' -Rounds 1 -Paranoid
```

结果文件以时间戳命名，保存在 `run/replay/results/`。有 Python 3 时，脚本自动生成 HTML 和 `.delta.csv`。差值按 `(本次 / 基线 − 1) × 100%` 计算，负值代表用量或耗时下降。默认对照 [baseline.csv](../run/replay/v1/baseline.csv) 中相同场景、方向、配置的记录。新参数优先对照同轮 `default`，缺少同轮对照时使用基线的 `default`。差值文件的 `reference_run` 和 `reference` 标明选用的对照。可用 `-Baseline <csv路径>` 指向上一次结果。不同输入 SHA-256、包数、Raw 或参考线缆量会中止对比。若修改了默认参数，先核对两份 CSV 中的参数列。

### 生成新的数据版本

```powershell
.\tools\replay\replay.ps1 -Generate -Dataset v2 -Presets all
```

`-Generate` 要求 Python 3 和本地 26.1.2 测试存档，已有数据集会受到保护。重建时保持源文件稳定。换数据源可按下面步骤分别执行，路径相对仓库根目录。直接调用 Gradle 时请设置 JDK 25 和 Java 21 工具链。

```powershell
python tools/replay/profiles.py --db ../velocity-traffic-stats/data/traffic-stats.db --out run/replay/v2
.\gradlew.bat --offline :netopt-fabric:generateReplay '--args=run/replay/v2 run/server/world/dimensions/minecraft/overworld/region'
.\gradlew.bat --offline :netopt-core:replay '--args=run/replay/v2 run/replay/v2/baseline.csv 3 all all'
python tools/replay/report.py --data run/replay/v2
```

最后一个 Gradle 任务的五个参数依次为数据目录、CSV 路径、奇数轮次、场景列表、配置列表。回放任务只依赖 core 的测试类路径。MC 相关代码只在 Fabric 测试源集，生成和回放共用的文件格式代码也只进入测试类路径。没有引入 PacketEvents 或改动线上协议。

## 如何理解 v1

匿名统计来源是 `velocity-traffic-stats/data/traffic-stats.db`。全库 121 个活跃小时、43 名玩家、1,911,990 在线秒，合计 1,798,688,960 条下行和 30,935,024 条上行计数。脚本只读访问按小时、子服、玩家和包类型聚合的历史统计。输出不含真实玩家名、玩家 UUID、聊天、原始坐标、世界种子或方块实体内容。数据包中仍有测试世界的地形特征，请按本地测试数据保管。

- [source.json](../run/replay/v1/source.json) 保留原口径汇总，[profiles.tsv](../run/replay/v1/profiles.tsv) 仅保留 `PLAY:` 和 `CUSTOM:`。排除 23,188,557 条无法映射到逻辑包的 `WIRE:UNTRACKED_FRAME` 以及配置等其他阶段。全库平均由 940.7 条计数/秒变为约 928.6 个可回放下行包/秒。
- [fit.tsv](../run/replay/v1/fit.tsv) 逐类型记录目标与实际包数、载荷和参考线缆量。按类型汇总计数乘以回放时长除以源在线时长再取整，极少见的包可能取整到 0。探针读取的是包 ID 之后的载荷。回放输入和基准 CSV 的 `raw_bytes` 都含 ID。参考流量用 JDK Deflater 6 逐包计算，含两层 VarInt 帧头，阈值 256 B。该实现与 Velocity 的原生压缩实现可能存在差异。
- 上行探针按 Netty 读缓冲与逻辑包顺序配对，可观察到 25 B 位置包只记 1 B 的情况。上行只参考计数和 Raw。所有节省百分比都相对**同一份输入**的 zlib 参考，避免混用 SQLite 的 Wire。
- 取活跃至少 300 秒的玩家小时窗口，分别按最高包率、最高区块率、最高打印机上行频率和最低包率挑选场景。每个场景只有一条连接。20 TPS、同 Tick 聚集程度、20% 的组延后 1–7 ms 以及实体运动规律均为模型假设。优先包附带立即刷出信号。没有从数据库推断每个 Tick 内的实际顺序。
- 从本地测试服 25 个区域文件读取 9,296 个完整、已照明的主世界区块。仅支持内置 zlib 区域扇区。使用原版注册表、区块段、光照、包编解码器重新序列化，坐标重排。拟合区块时从未用样本中抽取候选，按累计载荷与 zlib 大小误差选择，不使用 NetOpt 结果。平均场景 965 块中 613 块将 Y=32 以下替换为规则岩层，以补足低熵区块，保留地表与光照。自然地形对照排除了这些简化块。局部修改场景重新编码方块段，未重新模拟光照、物理或高度图。
- 高频原版类型通过 26.1.2 游戏协议编码。TIS 指标、打印机单次放置及换位放置根据本地模组字段建模。其他通道与未建模的长尾类型用 `channel-model`、`opaque` 标记。平均下行中 2,169 个 `opaque` 包占载荷约 0.59%。所有实际时序、重访假设和合成字段都随版本冻结。

## 场景与结果

默认配置采用工作区的 v3 双流，小包 Zstd 3、大包 Zstd 6，两个窗口均为 log 20，分流阈值 8 KiB，CDC 512/2048/8192 B，16,384 槽、32 MiB 账本，1–8 ms 自适应合帧。v1 共有 476,059 个双向包，含 ID 共 275,601,516 字节。对照场景共享部分输入，不应将八组直接加权为全服带宽。

| 场景 | 秒 | 下行包数 | 载荷偏差 | zlib 对统计 Wire 偏差 | 默认相对 zlib 节省 |
|---|---:|---:|---:|---:|---:|
| `mean` 全库人均 | 120 | 111,422 | −0.06% | +0.95% | 31.86% |
| `natural` 未拟合地形 | 120 | 111,422 | +11.66% | +40.40% | 21.60% |
| `peak` 生存实体高峰 | 8 | 216,970 | −0.06% | +0.05% | 63.91% |
| `explore` 连续探索 | 8 | 6,146 | +0.21% | +0.73% | −0.62% |
| `revisit` 原样重访 | 8 | 6,146 | −0.04% | −0.55% | 48.81% |
| `changed` 局部修改后重访 | 8 | 6,146 | −0.01% | −0.36% | 30.27% |
| `printer` 打印机 | 20 | 9,598 | −0.05% | −0.16% | 1.29% |
| `quiet` 低包率 | 60 | 1,527 | +0.82% | −2.06% | 3.78% |

`explore`、`revisit` 和 `changed` 的时序、小包及前 886 个区块一致。探索继续访问新块，后两组先发 RESET，保留会话缓存，再依次重访前 885 块。修改组每块写入 8 格铜块。设计的约 50% 重访比例只用于分离缓存效果。

## 参数选择

三个 [Velocity 配置片段](../tools/replay/presets/) 分别用于验证不同目标。仅合并现有 TOML 表内的对应键。每组都以其余配置保持项目默认值为前提，组合修改需要单独复测。

- **混合负载**建议先保留默认 2 KiB 分块、32 MiB 账本和大包等级 6。8 MiB 缓存容纳不下本轮约 25 MiB 的重访工作集，原样重访的线缆量比默认增加 96.4%。缓存峰值是接收端槽位中有效内容总量，未含哈希表、对象和 Zstd 原生内存。
- **频繁建设并折返**可试 `cdc1k`。与默认相比，局部修改重访减少 9.25% 线缆量，连续探索增加 1.42%，原样重访增加 2.22%。整包缓存 `whole` 在原样重访时节省最多，但改动后几乎全部失效。
- **持续探索且极少折返**可用 `off` 关闭缓存并保留双流。这组探索数据的线缆量相对默认再降 1.74%，原样重访却增加 93%。仅降低大包等级到 3 会使探索线缆量增加 13.17%，同时中位编码时间从 431 ms 降到 213 ms。
- **更短合帧等待**可选 `delay4`，把 `[compression]` 下的 `adaptive-flush-max-ms` 改成 4。平均场景的 P99 等待由 8 ms 降至 4 ms，线缆量增加 0.83%。此处只衡量编码器等待，不等同于网络 RTT。
- **可用 CPU 充足且受限于带宽**时可参考[第二轮调参](../run/replay/v1/tuning.html)。大包等级 8 让平均和连续探索的线缆量相对同轮默认分别减少 1.82% 和 2.43%，编码耗时分别增加 46% 和 42%。连续探索由相对 zlib 增加 0.62% 变为节省 1.82%。相同配置跨轮的线缆字节数一致，耗时则受本机负载影响明显。只用同一轮的同一场景比较耗时，跨轮耗时差用于提示复核。
- 完整矩阵还包含 `cache8`、`cdc4k`、`level5`、`level7`、`w21`。自定义格式为 `l等级w窗口对数c目标字节m缓存MiB`，最小块和最大块为目标的 1/4 和 4 倍。上行在每个场景只测一次，单包立即刷出。

## 复现边界与验收

每轮重新建连接，Netty 虚拟时钟和自适应控制器共享时间。首次逐字节校验解码内容、FIFO、计数和优先包立即完成，再预热一次，之后轮转配置顺序并取三轮中位数。重复轮校验线缆量、帧数和命中数不变。编码计时包含 Direct ByteBuf 输入拷贝、Netty 调用、合帧、缓存、压缩与帧回收。解码单独测量，包括输入拷贝和输出释放。计时不含读取数据、构造地形、zlib 参考或实际网络。小幅耗时差可能来自 JIT、GC 和后台负载，请同机反复测试。单元测试启用 PARANOID，常规测速关闭泄漏跟踪。

`hit_bytes_pct` 用命中字节除以缓存候选字节。尾块短于 256 B 时不会成为候选。`evictions` 等于 STORE 数减去结束时的在用槽数，计入被直接覆盖的槽位。`frames` 含重置帧，`packets` 不含控制信号。高命中率不一定减少 Wire，重复的简单几何本来也容易被 Zstd 压缩。

`.pwr.gz` 是 gzip 内的大端 PWR1 数据。头部为 4 字节魔数、int 时长毫秒、long 种子、int 事件数。每个事件写 int 相对毫秒、byte 类型（0 下行、1 上行、2 优先下行、3 重置）、Java `writeUTF` 类型名、int 字节数和对应不透明包。重置的长度为 0。重放前验证 [manifest.sha256](../run/replay/v1/manifest.sha256)。如将来获得授权的逐包明文记录，也可按同一格式输入。

本次测试不覆盖客户端协商、ViaVersion、真实子服切换或 Spark 的 MSPT/GC 实测。生产配置未改动。上线前用 `/netopt stats` 分别核对首次加载与折返玩家，并通过 Spark 检查主线程、事件循环和 GC。
