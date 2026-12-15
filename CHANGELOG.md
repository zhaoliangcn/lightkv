# Changelog

## [Unreleased]

### P0 修复：Raft 复制正确性 + 集群数据正确性

#### 修复
- **重启重复 apply（Raft）**：`commit_index_` / `last_applied_` 此前不持久化，重启后
  从 0 开始，而状态机是持久化的 DB —— `log_base_` 之后的日志会被重新 apply 一遍，
  `INCR` / `APPEND` / `LPUSH` / `ZADD` 重复执行、副本发散。新增 `raft_applied.dat`
  记录 apply 水位（在状态机回调返回之后、锁外按批落盘），加载时按日志/快照基线与
  `LastLogIndex()` 收敛。
- **PreVote 自死锁（Raft）**：`HandleElectionTimeout` 在持有 `mu_` 时调用
  `StartElection()`，后者自己又要加同一把非递归锁 —— 选举线程永久卡死并带锁阻塞整个
  引擎。`BecomeCandidate()` 仍持锁，`StartElection()` 移到锁外。
- **双 applier 并发/乱序（Raft）**：复制线程在 `ReplicateLog` 结尾 inline 调
  `ApplyCommitted()`，与 apply 线程同时驱动状态机；`last_applied_` 在回调之前推进且
  回调期间放锁，第二个 applier 会取走下一条，命令并发且乱序执行。复制线程现在只推进
  `commit_index_` 并唤醒 apply 线程。
- **快照完成路径槽位错位（Raft）**：`SendSnapshotToFollower` 按 `opts_.peers` 的下标
  写 `next_index_` / `match_index_`，而这两个数组按 `peer_slot_`（配置投票节点 id 序）
  索引 —— peers 非 id 升序时会写错别的节点的进度，配置变更新增的节点则永远不前进，
  leader 每 tick 重复发送同一份快照。两条完成路径均改为按 `peer_slot_` 查找。
- **TTL 旁路删除导致副本发散（集群）**：TTL 主动扫描与读路径惰性过期此前直接
  `db_->Delete`，各节点按自己时钟删 key。集群模式下读路径只隐藏过期 key、不再删库，
  apply 线程完全不读时钟（保证已提交命令在各节点结果一致）；leader 的主动扫描改为
  通过 Raft 提交内部命令 `EXPIREDEL key <扫描时读到的 TTL 值>`——条件删除，key 若在
  「判定过期」与「apply」之间被客户端重写则跳过（`SET` / `GETSET` / `MSET` 按 Redis
  语义清掉旧 TTL）。顺带修正主动扫描的前缀：原先传的 C 字符串在内嵌 NUL 处被截断，
  会匹配到并非 TTL 元数据的 key 并错位切片。
- **全量同步后 ZSet 内存索引未失效**：`LoadFullImage` 只 `Clear()` + `Put`，没有清
  `zset_index_hub_`，之后 `ZRANGE` / `ZSCAN` 会继续用旧索引回答已不存在的数据。
  Raft 快照安装路径（`RestoreStateImage` 绕过 Server）有同样的问题，新增
  `Server::InvalidateDerivedState()` 由适配器在安装成功后调用。

#### 已知限制（集群为实验性，勿用于生产）
- **没有分片**：单 Raft 组全量复制。`CLUSTER` 的 slot 映射、`MOVED` 重定向、
  `COUNTKEYSINSLOT` / `GETKEYSINSLOT` 未接线，无迁移与再平衡（2.0.0-rc 中的
  「集群分片 / MOVED 重定向支持」描述与实现不符，以本条为准）。
- **读不保证线性一致**：读直接走本地 DB，follower 与被隔离的旧 leader 可能返回陈旧
  数据。计划中的方案是「只读 leader」。

### 缺陷修复（F-34 ~ F-41）

按「文档声称实现、实际未实现」这一条主线审计引擎与服务端，逐项修复。完整
清单与每条的踩坑记录见 [docs/缺陷修复方案.md](docs/缺陷修复方案.md)。

#### 修复
- **slave 侧复制客户端（F-34）**：`REPLICAOF` 此前只会报「没有 slave 客户端」。
  现在 slave 会主动建连、完成握手、加载全量快照并持续接收增量命令，
  带 ACK、指数退避重连与断点续传。`REPLICAOF` 采用同步握手，连不上就返回
  `-ERR`，不再假装成功。
- **复制 offset 记账（F-35）**：`handle_psync` 先处理再注册，而处理函数靠遍历
  `slaves_` 写 offset —— 新连接此刻还不在表里，查找全部落空，随后被以 0 插入。
  master 会把 backlog 从 0 全量重放到刚加载完快照的副本上；SET 幂等所以看不出来，
  INCR 会被重复累加。
- **全量同步丢 TTL（F-36）**：过期时间以 `\x01_ttl_\x00<key>` 存在库里，而快照
  生成时有一行 `if (key[0] == '\x01') continue;` 把唯一的一份过期时间跳掉了。
  副本上从全量同步拿到的 key 从此永远不会过期。
- **副本只读白名单（F-37）**：`readonly_allowed` 是允许清单却被当成「哪些不许写」
  维护，`STRLEN` / `GETRANGE` / `BITCOUNT` 等纯读命令因未列入而在副本上返回
  `-READONLY` —— 同一个 key 上 `GET` 能读、`STRLEN` 不能。
- **MANIFEST 增量追加（F-38）**：此前每次 flush 都全量重写全部 SSTable 元数据，
  代价 O(总文件数)。改为首次快照 + 追加帧；帧式编码用长度前缀，因为 key 是任意
  字节，含逗号的 key 在旧的 `range: [a, b]` 格式里会把后续字段全部错位。
- **写入侧压缩背压（F-39）**：写入路径此前完全不看 L0，速率超过 compaction 时
  L0 只增不减。新增 slow down / stop 两级阈值。
- **Manifest 折返阈值随文件数伸缩（F-40）**：固定的 512 条记录阈值在文件多时会让
  折返被无限推迟——恰恰是快照最贵的时候最不容易折返。
- **背压等待收敛（F-41）**：限速改用挂钟节流而非每操作次数；等待轮数上限下调。

#### 重构
- **server.cpp 拆分（Phase 4 第一步）**：`Connection` / `ThreadPool` /
  `ReplMaster` / 协议 helpers 各自独立成文件，5545 → 4489 行。

#### 文档
- TODO 中 ZRANK / ZREVRANK「未实现」与「paranoid_checks 仅传参未校验」两条与
  实际不符，已更正；README 补充 MANIFEST 增量追加、背压阈值与复制客户端能力。

## [2.0.0-rc] - 2026-07-23

### Phase 3 — 分布式集群 + 迁移工具

#### 新增
- **Raft 共识引擎**：完整的 Raft 共识算法实现
  - Leader 选举（随机超时、多数派投票）
  - 日志复制（AppendEntries RPC + 快速回退优化）
  - 安全性保证（选举限制、日志匹配）
  - NoOp 日志提交（新 Leader 上任自动提交）
  - 持久化存储（Raft 状态写入文件）
- **Raft 网络层**：基于 TCP 的 Raft RPC 通信
  - AppendEntries RPC 序列化/反序列化
  - RequestVote RPC 序列化/反序列化
  - 节点间连接管理与自动重连
- **集群分片（Cluster Sharding）**
  - CRC16 哈希槽计算（兼容 Redis Cluster）
  - Hash tag 支持（{tag} 内 key 在同一 slot）
  - 16384 Slot 映射管理
  - CLUSTER 命令（KEYSLOT / NODES / SLOTS / INFO / COUNTKEYSINSLOT / GETKEYSINSLOT / MYID）
  - MOVED 重定向支持
  - ⚠️ 勘误：slot 路由与 MOVED 重定向**未接入命令处理路径**（`ShouldHandleKey` 没有调用方，
    `COUNTKEYSINSLOT` / `GETKEYSINSLOT` 为空实现），实际运行的是单 Raft 组全量复制。
    详见 [Unreleased] 的「已知限制」。
- **Redis → LightKV 迁移工具（lightkv_migrate）**
  - 全量迁移（SCAN/KEYS 遍历所有 key）
  - 按前缀迁移（--prefix 过滤）
  - 多数据类型支持（String/Hash/List/Set/ZSet）
  - Pipeline 批量写入优化
  - 进度回调与统计输出
  - 断点续传（去重机制）
- **集群启动参数**
  - `--cluster` 启用 Raft 集群模式
  - `--node-id` 节点 ID
  - `--raft-host` / `--raft-port` Raft 内部通信地址
  - `--raft-peers` 集群节点列表
- **生产环境部署文档**：涵盖架构、集群部署、配置优化、监控告警、容量规划、故障恢复、性能调优、Docker 部署

#### 优化
- Release 编译开启 -O3 -march=native 优化

#### 依赖
- 基于 Phase 1/2 已交付能力：大 Value 分离存储、原子批量提交、Watch 机制、Compaction 限速、RESP3 协议、嵌入式 C API、SDK 连接池

## [1.0.0] - 2024-12

### 新增
- **P0 阶段**：String / Hash / List / Set 核心命令完整实现
- **P1/P2 阶段**：Bitmap / HyperLogLog / Geo / ZSet 高级命令
- **ZRANK / ZREVRANK**：ZSet 排名查询命令
- **LSM-Tree 引擎**：MemTable（无锁跳表）、WAL、SSTable、Compaction
- **多线程 TCP 服务器**：基于 epoll/kqueue 的事件循环，支持多工作线程
- **Redis RESP 协议**：完整兼容，支持 redis-cli 直连
- **HTTP 监控**：实时查看服务器运行状态
- **认证机制**：AUTH 命令 + 密码验证
- **TTL 主动过期**：定时扫描过期键
- **主从复制**：支持 Master-Slave 模式
- **优雅信号处理**：SIGINT/SIGTERM 安全关闭
- **LZ4 压缩**：SSTable Block 级别压缩
- **Block Cache**：LRU 淘汰策略
- **Bloom Filter**：加速 SSTable 键查找
- **MANIFEST**：元数据管理与崩溃恢复
- **WAL**：预写日志，Crash-safe 持久化
- **Range Tombstone**：高效范围删除
- **四语言 SDK**：C++ / Go / Python / Node.js
- **完整测试套件**：P0/P1/P2 命令测试、压力测试、性能基准
- **JSON 配置**：支持从配置文件加载选项

### 优化
- 多线程并发写入，提升 3-5 倍 QPS
- 无锁跳表实现，降低锁竞争
- Block Cache + Bloom Filter 联合加速读路径
- SSTable 前缀压缩，减少存储空间
- Compaction 多路归并，保证有序性

### 修复
- WAL 日志解析边界检查，防止空指针解引用和内存越界
- 跨平台编译兼容性问题
- LZ4 库缺失时编译错误
- 压力测试中发现的并发竞态条件

## [0.9.0] - 2024-11

### 新增
- 基础 LSM-Tree 引擎框架
- 单线程 TCP 服务器
- 基础 String 操作

### 说明
- 此版本为早期原型，不推荐用于生产环境
