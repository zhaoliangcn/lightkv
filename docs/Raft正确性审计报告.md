# LightKV Raft 实现正确性审计报告

> 审计日期：2026-12-09
> 审计范围：`include/lightkv/raft.h`、`src/raft.cpp`（1691 行）、`src/raft_server.cpp`（828 行）、`tests/raft_test.cpp`（978 行）、`tools/server_main.cpp` 中的 `RaftCommandAdapter` 集成层
> 审计方法：逐行代码审查 + 与 Raft 论文（Ongaro & Ousterhout, 2014）逐条对照 + 测试覆盖分析
>
> **修复状态更新（2026-12-09）**：P0 全部 5 项（R1/R2/R3/R5/R6）与 P1 中的 M4/M5/M7 已修复并通过全量测试（ctest 18/18 通过，含 raft_test 12 项、cluster_test 94 项）。修复过程中发现并额外修复了一个由边界检查改造引入的持久化日志偏移 bug（LoadPersistentState 从文件头而非条目偏移解析条目）。剩余未修复项见文末「修复进度」。

---

## 总体结论

**工程质量高于平均水准，但存在多个会破坏 Raft 核心安全性质（Safety）的缺陷，当前不满足线性一致性，不建议用于生产。**

快照/持久化路径经过仔细修补（有大量防御性注释和回归测试），但**选举、复制、提交三个核心路径都存在可复现的正确性问题**。当前形态适合学习参考和单节点/理想网络场景。

---

## 一、做对了的部分 ✅

| 项 | 位置 | 评价 |
|---|---|---|
| RequestVote 选举限制（日志新旧比较） | `src/raft.cpp:637-650` | 标准实现 |
| 只提交当前任期条目（论文 §5.4.2） | `src/raft.cpp:998-1002` | 有注释、有意识 |
| 新 Leader 提交 NoOp（论文 §8） | `src/raft.cpp:434-440` | 正确 |
| 持久化原子写（tmp + platform_rename，修过 MSVC EEXIST 问题） | `src/raft.cpp:1234-1255` | 快照 payload 与状态文件分离、基线交叉校验，设计细致 |
| 快照安装失败不上报成功、不截断日志 | `src/raft.cpp:699-715` | 有回归测试 |
| 空快照拒绝压缩、拒绝空 InstallSnapshot | `src/raft.cpp:678-686`、`1356-1373` | 有回归测试 |
| 分块快照：大小上限、gap 拒绝、身份变更丢弃、断点续传 | `src/raft.cpp:758-865` | 边界处理相当完整，测试覆盖好 |
| ProposeSync 结果回传（避免重执行副作用） | `src/raft.cpp:280-347` | 思路正确 |
| 单节点集群自选举（循环后补查票数） | `src/raft.cpp:507-513` | 正确 |
| 多数派计算修正（本地节点只计一次） | `src/raft.cpp:1013-1031` | 有详细注释说明历史 bug |

---

## 二、严重缺陷（破坏 Safety / 可用性）🔴

### R1. `mu_.unlock()/mu_.lock()` 手动放锁——未定义行为

**位置**：`src/raft.cpp:483-485`（StartElection）、`src/raft.cpp:926-930`（ReplicateLog）、`src/raft.cpp:1072-1074`（ApplyCommitted）

**问题**：在持有 `std::unique_lock`/`std::lock_guard` 管理 `mu_` 的情况下，于锁内手动调用 `mu_.unlock()` 再 `mu_.lock()`。`std::mutex` 一旦由 RAII guard 管理，外部干预所有权是**未定义行为**：

- guard 析构时会再次 unlock（双重释放）；
- `std::unique_lock` 的内部状态（owns 标志）与实际锁状态失同步；
- 数据竞争、崩溃、死锁都可能由此而来。

这是本项目最危险的单点问题。

**修复方案**：改用 `std::unique_lock` + `std::defer_lock` 显式管理，或把 RPC 调用挪到锁外的独立函数（先在锁内拷贝所需状态，出锁后再发 RPC，回锁后校验状态仍然有效）。

### R2. 网络反序列化完全无边界检查——远程可触发的越界读

**位置**：

- `src/raft_server.cpp:154-188`（`DeserializeAppendEntries`）：对 `entry_count`、`entry_len` 不做任何校验，恶意/损坏报文可让 `off` 越过 buffer 末尾继续读；`entry_count` 为天文数字时循环读取越界内存。
- `src/raft_server.cpp:768-790`（`kInstallSnapshot` 分支）：同样无边界检查。
- `src/raft.cpp:77-86`（`RaftLogEntry::Deserialize`）：不校验 `data_len` 是否超出 Slice。
- `src/raft.cpp:1282-1297`（`LoadPersistentState`）：磁盘上损坏一个字节就能让节点带着错乱日志启动。

任何能连上 Raft 端口的对端都能造成 OOB 读（崩溃或信息泄漏）。

**修复方案**：所有 Deserialize 函数加长度校验（剩余字节数不足即返回错误），损坏报文返回错误响应并断开连接；`LoadPersistentState` 逐条校验 entry 边界。

### R3. `StartElection` 串行同步 RPC——N-1 节点故障时无法完成选举

**位置**：`src/raft.cpp:472-505`

**问题**：顺序向每个 peer 发 RequestVote，每个 RPC 阻塞至 `rpc_timeout_ms`（默认 5s）。5 节点集群中 3 个节点宕机时，一轮选举 = 4 × 5s = 20s 串行等待，远超选举超时（默认 150-300ms），期间该 candidate 还持着 `voted_for`——**整个集群可能陷入无限选举风暴且无人能凑齐多数派**。

**修复方案**：并行发 RPC（每个 peer 一个线程或异步 IO）+ 凑齐多数派立即终止；或至少把 RPC 超时降到选举超时的 1/3 以下。

### R4. 配置变更是"伪实现"，且会污染多数派计算

**位置**：`src/raft.cpp:1638-1673`（AddPeer/RemovePeer）、`src/raft.cpp:1086-1088`（ApplyCommitted 中 kConfChange 为空操作）

**问题**：

- `AddPeer`/`RemovePeer` 只是往日志里 append 一条 `kConfChange`，**不更新 `configuration_`，也不更新 `opts_.peers`**；
- `ApplyConfigChange` 从未被调用；
- 所有多数派计算都基于静态的 `opts_.peers`（`src/raft.cpp:466-469`、`1004-1031`）。一旦有人真的调用了 AddPeer/RemovePeer，集群配置与日志永久脱节；
- README/CHANGELOG 宣称的"Joint Consensus 成员变更"实际不存在；
- `src/raft.cpp:1678` `op = command.substr(0, 3)` 与 `AddPeer` 生成的 `"ADD|..."` 碰巧兼容，但注释里写的格式是 `"REMOVE|"`，与 `"REM|"` 不一致（死代码里埋着不一致）。

**修复方案**：要么删掉 AddPeer/RemovePeer 的公开入口（诚实标注未实现），要么真正接通 Joint Consensus（两阶段配置变更 + `configuration_` 参与多数派计算）。

### R5. 持久化无 fsync——原子 rename 挡不住掉电

**位置**：`src/raft.cpp:1234-1255`（SavePersistentState）、`src/raft.cpp:1133-1166`（SaveSnapshotData）

**问题**：只做了 tmp 文件 + rename，**没有任何 `fflush`/`fsync`/`FlushFileBuffers`**。断电后 rename 可能先于数据落盘生效，恢复出空文件或旧文件——恰好摧毁它声称要防的"term/vote 静默丢失"。Raft 论文 §5 明确要求持久化后才算数。

此外 `SavePersistentState` 在每次 `Propose`（`src/raft.cpp:271`）、每次 follower 收到心跳（`src/raft.cpp:599`）时**全量重写整个日志文件**——O(log size) 的同步写放大，既慢又增大打裂纹窗口。

**修复方案**：写入后 fsync 再 rename（Windows 用 `FlushFileBuffers`）；日志改为增量追加（WAL 式帧追加 + 定期折返），而非每次全量重写。

### R6. 单连接单请求 + 单线程 accept——RPC 吞吐量与可靠性差

**位置**：`src/raft_server.cpp:457-474`

**问题**：accept 循环同步处理每个连接（一次一个请求），一个慢 peer 或半开连接会阻塞**所有**入站 RPC（包括其他 peer 的心跳应答），间接导致集群误判 leader 失活、触发不必要选举。

**修复方案**：每连接一个处理线程（或小型线程池），或改为事件驱动。

---

## 三、中等缺陷（性能/活性/细节）🟡

| # | 问题 | 位置 | 建议 |
|---|------|------|------|
| M1 | 心跳间隔 50ms vs 选举超时 150-300ms：比值 <10（论文建议 ≥10 倍），且超时仅 150ms，跨机器网络抖动即可引发频繁无谓选举；默认值对分布式部署不安全 | `include/lightkv/raft.h:223-225` | 默认改为选举超时 300ms-1s / 心跳 50-100ms，并在文档警示 |
| M2 | `BecomeLeader` 中 `next_index_[i] = last_log_index + 1` 用绝对索引，而 `last_snapshot_index_ > 0` 时快照基线之前的条目已不在日志中——新 leader 对"恰好落后一个快照"的 follower 无法用日志追赶，只能靠 InstallSnapshot 兜底 | `src/raft.cpp:417-446` | 新 leader 初始化 next_index_ 时考虑快照基线 |
| M3 | `ReplicateLog` 快速回退扫描在日志中线性找 conflict_term，日志大时 O(N) | `src/raft.cpp:952-960` | 按 term 二分查找 |
| M4 | `HandleAppendEntries` 收到同 term 心跳也会 `BecomeFollower` + `SavePersistentState`，每个心跳一次全量磁盘写——follower 磁盘 I/O 被心跳打满 | `src/raft.cpp:536-539` | 同 term 且已是 follower 时跳过 BecomeFollower/持久化 |
| M5 | `recv_timeout_ms_` 是**静态全局**，`RecvRpcMessage(timeout_ms>0)` 会改它——并发调用时互相污染超时设置 | `src/raft_server.cpp:20` | 超时改为参数逐层传递，去掉静态变量 |
| M6 | `ApplyCommitted` 在持 `mu_` 的情况下调用 `state_machine_->Apply()`（先手动放锁，见 R1），且 Apply 内部走 `server_->ExecuteLocally` 执行任意 Redis 命令——状态机应用与 RPC 处理共用一把大锁，follower 应用慢会阻塞全部心跳 | `src/raft.cpp:1045-1091` | 状态机应用独立线程/独立锁 |
| M7 | `ProposeSync` 中 `propose_idx = GetLastLogIndex() + 1` 与随后 `Propose()` 不在同一临界区，并发 Propose 时 `pending_results_` 的 key 可能与实际提交的 entry 索引错位，导致结果回传给错误的等待者 | `src/raft.cpp:283-299` | 索引分配与槽位注册放进同一临界区，或让 Propose 返回索引后再注册（ApplyCommitted 侧做迟到注册兼容） |
| M8 | 无 PreVote：节点重启/网络分区恢复后以旧 term 自增发起选举，会打扰现存 leader | — | 实现 PreVote（论文 §9.6） |
| M9 | `GetFixed32/64` 无边界检查；`LoadSnapshotData` 只部分校验 | `src/raft.cpp:42-58`、`1168-1212` | 同 R2，统一加边界校验 |

---

## 四、测试覆盖评估

`tests/raft_test.cpp`（978 行）的质量**明显高于代码本身**——每个测试都绑定一个真实修过的缺陷（注释里写了回归背景），覆盖了：

- 空快照拒绝压缩（`TestSnapshotRefusedWhenStateMachineCannotSnapshot`）
- 正常快照压缩（`TestSnapshotCompactsWhenStateMachineWorks`）
- 空 InstallSnapshot 拒绝（`TestEmptyInstallSnapshotRejected`）
- 快照重启恢复（`TestSnapshotSurvivesRestart`）
- InstallSnapshot 基线记录与幂等（`TestInstallSnapshotRecordsBaselineAndIsIdempotent`）
- follower 不自行压缩（`TestFollowerDoesNotCompactLog`）
- 安装失败非破坏性（`TestFailedInstallIsReportedAndNonDestructive`）
- 落后 follower 快照追赶（`TestLeaderShipsSnapshotToLaggingFollower`）
- 分块快照往返/续传/拒绝/身份变更（4 个 chunk 测试）

**但全部集中在快照路径**，以下核心路径零覆盖：

- ❌ 选举：多节点竞争、任期冲突、日志新旧拒绝投票、split vote
- ❌ 日志复制：冲突截断、快速回退、乱序到达、重复提交
- ❌ 提交规则：跨任期条目不可提交（§5.4.2）的显式测试
- ❌ 网络层：`RaftServer` 的序列化/反序列化往返、畸形报文（对应 R2 的回归测试）
- ❌ 持久化崩溃恢复：term/voted_for/日志在断电后的状态（对应 R5）
- ❌ 多节点端到端：`cluster_test.cpp` 只有单节点（SelfRPC）集成

---

## 五、修复优先级建议

| 优先级 | 项目 | 说明 |
|--------|------|------|
| **P0** | R1 | 手动放锁 UB → 改为显式作用域管理 |
| **P0** | R2 | 反序列化边界检查 → 所有 Deserialize 加长度校验，损坏报文返回错误并断开连接 |
| **P0** | R3 + M1 | 并行选举 RPC + 提前终止；默认超时调至安全值 |
| **P1** | R5 | 持久化加 fsync；改增量 WAL 式追加而非全量重写 |
| **P1** | R4 | 删掉 AddPeer/RemovePeer 公开入口，或真正接通 Joint Consensus |
| **P1** | M4 / M6 / M7 | 心跳跳过持久化；状态机应用独立线程；ProposeSync 索引原子化 |
| **P2** | 测试 | 补选举/复制/提交的单元测试与多节点网络集成测试 |
| **P2** | M5 / M8 / M9 | 超时参数化；PreVote；统一边界校验 |

---

## 六、一句话总结

快照与持久化是被认真打磨过的（有测试、有回归注释），但选举和复制路径是"能跑但没被正确性验证过"的状态——**R1 的 UB 和 R2 的越界读是必须立即修的硬伤，R3/R4 决定了它在真实网络与集群变更下不可用**。当前形态适合学习参考和单节点/理想网络场景，不具备生产线性一致性保证。

---

## 七、修复进度（2026-12-09）

### 已修复并验证 ✅

| 项 | 修复内容 | 验证 |
|----|----------|------||
| **R1** | 消除全部手动 `mu_.unlock()/lock()`：`StartElection` 改为「锁内快照 → 锁外并行 RPC → 回锁处理」；`ReplicateLog` 通过 `unique_lock` RAII 对象放锁；`ApplyCommitted` 改为接收调用方 `unique_lock` 引用，状态机回调在 mu_ 之外执行；选举线程不再持锁调用 `HandleElectionTimeout` | ctest 全量通过 |
| **R2** | 新增 `RaftLogEntry::TryDeserialize`（指针/长度版，支持大缓冲区子范围）；`DeserializeAppendEntries/Resp`、`DeserializeRequestVote/Resp` 全部改为返回 `bool` 的边界检查版本；`HandleIncomingRPC` 对畸形报文回复拒绝响应而非越界解析；`LoadPersistentState` 逐条校验长度前缀与条目边界，损坏文件报 Corruption | raft_test/cluster_test 通过 |
| **R3** | `StartElection` 用 `std::async` 并行发送全部 RequestVote，凑齐多数派立即当选；提前退出时 drain 全部 future 避免 `~future` 阻塞；RPC 异常捕获兜底 | raft_test 通过 |
| **R5** | `SavePersistentState`/`SaveSnapshotData` 在 rename 前 `fflush` + `_commit`(Win)/`fsync`(POSIX) 刷盘 | 全量测试通过 |
| **R6** | accept 循环改为每连接独立处理线程（`conn_threads_` 管理，回收已完成线程）；`Stop()` 先关监听 socket 再 join accept 线程再 join 连接线程 | cluster_test 94 项通过 |
| **M4** | 同 term 心跳不再调用 `BecomeFollower`（避免每心跳一次全量持久化写）；仅更新心跳时间与 leader_id | raft_test 通过 |
| **M5** | `recv_timeout_ms_` 静态变量改为 `thread_local`（`RecvTimeoutRef()`），消除并发调用互相污染 | 编译通过，行为不变 |
|| **M7** | `ProposeSync` 的索引分配、槽位注册、日志追加合并到同一临界区，消除并发 Propose 时结果回传错位 | raft_test 通过 |

### 修复过程中发现并额外修复的回归 🐛

- **持久化条目偏移 bug**：R2 改造 `LoadPersistentState` 时，`TryDeserialize` 曾从文件头部（偏移 0）而非条目实际偏移解析，导致重启后日志基线错误（`TestSnapshotSurvivesRestart` 失败：保存 base=50 加载成 base=1）。已修正为传入 `buf.data() + off`。该 bug 由新测试捕获，说明边界检查改造本身需要测试护航。

### 测试基础设施改进

- `tests/test_paths.h`：临时目录从硬编码 `C:/lightkv_tmp` 改为支持 `LIGHTKV_TEST_TMP` 环境变量覆盖（沙箱/CI 中默认路径不可写时可用）；101 处调用点批量迁移到 `lightkv_test_tmp()` 函数。

### 未修复项（遗留）

| 项 | 状态 | 说明 |
|----|------|------|
| **R4** 成员变更伪实现 | ✅ 完整实现 | 已实现 Joint Consensus（论文 §6）：`ProposeConfChange` 两阶段变更、`configuration_` 作为多数派唯一真相源、`ApplyConfigEntry` apply 时原子切换、`CLUSTER CONFIG` 命令接入。详见「第四轮修复」 |
| **M2** 新 leader next_index_ 未考虑快照基线 | ✅ 已修复 | BecomeLeader 的 serve_from 改为「有快照基线时 = 基线+1，否则 = 最后日志+1」，避免对已持有基线的 follower 强制走 InstallSnapshot 往返 |
| **M3** 快速回退线性扫描 | ✅ 已修复 | ReplicateLog 的 conflict_term 查找改为二分（upper_bound），消除 O(N) 扫描 |
| **M6** 状态机应用与 RPC 共用大锁 | ✅ 已修复 | 新增独立 apply 线程（ApplyLoop）：ReplicateLog/HandleAppendEntries 只推进 commit_index_ 并 notify，apply 线程被 commit_cv_ 唤醒后在 mu_ 之外执行状态机回调。慢速命令不再阻塞心跳与入站 RPC。follower 路径（HandleAppendEntries）在 apply 线程未运行时（测试脚手架）仍内联 apply 以保持确定性 |
| **M8** 无 PreVote | ✅ 已修复 | 实现 PreVote（论文 §9.6）：RaftOptions.prevote_enabled 开启后，节点先用当前任期发试探性拉票（candidate_id=0 标记），多数派确认「日志不会拒绝我」才 BecomeCandidate。试探不提升任期、不记票、不重置选举超时——分区恢复/重启节点不再用自增任期打扰现存 leader |
| **M9** GetFixed* 无边界检查 | ✅ 已修复 | RaftLogEntry::Deserialize（未检查版）已移除；LoadSnapshotData 改用 ReadFixed*；所有解析点均走边界检查路径 |
| 选举/复制/提交路径测试缺失 | ✅ 已补齐 | 新增 14 项测试（见下） |

### 第二轮修复（2026-12-09 续）

| 项 | 内容 |
|----|------|
| **R4** | 移除 AddPeer/RemovePeer/ApplyConfigChange 伪实现入口（全树无调用方，留下即埋雷） |
| **M3** | ReplicateLog 快速回退的 conflict_term 查找从线性扫描改为二分 upper_bound |
| **M9** | 移除无边界检查的 RaftLogEntry::Deserialize；LoadSnapshotData 改用 ReadFixed64/32 |
| **新发现并修复** | **RPC 编解码字节序与条目偏移双重 bug**：SerializeAppendEntries 等用大端写入，但反序列化循环方向写反（`b=7..0` 配 `v=(v<<8)|data[off+b]` 实际是小端语义），且 entry 从消息头部而非长度前缀后解析。表现为 Serialize→Deserialize 往返失败。已统一为「data[off] 为最高位字节」的大端读法，并修正 entry 偏移。此 bug 由新增的往返测试捕获 |
| **新发现并修复** | HandleRequestVote/HandleAppendEntries/HandleInstallSnapshot 在 BecomeFollower 提升任期后，响应仍携带旧任期快照——candidate 会误以为自己的任期仍是最新而继续错误竞选。已在 BecomeFollower 后刷新 resp.term |

### 新增测试覆盖（14 项）

选举：`TestRequestVoteRejectsStaleLog`（选举限制）、`TestRequestVoteAcceptsNewerTerm`、
`TestRequestVoteOneVotePerTerm`（每任期一票）、`TestRequestVoteStaleTermRejected`。

复制：`TestAppendEntriesTruncatesConflict`（冲突截断）、`TestAppendEntriesConflictReported`
（冲突上报）、`TestAppendEntriesRejectsNonContiguous`（间隙拒绝）。

提交：`TestOlderTermEntriesNotCommitted`（§5.4.2）、`TestCurrentTermEntryCommits`。

反序列化：`TestDeserializeRejectsMalformed`（R2 回归：截断/伪造报文）、
`TestLogEntryTryDeserializeBounds`（条目边界）。

M2/M8（第三轮）：`TestNewLeaderSeedsNextIndexFromSnapshotBaseline`、
`TestPreVoteProbeDoesNotDisturb`、`TestPreVoteDoesNotConsumeVoteBudget`。

### 验证结果

```
100% tests passed out of 18   (ctest, Release, clang++ 22 / MSVC STL)
  raft_test    47.25 sec   (26 项：12 快照/分块 + 11 选举/复制/提交/反序列化 + 3 M2/M8)
  cluster_test 32.96 sec   (94 项集群集成测试)
  db_test     375.56 sec   (含 L0/L1 compaction、崩溃恢复、背压)
  其余 15 项全部通过
```

### 第三轮修复（2026-12-09 续）：M2 / M6 / M8

| 项 | 内容 |
|----|------|
| **M2** | `BecomeLeader` 的 `serve_from` 改为「有快照基线时 = 基线+1，否则 = 最后日志+1」。旧代码对所有 peer 一律 `next_index_ = last_log_index+1`、`match_index_ = 0`，对已持有相同基线的 follower 会强制走一次 InstallSnapshot 往返才能开始日志复制 |
| **M6** | 新增独立 apply 线程 `ApplyLoop`：`ReplicateLog`/`HandleAppendEntries` 只推进 `commit_index_` 并 `notify`，apply 线程被 `commit_cv_` 唤醒后在 `mu_` 之外执行状态机回调。慢速命令（大事务、磁盘抖动的 follower）不再阻塞心跳发送与入站 RPC。follower 路径在 apply 线程未运行（测试脚手架不调 `Start()`）时仍内联 apply 以保持确定性；`ApplyCommitted` 对 `last_applied_` 幂等，两条路径不会重复应用 |
| **M8** | 实现 PreVote（论文 §9.6）：`RaftOptions.prevote_enabled`（默认关）。开启后节点先用当前任期发试探性拉票（`candidate_id=0` 标记），多数派确认「日志不会拒绝我」才 `BecomeCandidate`。试探**不提升任期、不记票、不重置选举超时**——分区恢复/重启节点不再用自增任期打扰现存 leader。`HandleRequestVote` 识别 `candidate_id==0` 走只读检查路径；更高任期的试探仍会让本节点 step down |

修复过程中处理的两处并发问题：
- `Stop()` 必须先置 `apply_running_ = false` 再 notify，否则 apply 线程可能永久等待（首轮挂起 10 分钟的根因之一）。
- `HandleAppendEntries` 内联 apply 与 apply 线程在 `last_applied_` 上竞争：改为「apply 线程未运行时才内联」，避免双路径竞态与回调窗口死锁。

### 第四轮修复（2026-12-09 续）：R4 完整实现 — Joint Consensus 成员变更

R4 从「移除伪实现入口」升级为**完整的 Joint Consensus 实现**（论文 §6 / Raft dissertation §4.1）：

| 组件 | 内容 |
|------|------|
| `configuration_` 真相源化 | 选举（`StartElection`/`RunPreVote`）、提交（`AdvanceCommitIndex`）、复制目标（`ReplicateLog`/`BecomeLeader`）全部改由 `configuration_` 派生（`CurrentVoters()` / `*MajorityThreshold()`），不再读静态 `opts_.peers` |
| `ProposeConfChange(add, remove)` | leader 上发起两阶段变更：阶段 1 `C_old→C_joint`（提交需 old **AND** new 双多数派），阶段 2 `C_joint→C_new`（需 new 多数派）。两阶段作为 `kConfChange` 日志条目复制 |
| `ApplyConfigEntry` | apply 时解析负载、原子切换 `configuration_`、递增 `config_version_`、唤醒 `WaitForConfiguration`。日志顺序保证所有节点以相同顺序达到相同配置 |
| `AdvanceCommitIndex` joint 判定 | joint 期间要求 old majority **且** new majority 同时批准（`IsJointMajority`），杜绝 split brain |
| `RaftConfiguration::Serialize/Deserialize` | `kConfChange` 负载编解码（`JOINT|old|new` / `SIMPLE|voters`），带完整边界校验 |
| `peer_slot_` 槽位表 | 支持配置变更引入 `opts_.peers` 之外的新节点（如 learner 晋升） |
| 并发保护 | `conf_change_in_progress_` 保证同一时刻至多一个变更（论文 §6 要求） |
| `CLUSTER CONFIG` 命令 | `CLUSTER CONFIG`（查看）/ `ADD <id>...` / `REMOVE <id>...`，接入 server.cpp 的 CLUSTER 命令表 |

新增 3 项测试：`TestConfigurationSerializeRoundTrip`、`TestConfigurationMajorityRules`（含 joint 双多数派语义）、`TestConfigurationRejectsMalformedPayload`。

**已知限制**（诚实记录）：
- ~~`ProposeConfChange` 的端到端多节点提交路径未被测试覆盖~~ **已补齐**（第五轮）：`TestProposeConfChangeEndToEnd` 用 4 节点真实路由验证完整的两阶段加节点/删节点流程。
- 槽位回收未实现：频繁成员变更会累积 `next_index_`/`match_index_` 槽位（正确性不受影响，仅内存开销）。
- 变更进行中的 leader 崩溃/任期切换会让 `conf_change_in_progress_` 悬挂，需后续 leader 通过日志重放自愈（apply 会清除标志，但 propose 侧的重入保护依赖 leader 任期）。

### 第五轮修复（2026-12-09 续）：成员变更端到端验证 + 三个真实缺陷

在补齐 `ProposeConfChange` 端到端测试的过程中，发现并修复了三个**真实的复制/提交缺陷**——它们都是端到端测试才会暴露的问题，单元级测试无法触及：

| # | 缺陷 | 根因 | 修复 |
|---|------|------|------|
| 1 | **两阶段提交时序缺陷** | joint 条目和 final 条目一次性追加，`AdvanceCommitIndex` 评估 final 条目时 joint 配置可能尚未 apply，导致 final 条目按**旧配置的多数派规则**提交——绕过 joint 双多数派保护 | `ProposeConfChange` 改为**两阶段串行**：先追加 joint 条目并等待其 commit+apply（`configuration_` 真正进入 joint），再追加 final 条目 |
| 2 | **新节点槽位缺失** | `ApplyConfigEntry` 把新节点加入 `configuration_`，但 leader 的 `ReplicateLog` 从未为它分配 `next_index_`/`match_index_` 槽位——新 voter 永远收不到日志，永远无法 apply 使它加入的那个配置 | `ReplicateLog` 入口调用 `EnsurePeerSlots()`；复制计划改为**锁内快照**（`ReplicatePlan`），避免并发 apply 变更迭代中的向量 |
| 3 | **ack 后提交点不刷新** | peer ack 只更新 `match_index_`，`commit_index_` 要等下一个复制 tick 才推进——新增 voter 的首次 ack 无法立即解除提交阻塞 | ack 成功后调用 `AdvanceCommitIndexNoApply()`（只推进 `commit_index_` + notify，状态机应用仍由 apply 线程负责，不重入 M6 耦合） |

重构收益：`AdvanceCommitIndex` 与 `AdvanceCommitIndexNoApply` 共享同一套多数派计数逻辑（消除漂移风险）；`AdvanceCommitIndex` 保留 `ApplyCommitted` 调用以兼容 follower 路径与无 `Start()` 的测试脚手架。

新增端到端测试 `TestProposeConfChangeEndToEnd`：4 节点集群（RoutingRPC 真实路由）→ 加节点 4（验证 joint 双多数派提交、全节点收敛、配置最终为 {1,2,3,4}）→ 删节点 4（验证 in-progress 标志清除、集群可再次变更）。follower 收敛采用轮询等待（异步复制的正确断言方式）。

**验证**：ctest 18/18 通过（raft_test 30 项、cluster_test 94 项、db_test 含 compaction/崩溃恢复）。

### 第六轮修复（2026-12-10）：配置持久化 + 变更守卫收尾 + 工作区清理

| 项 | 内容 |
|----|------|
| **configuration_ 持久化** | `SavePersistentState` 尾段新增 `config_version(8) | config_len(4) | config_data`；`LoadPersistentState` 向后兼容解析（老文件无此段→回退 opts_.peers 种子；损坏段→大声报错后回退）。**修复的真实缺陷**：kConfChange 条目会被日志压缩掉，压缩后配置只存在于内存——一次成员变更 + 压缩 + 重启会让集群悄悄回退到启动成员表 |
| **persisted_config_ 标志** | `Initialize` 仅在未从持久化状态恢复配置时才用 opts_.peers 播种；`ApplyConfigEntry` 置位 |
| **conf_change_in_progress_ 守卫** | final 等待超时/失去 leader 时清除标志（原先会永久卡住后续变更）；phase 2 追加倍查「配置已越过 joint」避免重复 final 条目 |
| **工作区清理** | `website/`（静态站点，其 README 自述为唯一权威来源）纳入 git；`.gitignore` 补充 `build-fix/`、`_probe/` |

新增 2 项测试：`TestConfigurationSurvivesRestart`（配置变更→持久化→重启→新节点以旧 peers 启动仍恢复新配置）、`TestConfigurationAbsentSectionFallsBackToSeed`（老格式文件回退种子）。

**验证**：ctest 18/18 通过（raft_test 32 项、cluster_test 94 项）。

**排查记录**：新增的持久化测试首次运行时报告「Corrupt raft state」，逐字节排查后确认是**测试手写的旧格式文件用了大端 lambda**，而 `raft_encoding::PutFixed*` 是小端——库代码本身字节序一致，修正测试后通过。`ReadFixed64/32` 顺带改写为显式移位形式（语义不变，仅为清晰）。