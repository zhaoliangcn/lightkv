#pragma once

#include "slice.h"
#include "status.h"
#include "options.h"
#include <cstdint>
#include <string>
#include <vector>
#include <memory>
#include <atomic>
#include <mutex>
#include <condition_variable>
#include <thread>
#include <chrono>
#include <functional>
#include <random>
#include <set>
#include <map>
#include <unordered_map>
#include <unordered_set>

namespace lightkv {

// ─── Raft 角色 ───
enum class RaftRole : uint8_t {
    kFollower = 0,
    kCandidate = 1,
    kLeader = 2,
};

// ─── Raft 日志条目类型 ───
enum class RaftEntryType : uint8_t {
    kCommand = 0,       // 普通状态机命令 (Put/Delete/Batch)
    kConfChange = 1,    // 集群配置变更
    kNoOp = 2,          // 空日志（新 leader 提交用）
};

// ─── Raft 日志条目 ───
struct RaftLogEntry {
    uint64_t index = 0;      // 日志索引（从 1 开始）
    uint64_t term = 0;       // 该条目所在任期
    RaftEntryType type = RaftEntryType::kNoOp;
    std::string data;    // 序列化的命令或配置

    // 序列化/反序列化
    std::string Serialize() const;
    // Bounds-checked decode (audit R2). Returns false when `data` is too short
    // for the header or the declared data_len runs past `src_len` (defaults to
    // data.size()). The unchecked Deserialize() was removed: it turned one
    // corrupted length field into an out-of-bounds read.
    static bool TryDeserialize(const std::string& data, RaftLogEntry* out,
                               size_t src_len = std::string::npos);
    // Pointer/length overload for decoding a sub-range of a larger buffer
    // (wire messages) without copying it first.
    static bool TryDeserialize(const char* data, size_t data_len,
                               RaftLogEntry* out, size_t src_len);
};

// ─── 集群节点 ───
struct RaftPeer {
    uint64_t id = 0;
    std::string host;
    uint16_t port = 0;
    bool is_voter = true;       // true = voting member, false = non-voter/learner
};

// ─── Raft 持久状态（需落盘） ───
struct RaftPersistentState {
    uint64_t current_term = 0;
    uint64_t voted_for = 0;   // 0 = none
    std::vector<RaftLogEntry> log_entries;  // index 0 是 dummy entry (term=0)
};

// ─── AppendEntries RPC 请求 ───
// NOTE: every scalar field has a default initializer. These structs cross a
// network boundary and are default-constructed in several places; without
// defaults a plain `AppendEntriesRequest req;` leaves prev_log_index and
// friends indeterminate, which the consistency check then reads.
struct AppendEntriesRequest {
    uint64_t term = 0;
    uint64_t leader_id = 0;
    uint64_t prev_log_index = 0;
    uint64_t prev_log_term = 0;
    std::vector<RaftLogEntry> entries;
    uint64_t leader_commit = 0;
};

// ─── AppendEntries RPC 响应 ───
struct AppendEntriesResponse {
    uint64_t term = 0;
    bool success = false;
    // 快速回退优化：follower 返回冲突 term 的第一个 index
    uint64_t conflict_term = 0;
    uint64_t conflict_index = 0;
};

// ─── RequestVote RPC 请求 ───
struct RequestVoteRequest {
    uint64_t term = 0;
    uint64_t candidate_id = 0;
    uint64_t last_log_index = 0;
    uint64_t last_log_term = 0;
};

// ─── RequestVote RPC 响应 ───
struct RequestVoteResponse {
    uint64_t term = 0;
    bool vote_granted = false;
};

// ─── 安装快照 RPC（用于落后太多的 follower） ───
struct InstallSnapshotRequest {
    uint64_t term = 0;
    uint64_t leader_id = 0;
    uint64_t last_included_index = 0;
    uint64_t last_included_term = 0;
    std::string data;       // 快照数据（DB snapshot）
    bool done = false;
};

struct InstallSnapshotResponse {
    uint64_t term = 0;
    bool success = false;
};

// ─── 分块快照传输 ───
//
// The single-shot InstallSnapshot above buffers the whole snapshot in one
// message: the wire length is a uint32_t, and RaftServer::RecvRpcMessage
// resizes a std::string to the announced size. A snapshot larger than that is
// simply unsendable, and a follower that stops responding mid-message wedges the
// leader's replication thread.
//
// Chunking fixes both: the snapshot travels as a sequence of bounded messages,
// each individually acknowledged, with the follower staging bytes until the last
// one lands. A fresh RPC type is used rather than an extension of
// InstallSnapshotRequest, because a peer that does not understand it must fail
// loudly (no response -> leader times out) rather than silently truncate the
// payload and diverge.
struct InstallSnapshotChunkRequest {
    uint64_t term = 0;
    uint64_t leader_id = 0;
    uint64_t last_included_index = 0;
    uint64_t last_included_term = 0;
    // Byte offset of this chunk inside the full snapshot. The follower refuses
    // anything past the end of what it already holds rather than skipping ahead.
    uint64_t chunk_offset = 0;
    // Total size of the whole snapshot, carried on every chunk so the follower
    // can reject an oversized transfer on the first message.
    uint64_t total_size = 0;
    // True on the final chunk.
    bool is_last = false;
    std::string data;
};

struct InstallSnapshotChunkResponse {
    uint64_t term = 0;
    // How many bytes the follower now holds. The leader resumes from here, so a
    // follower that fell behind mid-transfer is handled without restarting.
    uint64_t accepted_len = 0;
    // True only once the whole snapshot has been staged AND installed.
    bool complete = false;
    // Set when the follower refused this chunk (too large, gap, wrong identity).
    bool rejected = false;
};

// ─── 集群配置（Joint Consensus 成员变更用） ───
//
// Joint Consensus（论文 §6 / Raft dissertation §4.1）：成员变更分两阶段。
//   阶段 1：C_old → C_joint（voters=C_old, new_voters=C_new）
//           提交需要 C_old 的多数派 AND C_new 的多数派同时同意。
//   阶段 2：C_joint → C_new（voters=C_new, new_voters 清空）
//           提交只需要 C_new 的多数派同意。
// 任何时刻至多一个配置变更在进行中；joint 期间两个配置的多数派都必须
// 批准，因此不会出现两个独立多数派（split brain）。
//
// `configuration_` 是多数派的唯一真相源：选举、提交、复制的目标集合全部
// 由它派生，而不是静态的 opts_.peers。
struct RaftConfiguration {
    std::set<uint64_t> voters;       // 当前配置投票节点
    std::set<uint64_t> new_voters;   // 新配置投票节点（joint 期间非空）

    bool IsJointConsensus() const { return !new_voters.empty(); }

    bool IsVoter(uint64_t node_id) const {
        return voters.count(node_id) > 0 ||
               (!new_voters.empty() && new_voters.count(node_id) > 0);
    }

    // 旧配置（joint 期间 = voters；否则 = voters）
    bool IsOldVoter(uint64_t node_id) const { return voters.count(node_id) > 0; }
    // 新配置（joint 期间 = new_voters；否则 = voters）
    bool IsNewVoter(uint64_t node_id) const {
        return new_voters.empty() ? voters.count(node_id) > 0
                                  : new_voters.count(node_id) > 0;
    }

    size_t GetVoterCount() const {
        if (new_voters.empty()) return voters.size();
        std::set<uint64_t> all = voters;
        all.insert(new_voters.begin(), new_voters.end());
        return all.size();
    }

    // 单一配置的多数派判定（非 joint 语义）。
    bool IsMajority(uint32_t votes) const {
        if (new_voters.empty()) return votes > voters.size() / 2;
        return votes > GetVoterCount() / 2;
    }

    // Joint Consensus 提交判定：需要 old majority AND new majority 同时满足。
    // 非 joint 配置退化为普通多数派。
    bool IsJointMajority(uint32_t old_votes, uint32_t new_votes) const {
        if (new_voters.empty()) return old_votes > voters.size() / 2;
        return old_votes > voters.size() / 2 &&
               new_votes > new_voters.size() / 2;
    }

    // 序列化（kConfChange 日志条目负载）：
    //   "JOINT|<old1,old2,...>|<new1,new2,...>"  或
    //   "SIMPLE|<v1,v2,...>"
    // 空段表示空集合。
    std::string Serialize() const;
    // 反序列化。返回 false 表示负载畸形。
    static bool Deserialize(const std::string& data, RaftConfiguration* out);
};

// ─── 回调接口：状态机应用和 RPC 发送 ───
class RaftStateMachine {
public:
    virtual ~RaftStateMachine() = default;
    // 应用一条已提交的日志到状态机（DB）。
    // `result`（可为空）用于把本次执行产生的响应回传给发起方：leader 上的
    // 客户端需要拿到「自己这条命令被应用后的结果」，而不是重新执行一遍
    // （重执行会重复产生副作用）。
    virtual void Apply(const std::string& command_data, std::string* result) = 0;
    // 生成当前状态快照
    virtual std::string TakeSnapshot() = 0;
    // 从快照恢复
    // Restore the state machine from a snapshot produced by TakeSnapshot().
    //
    // Returns a Status so a failed install can be reported back to the leader.
    // Returning void here is not merely a lost error message: the caller has
    // already truncated its log and advanced commit/last_applied by the time it
    // could notice, and an unconditional success would let the leader count a
    // node that never applied the snapshot toward the majority.
    virtual Status ApplySnapshot(const std::string& data) = 0;
};

class RaftRPC {
public:
    virtual ~RaftRPC() = default;
    virtual AppendEntriesResponse SendAppendEntries(uint64_t peer_id, const AppendEntriesRequest& req) = 0;
    virtual RequestVoteResponse SendRequestVote(uint64_t peer_id, const RequestVoteRequest& req) = 0;
    virtual InstallSnapshotResponse SendInstallSnapshot(uint64_t peer_id, const InstallSnapshotRequest& req) = 0;
    // Chunked snapshot transfer. Returns rejected=true (with accepted_len 0) when
    // the peer could not be reached or refused the chunk.
    virtual InstallSnapshotChunkResponse SendInstallSnapshotChunk(
        uint64_t peer_id, const InstallSnapshotChunkRequest& req) = 0;
};

// ─── 配置 ───
struct RaftOptions {
    uint64_t node_id = 0;            // 本节点 ID
    std::vector<RaftPeer> peers;     // 集群所有节点
    bool enable_raft = false;        // 非集群模式下关闭 Raft

    // Raft 超时（milliseconds）
    int election_timeout_min_ms = 150;
    int election_timeout_max_ms = 300;
    int heartbeat_interval_ms = 50;

    // PreVote（论文 §9.6，audit M8）：开启后节点在提升任期并发起正式
    // RequestVote 之前，先用当前任期做一轮试探性拉票，只有多数派确认
    // 「日志不会拒绝我」才真正参选。避免分区恢复/重启节点用自增任期
    // 打扰现存 leader。代价是每次选举多一个 RTT。默认关闭。
    bool prevote_enabled = false;

    // 日志
    size_t max_log_entries_per_append = 100;  // 每次 AppendEntries 最多发送条目数
    size_t max_log_size = 64 * 1024 * 1024;   // 日志总大小限制（64MB）

    // ─── 快照传输 ───
    // Size of one chunk message. A snapshot at or below this still goes out as a
    // single InstallSnapshot in one round trip.
    size_t snapshot_chunk_size = 256 * 1024;
    // How many bytes one SendSnapshotToFollower() call may push. The replication
    // thread calls it once per heartbeat, so this bounds how long the event loop
    // can be held up by a large snapshot rather than sending it in one go.
    size_t snapshot_send_budget = 1024 * 1024;
    // Refuse to stage a snapshot larger than this. Without a bound, one leader
    // can exhaust the follower's memory.
    uint64_t max_snapshot_size = 256ull * 1024 * 1024;
    // Per-RPC socket timeout in milliseconds.
    int rpc_timeout_ms = 5000;
};

// ─── Raft 共识引擎 ───
//
// 线程安全：所有公开方法可多线程调用
// 非阻塞：Apply/Propose 不会长时间阻塞
//
// 用法：
//   1. 创建 Raft 实例
//   2. 设置 state_machine 和 rpc 回调
//   3. 调用 Start() 开始运行
//   4. 调用 Propose() 提交命令
//   5. 调用 Stop() 停止
class Raft {
public:
    Raft(const RaftOptions& opts, RaftStateMachine* state_machine, RaftRPC* rpc);
    ~Raft();

    Raft(const Raft&) = delete;
    Raft& operator=(const Raft&) = delete;

    // ─── 生命周期 ───
    // 初始化 Raft 引擎，db_path 用于持久化存储路径
    Status Initialize(const std::string& db_path = "");
    void Start();   // 启动后台选举/心跳线程
    void Stop();

    // ─── 客户端接口 ───
    // 提交一条命令给 Raft 复制（仅 leader 接受）
    // 返回日志索引，-1 表示非 leader
    int64_t Propose(const std::string& data);

    // 同步提交：等待日志条目被提交并被状态机应用后返回
    // timeout_ms: 超时毫秒（0 表示默认 5000ms）
    // result: 可为 nullptr；非空时接收状态机执行该命令产生的响应
    bool ProposeSync(const std::string& data, int timeout_ms = 5000,
                     std::string* result = nullptr);

    // ─── 成员变更（Joint Consensus，论文 §6） ───
    //
    // 在 leader 上发起一次集群配置变更。变更通过 kConfChange 日志条目复制，
    // 在**每个节点 apply 该条目时**原子地切换 configuration_——因此所有节点
    // 的配置视图由日志顺序保证一致，不会出现部分节点用旧多数派、部分用新
    // 多数派的分裂状态。
    //
    // 两阶段流程（调用方无需感知，ProposeConfChange 内部完成）：
    //   1. 提交 C_old → C_joint 条目（需要 old majority + new majority）
    //   2. 提交 C_joint → C_new 条目（需要 new majority）
    // 本方法是异步的：返回时变更条目已提交到日志，但配置切换在 apply 时
    // 发生。用 WaitForConfiguration 等待变更落地。
    //
    // add_peers / remove_peers：要加入 / 移出的节点 ID。新配置 = (当前
    // voters - remove) ∪ add。返回 false 表示非 leader、参数非法、或已有
    // 变更在进行中（同一时刻至多一个变更）。
    bool ProposeConfChange(const std::vector<uint64_t>& add_peers,
                           const std::vector<uint64_t>& remove_peers,
                           int timeout_ms = 10000);

    // 等待配置变更落地（configuration_ 不再处于 joint 状态且等于期望值）。
    // 返回 false 表示超时。node_id 参数用于校验本节点是否仍在新配置中。
    bool WaitForConfiguration(int timeout_ms = 10000);

    // 当前配置（只读快照）
    RaftConfiguration GetConfiguration() const;
    // 当前配置的多数派判定（votes 是否超过半数）
    bool IsMajority(int count) const;

    // 设置 RPC 回调（必须在 Start() 之前调用）
    void SetRPC(RaftRPC* rpc) {
        std::lock_guard<std::mutex> lock(mu_);
        rpc_ = rpc;
    }

    // 当前角色
    RaftRole GetRole() const;
    uint64_t GetLeaderId() const;
    uint64_t GetCurrentTerm() const;
    // 获取 Leader 地址（格式 "host:raft_port"）
    std::string GetLeaderAddr() const;

    // ─── RPC 处理（由 RaftServer 调用） ───
    AppendEntriesResponse HandleAppendEntries(const AppendEntriesRequest& req);
    RequestVoteResponse HandleRequestVote(const RequestVoteRequest& req);
    InstallSnapshotResponse HandleInstallSnapshot(const InstallSnapshotRequest& req);
    // Chunked counterpart: stage bytes until the last chunk arrives, then apply
    // once. Safe to call with the same chunks more than once -- the follower
    // reports how much it holds so the leader can resume.
    InstallSnapshotChunkResponse HandleInstallSnapshotChunk(
        const InstallSnapshotChunkRequest& req);

    // ─── 快照 ───
    // Take a snapshot of the state machine and compact the log up to it.
    // Returns false (leaving the log untouched) if the state machine cannot
    // produce a real snapshot — compacting in that case would destroy the only
    // copy of the committed entries.
    bool TriggerSnapshot();
    // Periodic check that may call TriggerSnapshot(). Leader-only: followers
    // never initiate compaction, they inherit the leader's baseline via
    // InstallSnapshot. Public so operators and tests can force the check.
    void CheckAndCompactLog();
    std::string GetSnapshotData() const;
    uint64_t GetLastSnapshotIndex() const { return last_snapshot_index_; }
    uint64_t GetLastSnapshotTerm() const { return last_snapshot_term_; }

    // ─── 持久化 ───
    Status SavePersistentState();
    Status LoadPersistentState(const std::string& db_path);

    // ─── 统计 ───
    struct Stats {
        uint64_t current_term = 0;
        uint64_t commit_index = 0;
        uint64_t last_applied = 0;
        uint64_t log_count = 0;
        RaftRole role = RaftRole::kFollower;
        uint64_t leader_id = 0;
    };
    Stats GetStats() const;

private:
    // ─── 内部逻辑 ───
    void BecomeFollower(uint64_t term);
    void BecomeCandidate();
    void BecomeLeader();

    // 选举
    void StartElection();
    void HandleElectionTimeout();
    // PreVote 试探阶段（论文 §9.6）：用当前任期发一轮 RequestVote，但收到
    // 多数派「会投票」的答复后 NOT 提升任期、NOT 成为 candidate——只是确认
    // 「如果我现在参选能赢」。返回 true 表示可以放心进入正式选举。
    // 必须在 mu_ 之外调用（与 StartElection 相同的锁纪律）。
    bool RunPreVote();

    // 心跳 / 日志复制
    void SendHeartbeat();
    void ReplicateLog(bool is_heartbeat);

    // 提交
    // 只推进 commit_index_、不触发状态机应用（供 ReplicateLog 在收到 ack 后
    // 即时刷新提交点使用；应用由 apply 线程完成，避免在复制线程上重入
    // ApplyCommitted）。必须在持有 mu_ 时调用。
    void AdvanceCommitIndexNoApply();

    // 应用已提交日志到状态机。
    // `lock` 是调用方持有的 mu_（unique_lock）：状态机回调在 mu_ 之外执行
    // （慢 apply 不能阻塞心跳），函数会在回调前 unlock、回调后 lock。
    // 传 nullptr 表示调用方未持锁，函数自行加锁。
    void ApplyCommitted(std::unique_lock<std::mutex>* lock = nullptr);

    // 独立 apply 线程主体（audit M6）：等待 commit_cv_ 唤醒，把已提交日志
    // 应用到状态机。由 Start() 启动、Stop() 唤醒并 join。
    void ApplyLoop();

    // 日志管理
    uint64_t GetLastLogIndex() const;
    uint64_t GetLastLogTerm() const;
    RaftLogEntry GetLogEntry(uint64_t index) const;
    uint64_t GetTermForIndex(uint64_t index) const;
    // Entries that are still servable. Entries below the log's base are gone for
    // good (they live only inside the snapshot), so this is just log_.size().
    size_t LiveLogSize() const;

    // log_ stores log_[i] == the entry with ABSOLUTE Raft index log_base_ + i.
    // Compaction and InstallSnapshot drop the entries below the base instead of
    // shifting every later entry down one position, which is what makes
    // log_[absolute_index] lookups keep working after a compaction.
    static constexpr size_t kNoPos = static_cast<size_t>(-1);
    size_t LogPos(uint64_t absolute_index) const {
        if (absolute_index < log_base_) return kNoPos;
        const uint64_t pos = absolute_index - log_base_;
        if (pos >= log_.size()) return kNoPos;
        return static_cast<size_t>(pos);
    }
    uint64_t LastLogIndex() const { return log_base_ + log_.size() - 1; }
    // 压缩日志：删除快照之前的条目（仅在快照成功生成后调用）
    void CompactLog(uint64_t snap_index);

    // ─── 成员变更（内部） ───
    // 多数派计算的唯一真相源是 configuration_（由 Initialize 从 opts_.peers
    // 填充，成员变更时由 apply 原子切换）。下列辅助函数从 configuration_
    // 派生投票者集合与多数派阈值，供选举/提交/复制使用。
    //
    // 收集当前配置下的全部投票者 ID（joint 期间 = voters ∪ new_voters）。
    std::vector<uint64_t> CurrentVoters() const;
    // 当前配置的多数派阈值（joint 期间返回 0，表示需要 joint 判定）。
    uint64_t CurrentMajorityThreshold() const;
    // joint 期间的 old/new 多数派阈值。
    uint64_t OldMajorityThreshold() const;
    uint64_t NewMajorityThreshold() const;
    // 应用一条已提交的 kConfChange 条目（apply 时调用，持 mu_）。
    void ApplyConfigEntry(const RaftLogEntry& entry);
    // 为配置中的每个投票者分配 next_index_/match_index_ 槽位（配置变更
    // 后调用，持 mu_）。新增节点追加槽位，移除节点保留槽位但不再参与
    // 多数派/复制（槽位回收留待后续优化）。
    void EnsurePeerSlots();

    // ─── 快照管理 (Phase C) ───
    // 向落后节点发送快照（由 Leader 调用）。
    //
    // Pushes at most opts_.snapshot_send_budget bytes per call so a large
    // snapshot cannot monopolise the replication thread; progress is remembered
    // per peer and resumed where it left off.
    void SendSnapshotToFollower(uint64_t follower_id);

    // Per-peer snapshot transfer progress.
    struct SnapshotSendState {
        uint64_t last_included_index = 0;
        uint64_t last_included_term = 0;
        uint64_t total_size = 0;
        uint64_t sent = 0;
    };
    std::unordered_map<uint64_t, SnapshotSendState> snapshot_sends_;

    // Follower-side staging area for an in-progress chunked snapshot.
    struct SnapshotStaging {
        bool active = false;
        uint64_t term = 0;
        uint64_t leader_id = 0;
        uint64_t last_included_index = 0;
        uint64_t last_included_term = 0;
        uint64_t expected_size = 0;
        std::string buffer;
    };
    SnapshotStaging snapshot_staging_;
    mutable std::mutex snapshot_staging_mu_;

    // Shared tail of both install paths: record the baseline, truncate the log,
    // persist. Called once the full snapshot is in hand.
    void CommitInstalledSnapshot(uint64_t cut_index, uint64_t cut_term,
                                 const std::string& data);

    // ─── 持久化路径
    std::string RaftStatePath() const;
    std::string RaftSnapshotPath() const;
    // Snapshot payload lives in its own file so the state file stays small and
    // a stale payload can never be paired with a fresh baseline: the payload
    // carries its own last_included_index/term.
    Status SaveSnapshotData();
    void LoadSnapshotData();

    // Apply watermark (last_applied_ / commit_index_). The paper keeps both
    // volatile, which is only safe when the state machine is rebuilt from the
    // log on every restart. This engine applies into a PERSISTENT state machine
    // (the DB), so without a durable watermark a restart replays every entry
    // above log_base_ onto state that already contains it — INCR / APPEND /
    // LPUSH / ZADD run twice and replicas diverge. It lives in its own small
    // file: routing it through raft_state.dat would turn every apply into a
    // full log rewrite.
    std::string RaftAppliedPath() const;
    Status SaveAppliedState(uint64_t last_applied, uint64_t commit_index);
    void LoadAppliedState();

    // ─── 配置 ───
    RaftOptions opts_;
    std::string db_path_;  // 持久化路径前缀

    // ─── 持久化状态（持 mu_ 访问） ───
    uint64_t current_term_{0};
    uint64_t voted_for_{0};
    std::vector<RaftLogEntry> log_;
    // Absolute Raft index held by log_[0]. log_ always has at least one entry.
    uint64_t log_base_{0};

    // ─── 易失状态 ───
    uint64_t commit_index_{0};
    uint64_t last_applied_{0};

    // Leader 易失状态（仅 leader 使用）
    std::vector<uint64_t> next_index_;
    std::vector<uint64_t> match_index_;

    // ─── 运行时状态 ───
    RaftRole role_{RaftRole::kFollower};
    uint64_t leader_id_{0};
    std::atomic<bool> running_{false};
    // Set by Initialize(). A Raft constructed but never initialized (e.g. a
    // test scaffold) would otherwise persist to "./raft_state.dat" from the
    // current working directory on destruction -- polluting the repo root.
    bool initialized_{false};

    // ─── PreVote（论文 §9.6，audit M8） ───
    // true 时，节点在真正提升任期并发起 RequestVote 之前，先用 term=当前任期
    // 发一轮「试探性拉票」：只有收到多数派「日志不会拒绝我」的答复，才进入
    // BecomeCandidate。这避免了网络分区恢复/重启的节点用不断自增的任期打扰
    // 现存 leader（旧行为：每次自增任期都让全集群重新选举一轮）。
    // 默认关闭以保持既有行为；开启后选举多一个 RTT 的延迟。
    bool prevote_enabled_ = false;

    // ─── 独立 apply 线程（audit M6） ───
    // 已提交日志的状态机应用从心跳/复制线程剥离到专用线程：ReplicateLog /
    // HandleAppendEntries 只推进 commit_index_ 并 notify，apply 线程被
    // commit_cv_ 唤醒后在 mu_ 之外执行状态机回调。慢速命令（大事务、磁盘
    // 抖动的 follower）不再阻塞心跳发送与入站 RPC 处理。
    std::thread apply_thread_;
    std::atomic<bool> apply_running_{false};
    // apply 线程正在执行的条目数（>0 时 Stop() 需等待其完成，避免状态机
    // 在析构后仍被回调）。
    std::atomic<int> apply_inflight_{0};

    // 选举超时
    std::chrono::steady_clock::time_point last_heartbeat_;
    int election_timeout_ms_;

    // 回调
    RaftStateMachine* state_machine_;
    RaftRPC* rpc_;

    // 后台线程
    std::thread election_thread_;
    std::thread replication_thread_;
    mutable std::mutex mu_;

    // 同步提交等待：commit_index_ 由 mu_ 保护，commit_cv_ 也在持有 mu_ 时
    // notify，因此等待方必须使用 mu_（不存在单独的提交互斥量）。
    std::condition_variable commit_cv_;

    // 待取回的 apply 结果：key = 日志索引。
    // leader 上的客户端线程在 ProposeSync 中等待提交，应用线程在
    // ApplyCommitted 中写入，槽位用 shared_ptr 让等待方安全持有。
    struct PendingResult {
        std::mutex mu;
        bool done = false;
        std::string value;
    };
    std::unordered_map<uint64_t, std::shared_ptr<PendingResult>> pending_results_;

    // 随机数生成器
    std::mt19937 rng_;

    // ─── 快照状态 (Phase C) ───
    uint64_t last_snapshot_index_{0};
    uint64_t last_snapshot_term_{0};
    mutable std::mutex snapshot_mutex_;
    std::string snapshot_data_;
    uint64_t snapshot_threshold_ = 10000;  // 日志条目数超过此值触发自动快照

    // ─── 成员变更 (Phase D / Joint Consensus) ───
    // 当前集群配置。多数派计算的唯一真相源：选举/提交/复制的目标集合全部
    // 由它派生（CurrentVoters / *MajorityThreshold），而不是静态 opts_.peers。
    // Initialize 时从 opts_.peers 填充；成员变更时由 apply 原子切换。
    RaftConfiguration configuration_;
    // configuration_ 是否已从持久化状态恢复。true 时 Initialize 不得再用
    // opts_.peers 覆盖它——否则一次成员变更 + 日志压缩 + 重启会让集群悄悄
    // 回退到启动时的成员表（kConfChange 条目已被压缩掉，无从重新推导）。
    bool persisted_config_ = false;
    // 节点 ID → next_index_/match_index_ 槽位。配置变更可能引入 opts_.peers
    // 之外的新节点（learner 晋升），槽位按需追加；索引即槽位。
    std::unordered_map<uint64_t, size_t> peer_slot_;
    // 成员变更进行中标志（同一时刻至多一个变更，论文 §6 要求）。
    bool conf_change_in_progress_ = false;
    // WaitForConfiguration 用：配置版本号，每次 apply kConfChange 递增。
    uint64_t config_version_ = 0;
};

// ─── 序列化辅助 ───
namespace raft_encoding {
    void PutFixed32(std::string* dst, uint32_t v);
    void PutFixed64(std::string* dst, uint64_t v);
    uint32_t GetFixed32(const Slice& src, size_t* offset);
    uint64_t GetFixed64(const Slice& src, size_t* offset);
}

} // namespace lightkv
