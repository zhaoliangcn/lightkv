#include "lightkv/raft.h"
#include "lightkv/platform.h"
#include <sstream>
#include <algorithm>
#include <cstring>
#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <chrono>
#include <cstdio>
#include <future>

// ─── Raft 调试日志宏 ───
#define RAFT_LOG(fmt, ...)  fprintf(stderr, "[Raft] " fmt "\n", ##__VA_ARGS__)
#define RAFT_WARN(fmt, ...) fprintf(stderr, "[Raft WARN] " fmt "\n", ##__VA_ARGS__)
#ifdef NDEBUG
#define RAFT_DEBUG(fmt, ...) ((void)0)
#else
#define RAFT_DEBUG(fmt, ...) fprintf(stderr, "[Raft DEBUG] " fmt "\n", ##__VA_ARGS__)
#endif

namespace lightkv {

// ═══════════════════════════════════════════════════
// 序列化辅助
// ═══════════════════════════════════════════════════

namespace raft_encoding {

void PutFixed32(std::string* dst, uint32_t v) {
    dst->push_back(static_cast<char>(v & 0xff));
    dst->push_back(static_cast<char>((v >> 8) & 0xff));
    dst->push_back(static_cast<char>((v >> 16) & 0xff));
    dst->push_back(static_cast<char>((v >> 24) & 0xff));
}

void PutFixed64(std::string* dst, uint64_t v) {
    for (int i = 0; i < 8; ++i) {
        dst->push_back(static_cast<char>(v & 0xff));
        v >>= 8;
    }
}

uint32_t GetFixed32(const Slice& src, size_t* offset) {
    uint32_t v = 0;
    for (int i = 3; i >= 0; --i) {
        v = (v << 8) | static_cast<uint8_t>(src.data()[(*offset) + i]);
    }
    *offset += 4;
    return v;
}

uint64_t GetFixed64(const Slice& src, size_t* offset) {
    uint64_t v = 0;
    for (int i = 7; i >= 0; --i) {
        v = (v << 8) | static_cast<uint8_t>(src.data()[(*offset) + i]);
    }
    *offset += 8;
    return v;
}

} // namespace raft_encoding

namespace {

// Bounds-checked readers for wire/persisted bytes. The raw GetFixed* helpers
// in raft_encoding index src.data() without any validation, which turns one
// corrupted length field into an out-of-bounds read (audit R2). Every decoder
// in this file goes through these instead.
//
// BYTE ORDER: PutFixed32/PutFixed64 write LITTLE-endian (low byte first), and
// these readers match: src[off] is the LEAST significant byte. (The explicit
// shift form below is semantically identical to the previous i=n-1..0 loop,
// which also landed src[off+0] in the low position — rewritten only for
// clarity after a byte-order scare during the config-persistence work.)
bool ReadFixed64(const char* src, size_t src_len, size_t off, uint64_t* out) {
    if (off + 8 > src_len) return false;
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) {
        v |= static_cast<uint64_t>(static_cast<uint8_t>(src[off + i])) << (i * 8);
    }
    *out = v;
    return true;
}

bool ReadFixed32(const char* src, size_t src_len, size_t off, uint32_t* out) {
    if (off + 4 > src_len) return false;
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i) {
        v |= static_cast<uint32_t>(static_cast<uint8_t>(src[off + i])) << (i * 8);
    }
    *out = v;
    return true;
}

}  // namespace

// ═══════════════════════════════════════════════════
// RaftLogEntry 序列化
// ═══════════════════════════════════════════════════

std::string RaftLogEntry::Serialize() const {
    std::string buf;
    // format: index(8) | term(8) | type(1) | data_len(4) | data
    raft_encoding::PutFixed64(&buf, index);
    raft_encoding::PutFixed64(&buf, term);
    buf.push_back(static_cast<uint8_t>(type));
    raft_encoding::PutFixed32(&buf, static_cast<uint32_t>(data.size()));
    buf.append(data);
    return buf;
}

// Decodes a serialized entry. Returns false when `data` is too short for the
// header or the declared data_len runs past `src_len` (defaults to
// data.size()). Wire and persistence decoders must use this: the unchecked
// Deserialize() turns one corrupted length field into an OOB read (audit R2).
bool RaftLogEntry::TryDeserialize(const std::string& data, RaftLogEntry* out,
                                  size_t src_len) {
    if (src_len == std::string::npos) src_len = data.size();
    return TryDeserialize(data.data(), data.size(), out, src_len);
}

bool RaftLogEntry::TryDeserialize(const char* data, size_t data_len,
                                  RaftLogEntry* out, size_t src_len) {
    if (!out) return false;
    if (src_len > data_len) return false;
    uint64_t index = 0, term = 0;
    size_t off = 0;
    if (!ReadFixed64(data, data_len, off, &index)) return false;
    off += 8;
    if (!ReadFixed64(data, data_len, off, &term)) return false;
    off += 8;
    if (off + 1 > src_len) return false;
    uint8_t type = static_cast<uint8_t>(data[off]);
    off += 1;
    uint32_t data_len_field = 0;
    if (!ReadFixed32(data, data_len, off, &data_len_field)) return false;
    off += 4;
    if (data_len_field > src_len - off) return false;
    out->index = index;
    out->term = term;
    out->type = static_cast<RaftEntryType>(type);
    out->data.assign(data + off, data_len_field);
    return true;
}

// The unchecked Deserialize() was removed (audit R4/M9): it indexed the slice
// without any validation, and every caller now goes through TryDeserialize().

// ═══════════════════════════════════════════════════
// RaftConfiguration 序列化（kConfChange 日志条目负载）
// ═══════════════════════════════════════════════════

// Format: "JOINT|<old1,old2,...>|<new1,new2,...>" or "SIMPLE|<v1,v2,...>".
// Empty set = empty segment. IDs are decimal, comma-separated.
std::string RaftConfiguration::Serialize() const {
    auto join = [](const std::set<uint64_t>& s) {
        std::string out;
        bool first = true;
        for (uint64_t id : s) {
            if (!first) out += ',';
            out += std::to_string(id);
            first = false;
        }
        return out;
    };
    if (IsJointConsensus()) {
        return "JOINT|" + join(voters) + "|" + join(new_voters);
    }
    return "SIMPLE|" + join(voters);
}

bool RaftConfiguration::Deserialize(const std::string& data,
                                    RaftConfiguration* out) {
    if (!out) return false;
    auto parse_set = [](const std::string& s, std::set<uint64_t>* dst) -> bool {
        dst->clear();
        if (s.empty()) return true;
        size_t pos = 0;
        while (pos <= s.size()) {
            size_t comma = s.find(',', pos);
            std::string token = (comma == std::string::npos)
                                    ? s.substr(pos)
                                    : s.substr(pos, comma - pos);
            if (token.empty()) return false;  // empty element / trailing comma
            char* end = nullptr;
            errno = 0;
            unsigned long long v = std::strtoull(token.c_str(), &end, 10);
            if (end != token.c_str() + token.size() || *end != '\0' || errno != 0) {
                return false;
            }
            dst->insert(static_cast<uint64_t>(v));
            if (comma == std::string::npos) break;
            pos = comma + 1;
        }
        return true;
    };

    size_t bar1 = data.find('|');
    if (bar1 == std::string::npos) return false;
    std::string kind = data.substr(0, bar1);
    std::string rest = data.substr(bar1 + 1);

    out->voters.clear();
    out->new_voters.clear();

    if (kind == "SIMPLE") {
        return parse_set(rest, &out->voters);
    }
    if (kind == "JOINT") {
        size_t bar2 = rest.find('|');
        if (bar2 == std::string::npos) return false;
        if (!parse_set(rest.substr(0, bar2), &out->voters)) return false;
        if (!parse_set(rest.substr(bar2 + 1), &out->new_voters)) return false;
        return !out->voters.empty();  // a joint config must keep the old voters
    }
    return false;
}

// ═══════════════════════════════════════════════════
// Raft 构造函数
// ═══════════════════════════════════════════════════

Raft::Raft(const RaftOptions& opts, RaftStateMachine* state_machine, RaftRPC* rpc)
    : opts_(opts),
      state_machine_(state_machine),
      rpc_(rpc),
      rng_(std::random_device{}()) {

    // 初始化 leader 易失状态（分配好大小）
    next_index_.resize(opts_.peers.size(), 1);
    match_index_.resize(opts_.peers.size(), 0);

    // 日志初始包含一条 term=0 的 dummy entry（index=0）
    RaftLogEntry dummy;
    dummy.index = 0;
    dummy.term = 0;
    dummy.type = RaftEntryType::kNoOp;
    log_.push_back(dummy);
}

Raft::~Raft() {
    Stop();
}

// ═══════════════════════════════════════════════════
// 初始化 & 生命周期
// ═══════════════════════════════════════════════════

Status Raft::Initialize(const std::string& db_path) {
    if (!opts_.enable_raft) {
        return Status::OK();
    }
    if (opts_.peers.empty()) {
        return Status::InvalidArgument("Raft peers list is empty");
    }
    if (opts_.node_id == 0) {
        return Status::InvalidArgument("Raft node_id must be non-zero");
    }

    // The state and snapshot files live next to the DB, but Raft must not assume
    // the directory already exists: if it does not, fopen() on the temp file
    // fails and every save is silently discarded.
    std::error_code ec;
    std::filesystem::create_directories(db_path, ec);
    if (ec && !std::filesystem::is_directory(db_path)) {
        return Status::IOError("cannot create raft directory: " + db_path);
    }

    // 尝试从持久化状态恢复
    db_path_ = db_path;
    Status loaded = LoadPersistentState(db_path);
    if (!loaded.ok()) return loaded;

    // 设置随机选举超时
    std::uniform_int_distribution<int> dist(
        opts_.election_timeout_min_ms,
        opts_.election_timeout_max_ms);
    election_timeout_ms_ = dist(rng_);
    last_heartbeat_ = std::chrono::steady_clock::now();

    // 验证本节点存在于 peers 中
    bool found_self = false;
    for (const auto& peer : opts_.peers) {
        if (peer.id == opts_.node_id) {
            found_self = true;
            break;
        }
    }
    if (!found_self) {
        return Status::InvalidArgument("Raft node_id not found in peers list");
    }

    // Seed the configuration. If LoadPersistentState() already restored a
    // configuration from raft_state.dat (written by a previous run that had
    // gone through a membership change), that restored value wins: the log may
    // since have been compacted past the kConfChange entries that produced it,
    // so there is nothing left to re-derive it from, and re-seeding from the
    // static opts_.peers would silently revert the cluster to its startup
    // membership (audit R4 follow-up). Only a first start — or a state file
    // written before configurations were persisted — falls through to the
    // opts_.peers seed below.
    if (!persisted_config_) {
        for (const auto& peer : opts_.peers) {
            if (peer.is_voter) {
                configuration_.voters.insert(peer.id);
            }
        }
    }
    // Assign a next_index_/match_index_ slot to every voter. peer_slot_ maps
    // node id -> slot so a config change can add nodes that were never in
    // opts_.peers (e.g. a promoted learner).
    peer_slot_.clear();
    next_index_.clear();
    match_index_.clear();
    for (uint64_t id : CurrentVoters()) {
        peer_slot_[id] = next_index_.size();
        next_index_.push_back(1);
        match_index_.push_back(0);
    }

    initialized_ = true;
    return Status::OK();
}

void Raft::Start() {
    if (!opts_.enable_raft || running_.exchange(true)) {
        return;
    }

    // 选举超时检测线程
    election_thread_ = std::thread([this]() {
        while (running_) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));

            if (!running_) break;

            // 只有 follower 和 candidate 需要检测超时
            RaftRole current_role;
            {
                std::lock_guard<std::mutex> lock(mu_);
                current_role = role_;
            }

            if (current_role == RaftRole::kLeader) {
                continue;
            }

            auto now = std::chrono::steady_clock::now();
            std::chrono::steady_clock::time_point last_hb;
            {
                std::lock_guard<std::mutex> lock(mu_);
                last_hb = last_heartbeat_;
            }
            auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                now - last_hb).count();

            if (elapsed >= election_timeout_ms_) {
                // 超时，开始选举。HandleElectionTimeout() runs the campaign
                // RPCs OUTSIDE mu_ (audit R1/R3), so it must be called with
                // the lock RELEASED — the old lock_guard around it held mu_
                // across every blocking SendRequestVote, freezing the whole
                // engine for the duration of an election round.
                bool should_campaign = false;
                {
                    std::lock_guard<std::mutex> lock(mu_);
                    should_campaign = (role_ != RaftRole::kLeader);
                }
                if (should_campaign) {
                    HandleElectionTimeout();
                }
            }
        }
    });

    // 心跳 / 日志复制线程（仅 leader 活跃）
    replication_thread_ = std::thread([this]() {
        while (running_) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(opts_.heartbeat_interval_ms));

            if (!running_) break;

            RaftRole current_role;
            {
                std::lock_guard<std::mutex> lock(mu_);
                current_role = role_;
            }

            if (current_role == RaftRole::kLeader) {
                ReplicateLog(false);
                // Log compaction is driven from here. Nothing else called
                // CheckAndCompactLog(), so snapshot_threshold_ never fired and
                // the leader's log grew without bound.
                CheckAndCompactLog();
            }
        }
    });

    // 独立 apply 线程（audit M6）：把已提交日志的状态机应用从心跳/复制线程
    // 剥离。ReplicateLog / HandleAppendEntries 只推进 commit_index_ 并 notify，
    // 本线程被唤醒后在 mu_ 之外执行状态机回调——慢速命令不再阻塞心跳与入站
    // RPC 处理。
    apply_running_ = true;
    apply_thread_ = std::thread([this]() { ApplyLoop(); });
}

void Raft::Stop() {
    running_ = false;
    if (election_thread_.joinable()) {
        election_thread_.join();
    }
    if (replication_thread_.joinable()) {
        replication_thread_.join();
    }
    // Wake the apply thread and join it. apply_inflight_ guards against
    // joining while a state-machine callback is still running (the callback
    // must not outlive the Raft object).
    apply_running_ = false;
    {
        std::lock_guard<std::mutex> lock(mu_);
        commit_cv_.notify_all();
    }
    if (apply_thread_.joinable()) {
        apply_thread_.join();
    }
    // Only persist once the node has actually been initialized. A Raft object
    // that was constructed but never Initialize()d has db_path_ == "" and
    // would write to "./raft_state.dat" in the caller's CWD -- polluting the
    // repo root on a test scaffold that never ran.
    if (initialized_) SavePersistentState();
}

// Apply thread body (audit M6). Waits on commit_cv_ for committed-but-unapplied
// entries, then applies them. The state-machine callback runs WITHOUT mu_ held
// (ApplyCommitted releases the lock around each Apply), so a slow command does
// not block heartbeats or inbound RPCs.
void Raft::ApplyLoop() {
    while (apply_running_.load()) {
        {
            std::unique_lock<std::mutex> lock(mu_);
            commit_cv_.wait(lock, [this]() {
                return !apply_running_.load() || last_applied_ < commit_index_;
            });
            if (!apply_running_.load()) break;
            if (last_applied_ >= commit_index_) continue;
        }
        // ApplyCommitted(nullptr): we do not hold mu_ on entry, so it takes
        // the lock itself and releases it around each state-machine callback.
        apply_inflight_.fetch_add(1);
        ApplyCommitted(nullptr);
        apply_inflight_.fetch_sub(1);
    }
}

// ═══════════════════════════════════════════════════
// 客户端接口
// ═══════════════════════════════════════════════════

int64_t Raft::Propose(const std::string& data) {
    std::lock_guard<std::mutex> lock(mu_);

    if (role_ != RaftRole::kLeader) {
        return -1;  // 非 leader 拒绝
    }

    // 创建日志条目
    RaftLogEntry entry;
    entry.index = GetLastLogIndex() + 1;
    entry.term = current_term_;
    entry.type = RaftEntryType::kCommand;
    entry.data = data;

    log_.push_back(entry);

    // 持久化状态（日志已变更）
    SavePersistentState();

    return static_cast<int64_t>(entry.index);
}

// ═══════════════════════════════════════════════════
// 同步提交
// ═══════════════════════════════════════════════════

bool Raft::ProposeSync(const std::string& data, int timeout_ms, std::string* result) {
    // Append and slot registration happen in ONE critical section (audit M7).
    // The old code computed propose_idx under the lock, released it, then
    // called Propose() — a concurrent Propose() could slip in between and
    // shift this entry's index, so pending_results_ would be keyed by an index
    // that belongs to somebody else's entry and the result would be delivered
    // to the wrong waiter.
    uint64_t propose_idx = 0;
    std::shared_ptr<PendingResult> slot;
    int64_t idx;
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (role_ != RaftRole::kLeader) {
            return false;  // 非 leader 拒绝
        }

        // Register a slot for the apply result BEFORE appending: the apply can
        // run immediately after the entry is appended on a single-node cluster,
        // so registering afterwards would race with ApplyCommitted().
        if (result) {
            slot = std::make_shared<PendingResult>();
        }

        // 创建日志条目（与 Propose() 相同的逻辑，但在同一临界区内）
        RaftLogEntry entry;
        entry.index = GetLastLogIndex() + 1;
        entry.term = current_term_;
        entry.type = RaftEntryType::kCommand;
        entry.data = data;
        log_.push_back(entry);
        propose_idx = entry.index;

        if (result) {
            pending_results_[propose_idx] = slot;
        }

        // 持久化状态（日志已变更）
        SavePersistentState();
        idx = static_cast<int64_t>(entry.index);
    }

    if (idx < 0) {
        if (result) {
            std::lock_guard<std::mutex> lock(mu_);
            pending_results_.erase(propose_idx);
        }
        return false;
    }

    // 等待日志条目被提交 (commit_index >= propose_idx)
    //
    // Wait on mu_, NOT a separate mutex: commit_index_ is written under mu_
    // (see AdvanceCommitIndex) and commit_cv_ is notified while mu_ is held.
    // Waiting on an unrelated mutex means no happens-before edge and lost
    // wakeups, which made every ProposeSync() stall for the full timeout and
    // then report failure even though the entry had committed.
    bool committed;
    {
        std::unique_lock<std::mutex> lock(mu_);
        if (timeout_ms <= 0) timeout_ms = 5000;
        committed = commit_cv_.wait_for(lock, std::chrono::milliseconds(timeout_ms),
                                        [this, propose_idx]() {
                                            return commit_index_ >= propose_idx;
                                        });
        if (committed && result) {
            // The apply may still be in flight; wait for the slot to fill.
            auto it = pending_results_.find(propose_idx);
            if (it != pending_results_.end()) {
                std::shared_ptr<PendingResult> s = it->second;
                commit_cv_.wait_for(lock, std::chrono::milliseconds(timeout_ms),
                                    [&s]() {
                                        std::lock_guard<std::mutex> sl(s->mu);
                                        return s->done;
                                    });
            }
        }
        if (result) {
            pending_results_.erase(propose_idx);
        }
    }

    if (committed && result && slot) {
        std::lock_guard<std::mutex> sl(slot->mu);
        if (slot->done) {
            *result = slot->value;
        }
    }
    return committed;
}

// ═══════════════════════════════════════════════════
// 状态查询
// ═══════════════════════════════════════════════════

RaftRole Raft::GetRole() const {
    std::lock_guard<std::mutex> lock(mu_);
    return role_;
}

uint64_t Raft::GetLeaderId() const {
    std::lock_guard<std::mutex> lock(mu_);
    return leader_id_;
}

std::string Raft::GetLeaderAddr() const {
    std::lock_guard<std::mutex> lock(mu_);
    uint64_t lid = leader_id_;
    if (lid == 0 || lid == opts_.node_id) return "";
    for (const auto& peer : opts_.peers) {
        if (peer.id == lid) {
            return peer.host + ":" + std::to_string(peer.port);
        }
    }
    return "";
}

uint64_t Raft::GetCurrentTerm() const {
    std::lock_guard<std::mutex> lock(mu_);
    return current_term_;
}

// ═══════════════════════════════════════════════════
// 角色变更
// ═══════════════════════════════════════════════════

void Raft::BecomeFollower(uint64_t term) {
    current_term_ = term;
    role_ = RaftRole::kFollower;
    voted_for_ = 0;
    last_heartbeat_ = std::chrono::steady_clock::now();
    RAFT_LOG("Node %lu became FOLLOWER, term=%lu", opts_.node_id, term);

    // 重置选举超时
    std::uniform_int_distribution<int> dist(
        opts_.election_timeout_min_ms,
        opts_.election_timeout_max_ms);
    election_timeout_ms_ = dist(rng_);

    SavePersistentState();
}

void Raft::BecomeCandidate() {
    current_term_++;
    role_ = RaftRole::kCandidate;
    voted_for_ = opts_.node_id;
    leader_id_ = 0;
    last_heartbeat_ = std::chrono::steady_clock::now();
    RAFT_LOG("Node %lu became CANDIDATE, term=%lu", opts_.node_id, current_term_);

    // 重置选举超时
    std::uniform_int_distribution<int> dist(
        opts_.election_timeout_min_ms,
        opts_.election_timeout_max_ms);
    election_timeout_ms_ = dist(rng_);

    SavePersistentState();
}

void Raft::BecomeLeader() {
    role_ = RaftRole::kLeader;
    leader_id_ = opts_.node_id;
    last_heartbeat_ = std::chrono::steady_clock::now();
    RAFT_LOG("Node %lu became LEADER for term %lu", opts_.node_id, current_term_);

    // 初始化 leader 易失状态。
    //
    // next_index_ starts at the first index this node can still serve from its
    // OWN log. When the log has been compacted to a snapshot baseline, that is
    // last_snapshot_index_ + 1, NOT last_log_index + 1: a follower whose log
    // was compacted to the same baseline can be served entries from there,
    // while a follower further behind will be caught up by ReplicateLog's
    // snapshot branch (next_idx <= last_snapshot_index_).
    //
    // match_index_ starts at 0 for every peer EXCEPT one that has already
    // acknowledged the snapshot baseline. Treating a snapshot-holding follower
    // as "behind everything" (the old match_index_ = 0 for all) forced an
    // unnecessary InstallSnapshot round-trip before any log could flow; with
    // the baseline seeded here, ReplicateLog's consistency check simply walks
    // such a follower forward through the live log.
    uint64_t last_log_index = GetLastLogIndex();
    uint64_t serve_from = (last_snapshot_index_ > 0)
                              ? last_snapshot_index_ + 1
                              : last_log_index + 1;
    // Iterate the CONFIGURATION's voters, not opts_.peers: a membership change
    // may have added nodes that were never in the startup peer list.
    for (uint64_t id : CurrentVoters()) {
        auto it = peer_slot_.find(id);
        if (it == peer_slot_.end()) continue;  // slot missing: skip defensively
        size_t slot = it->second;
        if (id != opts_.node_id) {
            next_index_[slot] = serve_from;
            match_index_[slot] = 0;
        } else {
            match_index_[slot] = last_log_index;
        }
    }

    // 新 leader 提交一条 no-op 日志（Raft 论文 8 节）
    RaftLogEntry noop;
    noop.index = last_log_index + 1;
    noop.term = current_term_;
    noop.type = RaftEntryType::kNoOp;
    noop.data = "";
    log_.push_back(noop);

    SavePersistentState();

    // 立即发送心跳宣告 leader 身份
    // 实际发送在 replication_thread 中进行
}

// ═══════════════════════════════════════════════════
// 选举
// ═══════════════════════════════════════════════════

void Raft::HandleElectionTimeout() {
    // PreVote (paper §9.6, audit M8): when enabled, probe first with the
    // CURRENT term. A node that was partitioned away (or just restarted) keeps
    // its old term while the cluster moves on; without PreVote every timeout
    // bumps its term and forces the whole cluster to re-elect, disrupting the
    // live leader. With PreVote the probe is rejected by anyone with a higher
    // term, so the node steps down instead of campaigning.
    if (opts_.prevote_enabled) {
        uint64_t probe_term;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (role_ == RaftRole::kLeader) return;
            probe_term = current_term_;
        }
        // RunPreVote() manages mu_ itself (same discipline as StartElection).
        if (!RunPreVote()) {
            // Probe lost (or a higher term surfaced): reset the timeout and
            // try again later. Do NOT bump the term.
            std::lock_guard<std::mutex> lock(mu_);
            if (role_ != RaftRole::kLeader) {
                last_heartbeat_ = std::chrono::steady_clock::now();
            }
            return;
        }
        // Probe won: it is now safe to become a candidate. BecomeCandidate()
        // mutates persistent state and must run under mu_, but StartElection()
        // manages mu_ ITSELF (snapshots under the lock, releases it for the
        // blocking campaign RPCs, re-acquires it to process the results).
        // Calling it from inside this lock_guard self-deadlocks on the
        // non-recursive mutex — the election thread then holds mu_ forever and
        // every other thread in the engine blocks behind it.
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (role_ == RaftRole::kLeader) return;
            if (current_term_ != probe_term) return;  // term moved under us
            BecomeCandidate();
        }
        StartElection();
        return;
    }

    // BecomeCandidate() mutates persistent state and must run under mu_.
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (role_ == RaftRole::kLeader) return;
        BecomeCandidate();
    }
    // StartElection() manages mu_ itself: it snapshots state under the lock,
    // releases it for the (parallel, blocking) campaign RPCs, and re-acquires
    // it to process the results. Calling it while holding mu_ would deadlock.
    StartElection();
}

// PreVote probe (paper §9.6). Sends RequestVote with the CURRENT term and
// asks peers "would you vote for me if I ran a real election now?". A peer
// grants only if its log would accept the candidate AND it has not already
// voted in this term — identical eligibility rules to a real election, so a
// successful probe is a reliable predictor of winning. Crucially the probe
// does NOT advance the term and does NOT persist a vote, so a node that
// repeatedly fails the probe never disturbs the cluster.
//
// Must be called WITHOUT mu_ held (same lock discipline as StartElection).
bool Raft::RunPreVote() {
    uint64_t term;
    uint64_t last_log_index;
    uint64_t last_log_term;
    uint64_t votes = 1;  // self-vote
    uint64_t majority;
    struct VotePeer {
        uint64_t id;
        RequestVoteRequest req;
    };
    std::vector<VotePeer> targets;
    {
        std::lock_guard<std::mutex> lock(mu_);
        term = current_term_;
        last_log_index = GetLastLogIndex();
        last_log_term = GetLastLogTerm();

        // Voters come from the configuration, not opts_.peers: a membership
        // change may have added or removed nodes since startup.
        majority = CurrentMajorityThreshold();
        if (majority == 0) {
            // Joint consensus: the probe must win BOTH majorities. Treat the
            // probe as lost unless it can satisfy both (conservative — a real
            // election will re-evaluate per-peer).
            majority = std::max(OldMajorityThreshold(), NewMajorityThreshold());
        }

        for (uint64_t id : CurrentVoters()) {
            if (id == opts_.node_id) continue;
            VotePeer vp;
            vp.id = id;
            vp.req.term = term;
            // candidate_id == 0 marks a PreVote probe: the receiver answers
            // from the election restriction only, without advancing its term
            // or recording a vote (see HandleRequestVote).
            vp.req.candidate_id = 0;
            vp.req.last_log_index = last_log_index;
            vp.req.last_log_term = last_log_term;
            targets.push_back(vp);
        }
    }

    RAFT_DEBUG("PreVote probe term=%lu, last_log=%lu, last_term=%lu",
               term, last_log_index, last_log_term);

    // Single-node cluster: the probe trivially succeeds.
    if (votes >= majority) {
        return true;
    }

    // Parallel probe RPCs, same shape as StartElection (audit R3).
    std::vector<std::future<RequestVoteResponse>> futures;
    futures.reserve(targets.size());
    for (const auto& vp : targets) {
        futures.push_back(std::async(std::launch::async,
                                     [this, id = vp.id, req = vp.req]() {
            return rpc_->SendRequestVote(id, req);
        }));
    }

    uint64_t higher_term = 0;
    bool won = false;
    for (size_t i = 0; i < futures.size(); ++i) {
        RequestVoteResponse resp;
        try {
            resp = futures[i].get();
        } catch (...) {
            resp.term = 0;
            resp.vote_granted = false;
        }

        {
            std::lock_guard<std::mutex> lock(mu_);
            if (resp.term > current_term_) {
                if (resp.term > higher_term) higher_term = resp.term;
                continue;
            }
            if (resp.vote_granted) {
                votes++;
                if (votes >= majority) {
                    won = true;
                    break;
                }
            }
        }
    }

    // Drain any futures we broke out of early (a joinable ~future blocks).
    for (auto& f : futures) {
        if (f.valid()) {
            try { f.wait(); } catch (...) {}
        }
    }

    // A higher term surfaced during the probe: step down so the next timeout
    // uses the new term instead of campaigning in a stale one.
    if (higher_term > 0) {
        std::lock_guard<std::mutex> lock(mu_);
        if (role_ != RaftRole::kLeader && higher_term > current_term_) {
            BecomeFollower(higher_term);
        }
        return false;
    }

    if (!won) {
        RAFT_DEBUG("PreVote probe lost (term=%lu, votes=%lu/%lu)",
                   term, votes, majority);
    }
    return won;
}

void Raft::StartElection() {
    // Snapshot the campaign inputs under mu_, then release it for the whole
    // RPC phase. Hand-unlocking/relocking an RAII-managed mutex mid-function
    // is undefined behaviour (audit R1), and holding mu_ across blocking RPCs
    // freezes every other thread (audit R3).
    uint64_t term;
    uint64_t last_log_index;
    uint64_t last_log_term;
    uint64_t votes = 1;  // self-vote
    uint64_t majority;
    struct VotePeer {
        uint64_t id;
        RequestVoteRequest req;
    };
    std::vector<VotePeer> targets;
    {
        std::lock_guard<std::mutex> lock(mu_);
        term = current_term_;
        last_log_index = GetLastLogIndex();
        last_log_term = GetLastLogTerm();

        // Voters and the majority threshold come from the CONFIGURATION, not
        // opts_.peers: a membership change may have added or removed nodes
        // since startup, and electing with a stale voter set could produce a
        // leader that does not represent the current cluster.
        majority = CurrentMajorityThreshold();
        if (majority == 0) {
            // Joint consensus: winning requires BOTH majorities. Use the
            // larger threshold as a conservative single number; per-peer
            // joint evaluation happens in AdvanceCommitIndex, and an election
            // during a joint period is already an edge case (the joint config
            // guarantees two independent majorities cannot both elect).
            majority = std::max(OldMajorityThreshold(), NewMajorityThreshold());
        }

        for (uint64_t id : CurrentVoters()) {
            if (id == opts_.node_id) continue;
            VotePeer vp;
            vp.id = id;
            vp.req.term = term;
            vp.req.candidate_id = opts_.node_id;
            vp.req.last_log_index = last_log_index;
            vp.req.last_log_term = last_log_term;
            targets.push_back(vp);
        }
    }

    RAFT_LOG("Starting election term=%lu, last_log=%lu, last_term=%lu",
             term, last_log_index, last_log_term);

    // Single-node cluster (or every other voter already counted): win now.
    if (votes >= majority) {
        std::lock_guard<std::mutex> lock(mu_);
        if (role_ == RaftRole::kCandidate && current_term_ == term) {
            BecomeLeader();
        }
        return;
    }

    // Fire all RequestVote RPCs concurrently. The previous sequential loop
    // blocked on each peer in turn (rpc_timeout_ms each), so a cluster with
    // N-1 slow/dead peers could not finish one election round within an
    // election timeout — an infinite re-election storm (audit R3).
    std::vector<std::future<RequestVoteResponse>> futures;
    futures.reserve(targets.size());
    for (const auto& vp : targets) {
        futures.push_back(std::async(std::launch::async,
                                     [this, id = vp.id, req = vp.req]() {
            return rpc_->SendRequestVote(id, req);
        }));
    }

    // Process results one at a time, re-validating our candidacy under mu_
    // after each. futures are joinable; every path below drains them before
    // returning so no ~future blocks on a still-running RPC past Stop().
    uint64_t higher_term = 0;
    bool elected = false;
    bool stale = false;
    for (size_t i = 0; i < futures.size(); ++i) {
        RequestVoteResponse resp;
        try {
            resp = futures[i].get();
        } catch (...) {
            resp.term = 0;
            resp.vote_granted = false;
        }

        std::lock_guard<std::mutex> lock(mu_);
        if (role_ != RaftRole::kCandidate || current_term_ != term) {
            stale = true;
            break;
        }
        if (resp.term > current_term_) {
            if (resp.term > higher_term) higher_term = resp.term;
            continue;
        }
        if (resp.vote_granted) {
            votes++;
            if (votes >= majority) {
                BecomeLeader();
                elected = true;
                break;
            }
        }
    }

    // Drain any futures we broke out of early: a joinable std::future's
    // destructor blocks until its task completes, and an RPC to a dead peer
    // can take rpc_timeout_ms. Wait for them all (bounded by the RPC timeout)
    // so StartElection() — and therefore Stop() — never hangs on a stray vote.
    if (stale || elected) {
        for (auto& f : futures) {
            if (f.valid()) {
                try { f.wait(); } catch (...) {}
            }
        }
    }

    if (!elected && !stale) {
        std::lock_guard<std::mutex> lock(mu_);
        if (role_ == RaftRole::kCandidate && current_term_ == term) {
            if (higher_term > current_term_) {
                BecomeFollower(higher_term);
            } else {
                // 未赢得选举：重置超时，等待下一次选举
                last_heartbeat_ = std::chrono::steady_clock::now();
            }
        }
    }
}

// ═══════════════════════════════════════════════════
// RPC 处理
// ═══════════════════════════════════════════════════

AppendEntriesResponse Raft::HandleAppendEntries(const AppendEntriesRequest& req) {
    // unique_lock (not lock_guard): ApplyCommitted() releases mu_ around the
    // state-machine callback, so the caller must hand the lock object down.
    std::unique_lock<std::mutex> lock(mu_);

    AppendEntriesResponse resp;
    resp.term = current_term_;
    resp.success = false;

    // 1. 如果请求任期小于当前任期，拒绝
    if (req.term < current_term_) {
        return resp;
    }

    // 2. 收到合法 leader 的心跳，重置超时并降级为 follower。
    //    同 term 且已是 follower 时跳过 BecomeFollower：它会全量重写持久化
    //    状态（audit M4），每个心跳一次磁盘全量写会把 follower 的 I/O 打满，
    //    而这条路径上没有任何需要持久化的变化。
    if (req.term > current_term_) {
        BecomeFollower(req.term);
    } else if (role_ != RaftRole::kFollower) {
        // 同 term 但角色不是 follower（例如刚结束选举）：补一次状态切换。
        role_ = RaftRole::kFollower;
        voted_for_ = 0;
        last_heartbeat_ = std::chrono::steady_clock::now();
        std::uniform_int_distribution<int> dist(
            opts_.election_timeout_min_ms,
            opts_.election_timeout_max_ms);
        election_timeout_ms_ = dist(rng_);
    } else {
        last_heartbeat_ = std::chrono::steady_clock::now();
    }
    leader_id_ = req.leader_id;
    // Refresh the response term after a possible BecomeFollower() above: the
    // snapshot taken at function entry is stale once the term advanced.
    resp.term = current_term_;

    // Entries below this node's snapshot baseline no longer exist locally, so the
    // consistency check below would compare against compacted-away placeholders
    // and a stale leader could truncate the prefix that backs our snapshot.
    // Point the leader at the first index we can still serve.
    if (req.prev_log_index < last_snapshot_index_) {
        resp.conflict_index = last_snapshot_index_ + 1;
        resp.conflict_term = 0;
        return resp;
    }

    // 3. 检查 prev_log_index 处的日志是否匹配
    if (req.prev_log_index > 0) {
        const size_t pos = LogPos(req.prev_log_index);
        if (pos == kNoPos) {
            // 我们已经没有这个位置了
            resp.conflict_index = LastLogIndex() + 1;
            resp.conflict_term = 0;
            return resp;
        }

        const auto& existing = log_[pos];
        if (existing.term != req.prev_log_term) {
            // 任期冲突：返回冲突 term 的第一个 index
            resp.conflict_term = existing.term;
            resp.conflict_index = req.prev_log_index;
            // 向前扫描到该 term 的第一个 index（不能越过日志基址）
            size_t scan = pos;
            while (resp.conflict_index > log_base_ &&
                   log_[scan - 1].term == existing.term) {
                resp.conflict_index--;
                --scan;
            }
            return resp;
        }
    }

    // 4. 处理新日志条目
    if (!req.entries.empty()) {
        for (const auto& entry : req.entries) {
            const size_t pos = LogPos(entry.index);
            if (pos != kNoPos) {
                if (log_[pos].term == entry.term) {
                    // 已经有完全相同的一条，跳过
                    continue;
                }
                // 检查是否冲突 —— 截断冲突部分，保留其下的条目
                log_.resize(pos);
            }
            // AppendEntries 必须携带连续的一段；否则 log_ 会与绝对索引错位。
            if (entry.index != log_base_ + log_.size()) {
                RAFT_LOG("Rejecting non-contiguous AppendEntries: expected index %lu, got %lu",
                         log_base_ + log_.size(), entry.index);
                resp.success = false;
                resp.conflict_index = log_base_ + log_.size();
                return resp;
            }
            log_.push_back(entry);
        }
        SavePersistentState();
    }

    // 5. 更新 commit_index
    if (req.leader_commit > commit_index_) {
        commit_index_ = std::min(req.leader_commit, GetLastLogIndex());
        commit_cv_.notify_all();  // 通知等待 ProposeSync 的线程 + apply 线程
        // Audit M6 follow-up: the dedicated apply thread only exists after
        // Start(). Test scaffolds (and any node running without Start()) drive
        // HandleAppendEntries directly and rely on the state machine being
        // current when the call returns — SeedAppliedEntries + TriggerSnapshot
        // in raft_test.cpp is exactly this pattern. Apply inline ONLY when the
        // apply thread is not running; when it is, the notify above wakes it
        // and inline application here would race on last_applied_ / deadlock
        // on the callback window. ApplyCommitted is idempotent w.r.t.
        // last_applied_, so a later apply-thread pass over already-applied
        // entries is a no-op.
        if (!apply_running_.load()) {
            ApplyCommitted(&lock);
        }
    }

    resp.term = current_term_;
    resp.success = true;
    return resp;
}

RequestVoteResponse Raft::HandleRequestVote(const RequestVoteRequest& req) {
    std::lock_guard<std::mutex> lock(mu_);

    RequestVoteResponse resp;
    resp.term = current_term_;
    resp.vote_granted = false;

    // PreVote probe (paper §9.6, audit M8): candidate_id == 0 marks a probe.
    // A probe must NOT advance our term, NOT record a vote, and NOT reset the
    // election timeout — it is a read-only "would your log accept me?" check.
    // Recording a vote for a probe would poison voted_for_ for the real
    // election that follows, and advancing the term would defeat the whole
    // point of PreVote (the probe must not disrupt a live leader).
    if (req.candidate_id == 0) {
        if (req.term > current_term_) {
            // A higher term in the probe tells us the cluster moved on: step
            // down so the next timeout uses the new term.
            BecomeFollower(req.term);
            resp.term = current_term_;
            resp.vote_granted = false;
            return resp;
        }
        // Same term: answer purely from the election restriction.
        uint64_t last_log_index = GetLastLogIndex();
        uint64_t last_log_term = GetLastLogTerm();
        bool log_up_to_date =
            (req.last_log_term > last_log_term) ||
            (req.last_log_term == last_log_term && req.last_log_index >= last_log_index);
        resp.vote_granted = log_up_to_date;
        return resp;
    }

    // 1. 如果请求任期小于当前任期，拒绝
    if (req.term < current_term_) {
        return resp;
    }

    // 2. 如果请求任期大于当前任期，降级为 follower
    if (req.term > current_term_) {
        BecomeFollower(req.term);
    }

    // The response must carry the term this node is NOW in. BecomeFollower()
    // above may have advanced current_term_, but `resp.term` was snapshotted
    // before that — returning the stale value tells the candidate its term is
    // still current, so it keeps campaigning in a term the cluster has already
    // moved past (paper §5.1: a server that sees a higher term must update its
    // own term and the RPC must reflect it).
    resp.term = current_term_;

    // 3. 检查是否已经投票给其他人
    if (voted_for_ != 0 && voted_for_ != req.candidate_id) {
        return resp;
    }

    // 4. 选举限制：candidate 的日志必须至少和自己一样新
    uint64_t last_log_index = GetLastLogIndex();
    uint64_t last_log_term = GetLastLogTerm();

    bool log_up_to_date = false;
    if (req.last_log_term > last_log_term) {
        log_up_to_date = true;
    } else if (req.last_log_term == last_log_term && req.last_log_index >= last_log_index) {
        log_up_to_date = true;
    }

    if (!log_up_to_date) {
        return resp;
    }

    // 5. 授予投票
    voted_for_ = req.candidate_id;
    last_heartbeat_ = std::chrono::steady_clock::now();
    resp.vote_granted = true;
    SavePersistentState();

    return resp;
}

InstallSnapshotResponse Raft::HandleInstallSnapshot(const InstallSnapshotRequest& req) {
    std::lock_guard<std::mutex> lock(mu_);

    InstallSnapshotResponse resp;
    resp.term = current_term_;
    resp.success = false;

    if (req.term < current_term_) {
        return resp;
    }

    if (req.term > current_term_) {
        BecomeFollower(req.term);
    }

    leader_id_ = req.leader_id;
    // Refresh the response term after a possible BecomeFollower() above.
    resp.term = current_term_;

    // An empty payload means the leader had nothing real to send. Installing it
    // would wipe this node's log without replacing its state, which is strictly
    // worse than staying behind. Reject and keep serving from our own log.
    if (req.data.empty()) {
        RAFT_LOG("Rejecting empty InstallSnapshot from leader %lu (index=%lu)",
                 req.leader_id, req.last_included_index);
        resp.success = false;
        return resp;
    }

    // A snapshot we have already applied would rewind our state machine to an
    // older image. Raft only ever retransmits a snapshot we already acked, so
    // treating it as success-and-ignore is both safe and idempotent.
    if (req.last_included_index <= last_applied_) {
        RAFT_DEBUG("Ignoring stale InstallSnapshot from leader %lu (index=%lu <= "
                   "last_applied=%lu)",
                   req.leader_id, req.last_included_index, last_applied_);
        resp.success = true;
        return resp;
    }

    // Apply the snapshot BEFORE touching our log or indices.
    //
    // If this fails we must leave the node exactly as it was: keeping the old
    // log means the leader can still ship us the entries, whereas truncating
    // first and then failing would leave us unable to reach any committed state
    // at all. Equally important, an unconditional success here would let the
    // leader advance next_index_/match_index_ for us and count this node toward
    // the majority while it never applied anything.
    if (state_machine_) {
        Status as = state_machine_->ApplySnapshot(req.data);
        if (!as.ok()) {
            RAFT_LOG("InstallSnapshot from leader %lu (index=%lu) failed to install: %s",
                     req.leader_id, req.last_included_index, as.ToString().c_str());
            resp.success = false;
            return resp;
        }
    }

    // Truncate the log to last_included_index and record the new baseline.
    CommitInstalledSnapshot(req.last_included_index, req.last_included_term,
                            req.data);

    resp.success = true;
    return resp;
}

// Shared tail of both install paths: record the baseline, truncate the log,
// persist. Only called once the full snapshot is in hand.
void Raft::CommitInstalledSnapshot(uint64_t cut_index, uint64_t cut_term,
                                   const std::string& data) {
    // The log is replaced by a single base entry carrying (cut_index, cut_term).
    // That is also the entry AppendEntries matches against via
    // prev_log_index == last_snapshot_index_.
    {
        RaftLogEntry base;
        base.index = cut_index;
        base.term = cut_term;
        base.type = RaftEntryType::kNoOp;
        log_.clear();
        log_.push_back(std::move(base));
        log_base_ = cut_index;
    }

    commit_index_ = cut_index;
    last_applied_ = cut_index;

    // Record the baseline we now own. Without this the node keeps no record
    // that its log starts at cut_index, so a later compaction or a promotion to
    // leader would ship a snapshot inconsistent with its own log.
    last_snapshot_index_ = cut_index;
    last_snapshot_term_ = cut_term;
    {
        std::lock_guard<std::mutex> snap_lock(snapshot_mutex_);
        snapshot_data_ = data;
    }
    SaveSnapshotData();
    SavePersistentState();
}

InstallSnapshotChunkResponse Raft::HandleInstallSnapshotChunk(
    const InstallSnapshotChunkRequest& req) {
    InstallSnapshotChunkResponse resp;
    std::lock_guard<std::mutex> lock(mu_);

    resp.term = current_term_;
    resp.rejected = true;

    if (req.term < current_term_) return resp;
    if (req.term > current_term_) {
        BecomeFollower(req.term);
        resp.term = current_term_;
    }
    if (req.data.empty()) return resp;

    // Bound the staging buffer up front. Without this a single leader decides
    // how much memory every follower may allocate.
    if (req.total_size == 0 || req.total_size > opts_.max_snapshot_size) {
        RAFT_WARN("Rejecting oversized snapshot from leader %lu: %llu bytes "
                  "(limit %llu)",
                  req.leader_id, (unsigned long long)req.total_size,
                  (unsigned long long)opts_.max_snapshot_size);
        return resp;
    }
    if (req.chunk_offset + req.data.size() > req.total_size) {
        RAFT_WARN("Rejecting inconsistent snapshot chunk from leader %lu: "
                  "offset=%llu + %zu exceeds total=%llu",
                  req.leader_id, (unsigned long long)req.chunk_offset,
                  req.data.size(), (unsigned long long)req.total_size);
        return resp;
    }

    {
        std::lock_guard<std::mutex> staging_lock(snapshot_staging_mu_);

        const bool identity_changed =
            snapshot_staging_.active &&
            (snapshot_staging_.last_included_index != req.last_included_index ||
             snapshot_staging_.last_included_term != req.last_included_term ||
             snapshot_staging_.expected_size != req.total_size);
        if (identity_changed) {
            // A new snapshot supersedes whatever we were half-way through.
            // Keeping the old bytes would splice two different images together.
            RAFT_LOG("Discarding partial snapshot from leader %lu (index %lu -> %lu)",
                     snapshot_staging_.leader_id,
                     (unsigned long long)snapshot_staging_.last_included_index,
                     (unsigned long long)req.last_included_index);
            snapshot_staging_ = SnapshotStaging();
        }

        if (req.chunk_offset > snapshot_staging_.buffer.size()) {
            // A gap means a chunk was lost. Refusing makes the leader restart
            // from a known offset instead of us silently building a corrupt
            // image out of two disjoint ranges.
            RAFT_WARN("Rejecting snapshot chunk with gap: offset=%llu but only "
                      "%zu bytes staged",
                      (unsigned long long)req.chunk_offset,
                      snapshot_staging_.buffer.size());
            snapshot_staging_ = SnapshotStaging();
            return resp;
        }
        if (req.chunk_offset < snapshot_staging_.buffer.size()) {
            // Re-sending a chunk we already hold: drop the tail and retake it,
            // so a retry after a torn write cannot duplicate bytes.
            snapshot_staging_.buffer.resize(req.chunk_offset);
        }

        if (!snapshot_staging_.active) {
            snapshot_staging_.active = true;
            snapshot_staging_.term = req.term;
            snapshot_staging_.leader_id = req.leader_id;
            snapshot_staging_.last_included_index = req.last_included_index;
            snapshot_staging_.last_included_term = req.last_included_term;
            snapshot_staging_.expected_size = req.total_size;
        }
        snapshot_staging_.buffer.append(req.data);
        resp.accepted_len = snapshot_staging_.buffer.size();

        if (snapshot_staging_.buffer.size() < req.total_size) {
            resp.rejected = false;  // accepted, more to come
            return resp;
        }

        const std::string full = std::move(snapshot_staging_.buffer);
        snapshot_staging_ = SnapshotStaging();
        leader_id_ = req.leader_id;

        // Install BEFORE touching the log or indices. If this fails the node must
        // be left exactly as it was: keeping the old log means the leader can
        // still ship us the entries, whereas truncating first and then failing
        // would leave us unable to reach any committed state at all.
        if (state_machine_) {
            Status as = state_machine_->ApplySnapshot(full);
            if (!as.ok()) {
                RAFT_LOG("InstallSnapshot chunk from leader %lu (index=%lu) "
                         "failed to install: %s",
                         req.leader_id, (unsigned long long)req.last_included_index,
                         as.ToString().c_str());
                return resp;
            }
        }

        CommitInstalledSnapshot(req.last_included_index, req.last_included_term, full);
        resp.complete = true;
        resp.rejected = false;
    }
    return resp;
}

// ═══════════════════════════════════════════════════
// 心跳 & 日志复制
// ═══════════════════════════════════════════════════

void Raft::SendHeartbeat() {
    ReplicateLog(true);
}

void Raft::ReplicateLog(bool is_heartbeat) {
    // Lock discipline (audit R1): mu_ is a plain std::mutex owned by this
    // std::unique_lock for the whole function. The old code hand-called
    // lock.unlock()/lock.lock() around the blocking RPCs, which desynchronises
    // the unique_lock's ownership flag from the mutex and is undefined
    // behaviour. Instead each peer iteration snapshots what the RPC needs,
    // releases the lock through the RAII object, sends, re-acquires, and
    // re-validates role/term before touching any shared state.
    std::unique_lock<std::mutex> lock(mu_);
    if (role_ != RaftRole::kLeader) return;

    uint64_t leader_commit = commit_index_;
    uint64_t current_term = current_term_;
    uint64_t leader_id = opts_.node_id;

    // Replication targets come from the CONFIGURATION, not opts_.peers: a
    // membership change may have added nodes that were never in the startup
    // peer list. `i` is the peer_slot_ index into next_index_/match_index_.
    //
    // EnsurePeerSlots() first: a node that was JUST added to the configuration
    // (by an ApplyConfigEntry that ran on the apply thread) has no
    // next_index_/match_index_ slot yet, and without this call the loop below
    // would `continue` past it forever — the new voter would never receive any
    // log entry and never apply the configuration it was just added by.
    EnsurePeerSlots();
    // Snapshot the replication plan under mu_, then release it for the RPCs.
    //
    // Why a plan snapshot instead of iterating live state: ProposeConfChange
    // appends its phase-2 (final config) entry AFTER waiting for phase 1 to be
    // applied, and the replication thread may already be inside this function
    // with `voters`/`next_index_` captured. If the loop re-read configuration_
    // or next_index_ per peer, a concurrent config apply could mutate the very
    // vectors being iterated (UB) or skip the just-appended entry. Freezing
    // the plan here and re-validating role/term after each RPC (as before)
    // keeps the iteration safe; the final entry is picked up on the next
    // ReplicateLog tick, which is bounded by heartbeat_interval_ms.
    struct ReplicatePlan {
        uint64_t peer_id;
        size_t slot;
        uint64_t next_idx;
        uint64_t prev_log_index;
        uint64_t prev_log_term;
        std::vector<RaftLogEntry> entries;
    };
    std::vector<ReplicatePlan> plan;
    plan.reserve(CurrentVoters().size());
    for (uint64_t peer_id : CurrentVoters()) {
        if (peer_id == opts_.node_id) continue;
        auto slot_it = peer_slot_.find(peer_id);
        if (slot_it == peer_slot_.end()) continue;  // no slot: skip defensively
        const size_t i = slot_it->second;

        uint64_t next_idx = next_index_[i];
        uint64_t prev_log_index = next_idx - 1;
        uint64_t prev_log_term = GetTermForIndex(prev_log_index);

        ReplicatePlan rp;
        rp.peer_id = peer_id;
        rp.slot = i;
        rp.next_idx = next_idx;
        rp.prev_log_index = prev_log_index;
        rp.prev_log_term = prev_log_term;

        // The follower needs entries we have already compacted away: the
        // snapshot branch below handles it (next_idx <= last_snapshot_index_).
        const size_t first_pos = LogPos(next_idx);
        if (!is_heartbeat && first_pos != kNoPos) {
            const size_t end = std::min(log_.size(),
                                        first_pos + opts_.max_log_entries_per_append);
            for (size_t j = first_pos; j < end; ++j) {
                rp.entries.push_back(log_[j]);
            }
        }
        plan.push_back(std::move(rp));
    }

    for (const auto& rp : plan) {
        const size_t i = rp.slot;
        const uint64_t peer_id = rp.peer_id;

        // The follower needs entries we have already compacted away. Walking its
        // next_index_ back would have to reach index 1, but those entries only
        // exist inside our snapshot, so ship the snapshot instead.
        if (rp.next_idx <= last_snapshot_index_) {
            lock.unlock();
            SendSnapshotToFollower(peer_id);
            lock.lock();
            if (role_ != RaftRole::kLeader || current_term_ != current_term_) break;
            continue;
        }

        // 构造 AppendEntries 请求
        AppendEntriesRequest req;
        req.term = current_term;
        req.leader_id = leader_id;
        req.prev_log_index = rp.prev_log_index;
        req.prev_log_term = rp.prev_log_term;
        req.leader_commit = leader_commit;
        req.entries = rp.entries;

        // 释放锁避免 RPC 死锁（通过 RAII 对象，而非手动 unlock/lock）
        lock.unlock();

        AppendEntriesResponse resp;
        try {
            resp = rpc_->SendAppendEntries(peer_id, req);
        } catch (...) {
            resp.term = 0;
            resp.success = false;
        }

        lock.lock();

        // 检查状态是否仍然有效
        if (role_ != RaftRole::kLeader || current_term_ != current_term) {
            break;
        }

        if (resp.term > current_term_) {
            BecomeFollower(resp.term);
            break;
        }

        if (resp.success) {
            if (!req.entries.empty()) {
                uint64_t last_entry_index = req.entries.back().index;
                next_index_[i] = last_entry_index + 1;
                match_index_[i] = last_entry_index;
                // The peer just acknowledged entries up to last_entry_index.
                // Refresh commit_index_ NOW so a newly added voter's first ack
                // (which can push match_index_ past a blocked entry) is not
                // left waiting for the next ReplicateLog tick. Only the commit
                // point is bumped here — the apply thread owns the state
                // machine, and running ApplyCommitted() on the replication
                // thread would put a second applier on the same log (and, in
                // TestLeaderShipsSnapshotToLaggingFollower, race the test's own
                // TriggerSnapshot/last_applied sampling).
                const uint64_t old_commit = commit_index_;
                AdvanceCommitIndexNoApply();
                if (commit_index_ != old_commit) {
                    commit_cv_.notify_all();  // wake the apply thread
                }
            }
        } else {
            // 快速回退：使用 conflict_term/conflict_index 优化
            if (resp.conflict_term > 0) {
                // Find the LAST index whose term equals conflict_term (paper
                // Figure 8: next = the index just after the last entry of the
                // conflicting term). The log is term-ordered, so binary search
                // for the upper bound instead of scanning linearly (audit M3):
                // a 64MB log scanned per failed AppendEntries was quadratic
                // behaviour under repeated conflicts.
                //
                // upper_bound semantics: first position with term > conflict_term.
                size_t lo = 0, hi = log_.size();
                while (lo < hi) {
                    const size_t mid = lo + (hi - lo) / 2;
                    if (log_[mid].term <= resp.conflict_term) {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                // lo is the first index with term > conflict_term; the last
                // entry of conflict_term is lo-1 (if it exists and matches).
                uint64_t conflict_last_idx = 0;
                if (lo > 0 && log_[lo - 1].term == resp.conflict_term) {
                    conflict_last_idx = log_base_ + (lo - 1);
                }
                if (conflict_last_idx > 0) {
                    next_index_[i] = conflict_last_idx + 1;
                } else {
                    next_index_[i] = resp.conflict_index;
                }
            } else if (resp.conflict_index > 0) {
                next_index_[i] = resp.conflict_index;
            } else {
                // 降级回退
                if (next_index_[i] > 1) {
                    next_index_[i]--;
                }
            }
        }
    }

    // Advance commit_index_ and wake the apply thread. The state machine is
    // deliberately NOT run here: ReplicateLog only ever runs on a started
    // node, where ApplyLoop is the single applier. The old tail called
    // ApplyCommitted() inline as well, and because last_applied_ is advanced
    // BEFORE the callback (with mu_ released around it), the second applier
    // could take the next entry while the first was still inside the state
    // machine — two commands running concurrently and out of order.
    //
    // The synchronous scaffold path is HandleAppendEntries, which applies
    // inline only while the apply thread is not running.
    const uint64_t before = commit_index_;
    AdvanceCommitIndexNoApply();
    if (commit_index_ != before) {
        commit_cv_.notify_all();  // wake ProposeSync waiters + the apply thread
    }
}

// ═══════════════════════════════════════════════════
// 提交管理
// ═══════════════════════════════════════════════════

// Advance commit_index_ WITHOUT running the state machine. Used by
// ReplicateLog (after a peer ack and at the end of a tick) so a newly added
// voter's first ack is reflected immediately; the actual application is left to
// the apply thread (which ApplyLoop drives off commit_cv_). Must be called
// with mu_ held.
void Raft::AdvanceCommitIndexNoApply() {
    if (role_ != RaftRole::kLeader) return;

    uint64_t last_log_idx = GetLastLogIndex();
    const bool joint = configuration_.IsJointConsensus();
    const uint64_t old_majority = OldMajorityThreshold();
    const uint64_t new_majority = NewMajorityThreshold();

    for (uint64_t n = commit_index_ + 1; n <= last_log_idx; ++n) {
        const size_t pos = LogPos(n);
        if (pos == kNoPos) continue;
        if (log_[pos].term != current_term_) continue;

        uint64_t old_count = 1;  // leader (old config)
        uint64_t new_count = 1;  // leader (new config)
        for (uint64_t id : configuration_.voters) {
            if (id == opts_.node_id) continue;
            auto it = peer_slot_.find(id);
            if (it == peer_slot_.end()) continue;
            if (match_index_[it->second] >= n) old_count++;
        }
        if (joint) {
            for (uint64_t id : configuration_.new_voters) {
                if (id == opts_.node_id) continue;
                auto it = peer_slot_.find(id);
                if (it == peer_slot_.end()) continue;
                if (match_index_[it->second] >= n) new_count++;
            }
        }

        bool committed;
        if (joint) {
            committed = (old_count >= old_majority) && (new_count >= new_majority);
        } else {
            committed = (old_count >= old_majority);
        }

        if (committed) {
            commit_index_ = n;
        } else {
            break;
        }
    }
    // No ApplyCommitted() here by design — the apply thread picks it up.
}

void Raft::ApplyCommitted(std::unique_lock<std::mutex>* lock) {
    // Apply loop. The state machine callback runs WITHOUT mu_ held (a slow
    // apply must not block heartbeats), so the loop is written as an explicit
    // state machine rather than a while-loop around an unlock/relock pair:
    // hand-unlocking a mutex owned by an RAII guard is undefined behaviour
    // (audit R1). mu_ is released before each Apply and re-acquired after,
    // with every shared read re-validated under the re-acquired lock.
    //
    // The caller's lock (if any) is passed in as `lock` so the unlock/relock
    // goes through the SAME unique_lock object that owns it.
    std::unique_lock<std::mutex> local_lock;
    if (!lock) {
        local_lock = std::unique_lock<std::mutex>(mu_);
        lock = &local_lock;
    }

    const uint64_t applied_at_entry = last_applied_;

    // `pending` carries one in-flight apply across the unlock window.
    struct Pending {
        uint64_t index = 0;
        std::string data;
        std::shared_ptr<PendingResult> slot;
    };
    bool have_pending = false;
    Pending pending;

    for (;;) {
        if (!have_pending) {
            if (last_applied_ >= commit_index_) break;
            const uint64_t next = last_applied_ + 1;
            const size_t pos = LogPos(next);
            if (pos == kNoPos) {
                // 这段日志已被快照取代，状态机已经持有对应镜像，直接跳过。
                last_applied_ = next;
                continue;
            }
            const RaftLogEntry entry = log_[pos];  // copy: log_ may mutate below
            last_applied_ = next;

            if (entry.type == RaftEntryType::kCommand && state_machine_) {
                // Hand the apply a result slot if anyone is waiting for this index.
                auto it = pending_results_.find(next);
                if (it != pending_results_.end()) pending.slot = it->second;

                std::string* out = nullptr;
                if (pending.slot) {
                    std::lock_guard<std::mutex> sl(pending.slot->mu);
                    if (!pending.slot->done) out = &pending.data;
                }
                pending.index = next;
                pending.data.assign(entry.data.data(), entry.data.size());
                have_pending = true;
                lock->unlock();
                state_machine_->Apply(pending.data, out);
                lock->lock();

                if (pending.slot) {
                    {
                        std::lock_guard<std::mutex> sl(pending.slot->mu);
                        if (!pending.slot->done) {
                            pending.slot->value = pending.data;
                            pending.slot->done = true;
                        }
                    }
                    commit_cv_.notify_all();
                }
                have_pending = false;
                continue;
            }
            if (entry.type == RaftEntryType::kConfChange) {
                // Membership change (Joint Consensus): flip configuration_
                // atomically at apply time. The log order is what guarantees
                // every node reaches the same configuration in the same order.
                ApplyConfigEntry(entry);
            }
            // kNoOp 不应用到状态机
        } else {
            // Unreachable: have_pending is always cleared before looping.
            have_pending = false;
        }
    }

    // Persist the apply watermark once per batch, with mu_ RELEASED (an fsync
    // under the global lock would stall heartbeats and inbound RPCs). The state
    // machine has already seen everything up to last_applied_, so a crash
    // between a callback and this write can only cost a replay of the entries
    // applied in this batch — never a skip.
    if (last_applied_ != applied_at_entry) {
        const uint64_t applied = last_applied_;
        const uint64_t commit = commit_index_;
        lock->unlock();
        const Status saved = SaveAppliedState(applied, commit);
        lock->lock();
        if (!saved.ok()) {
            RAFT_WARN("Failed to persist apply watermark (applied=%llu commit=%llu): %s",
                      (unsigned long long)applied, (unsigned long long)commit,
                      saved.ToString().c_str());
        }
    }
}

// ═══════════════════════════════════════════════════
// 日志查询
// ═══════════════════════════════════════════════════

uint64_t Raft::GetLastLogIndex() const {
    return LastLogIndex();
}

uint64_t Raft::GetLastLogTerm() const {
    return log_.back().term;
}

RaftLogEntry Raft::GetLogEntry(uint64_t index) const {
    const size_t pos = LogPos(index);
    if (pos != kNoPos) {
        return log_[pos];
    }
    return RaftLogEntry();
}

uint64_t Raft::GetTermForIndex(uint64_t index) const {
    const size_t pos = LogPos(index);
    if (pos != kNoPos) {
        return log_[pos].term;
    }
    return 0;
}

// ═══════════════════════════════════════════════════
// 持久化
// ═══════════════════════════════════════════════════

std::string Raft::RaftStatePath() const {
    return db_path_.empty() ? "./raft_state.dat" : db_path_ + "/raft_state.dat";
}

std::string Raft::RaftSnapshotPath() const {
    return db_path_.empty() ? "./raft_snapshot.dat" : db_path_ + "/raft_snapshot.dat";
}

Status Raft::SaveSnapshotData() {
    std::string data;
    {
        std::lock_guard<std::mutex> snap_lock(snapshot_mutex_);
        if (snapshot_data_.empty()) return Status::OK();
        data = snapshot_data_;
    }

    // The payload carries its own baseline so it can never be replayed against
    // a different last_included_index.
    std::string buf;
    raft_encoding::PutFixed64(&buf, last_snapshot_index_);
    raft_encoding::PutFixed64(&buf, last_snapshot_term_);
    raft_encoding::PutFixed32(&buf, static_cast<uint32_t>(data.size()));
    buf.append(data);

    std::string path = RaftSnapshotPath();
    std::string tmp_path = path + ".tmp";
    FILE* fp = fopen(tmp_path.c_str(), "wb");
    if (!fp) return Status::IOError("cannot write raft snapshot");
    size_t written = fwrite(buf.data(), 1, buf.size(), fp);
    // Flush the payload to the OS before the rename (audit R5). Without this a
    // crash can leave the rename in place with an empty/partial file: the atomic
    // swap only guarantees the *name* lands atomically, not the *bytes*.
    if (written == buf.size() && fflush(fp) != 0) written = 0;
    int fd = fileno(fp);
    if (written == buf.size()) {
#ifdef _WIN32
        if (_commit(fd) != 0) written = 0;  // FlushFileBuffers via CRT
#else
        if (::fsync(fd) != 0) written = 0;
#endif
    }
    fclose(fp);
    if (written != buf.size()) {
        std::remove(tmp_path.c_str());
        return Status::IOError("short write to raft snapshot");
    }
    // Same reason as raft_state.dat: std::rename() does not replace an existing
    // file on Windows.
    if (platform_rename(tmp_path.c_str(), path.c_str()) != 0) {
        std::remove(tmp_path.c_str());
        return Status::IOError("cannot atomically replace raft snapshot");
    }
    return Status::OK();
}

void Raft::LoadSnapshotData() {
    const std::string path = RaftSnapshotPath();
    FILE* fp = fopen(path.c_str(), "rb");
    if (!fp) return;

    fseek(fp, 0, SEEK_END);
    long file_size = ftell(fp);
    rewind(fp);
    if (file_size <= 0) { fclose(fp); return; }

    std::string buf(static_cast<size_t>(file_size), '\0');
    size_t read_bytes = fread(&buf[0], 1, static_cast<size_t>(file_size), fp);
    fclose(fp);
    if (read_bytes != static_cast<size_t>(file_size)) return;

    // Bounds-checked decode (audit M9): use the validated readers instead of
    // the raw GetFixed* helpers, and require the payload to exactly fill the
    // file (a trailing/short payload means a torn or foreign file).
    uint64_t snap_index = 0, snap_term = 0;
    uint32_t data_len = 0;
    size_t off = 0;
    if (!ReadFixed64(buf.data(), buf.size(), off, &snap_index)) return;
    off += 8;
    if (!ReadFixed64(buf.data(), buf.size(), off, &snap_term)) return;
    off += 8;
    if (!ReadFixed32(buf.data(), buf.size(), off, &data_len)) return;
    off += 4;
    if (data_len == 0 || off + data_len != buf.size()) return;

    // Cross-check against the log that was just loaded. A payload whose baseline
    // does not match the log means the two files came from different points in
    // time (e.g. we crashed between saving them); adopting it would let the
    // leader hand out a snapshot that disagrees with its own log.
    if (snap_index < log_base_ || snap_index > LastLogIndex() ||
        GetTermForIndex(snap_index) != snap_term) {
        RAFT_LOG("Discarding raft snapshot: baseline index=%lu term=%lu does not "
                 "match the persisted log (holding %lu..%lu)",
                 snap_index, snap_term, log_base_, LastLogIndex());
        return;
    }

    {
        std::lock_guard<std::mutex> snap_lock(snapshot_mutex_);
        snapshot_data_.assign(buf, off, data_len);
    }
    last_snapshot_index_ = snap_index;
    last_snapshot_term_ = snap_term;
}

std::string Raft::RaftAppliedPath() const {
    return db_path_.empty() ? "./raft_applied.dat" : db_path_ + "/raft_applied.dat";
}

// Writes the apply watermark. Called by ApplyCommitted() AFTER the state
// machine callback returned (and with mu_ released), so the watermark can never
// claim an entry the state machine has not seen yet.
//
// Ordering note: the watermark is fsynced here while the state machine's own
// write may still sit in the page cache (DB writes default to sync=false). A
// power failure inside that window can therefore leave the watermark durable
// and the DB write lost, and the entry would NOT be replayed. The apply path
// must use durable writes (or the DB must expose a Sync hook) to close it; the
// opposite direction — a crash before this write — only replays the entries
// applied in the current batch, which is the at-least-once behaviour we accept.
Status Raft::SaveAppliedState(uint64_t last_applied, uint64_t commit_index) {
    if (!opts_.enable_raft || !initialized_) return Status::OK();

    std::string buf;
    raft_encoding::PutFixed64(&buf, last_applied);
    raft_encoding::PutFixed64(&buf, commit_index);

    const std::string path = RaftAppliedPath();
    const std::string tmp_path = path + ".tmp";
    FILE* fp = fopen(tmp_path.c_str(), "wb");
    if (!fp) return Status::IOError("cannot write raft applied watermark");
    size_t written = fwrite(buf.data(), 1, buf.size(), fp);
    // Same discipline as raft_state.dat: flush + fsync before the rename, so
    // the atomic swap cannot leave an empty file under the final name.
    if (written == buf.size() && fflush(fp) != 0) written = 0;
    int fd = fileno(fp);
    if (written == buf.size()) {
#ifdef _WIN32
        if (_commit(fd) != 0) written = 0;
#else
        if (::fsync(fd) != 0) written = 0;
#endif
    }
    fclose(fp);
    if (written != buf.size()) {
        std::remove(tmp_path.c_str());
        return Status::IOError("short write to raft applied watermark");
    }
    if (platform_rename(tmp_path.c_str(), path.c_str()) != 0) {
        std::remove(tmp_path.c_str());
        return Status::IOError("cannot atomically replace raft applied watermark");
    }
    return Status::OK();
}

// Restores the apply watermark. Only called from LoadPersistentState() AFTER
// the log and the snapshot baseline were loaded, because both clamp it: a
// watermark that outruns the persisted log (stale file, truncated state file)
// must not make the node skip entries it still has to apply, and everything
// below the log/snapshot base is already inside the state machine.
void Raft::LoadAppliedState() {
    uint64_t applied = 0;
    uint64_t commit = 0;

    const std::string path = RaftAppliedPath();
    FILE* fp = fopen(path.c_str(), "rb");
    if (fp) {
        char raw[16];
        const size_t got = fread(raw, 1, sizeof(raw), fp);
        fclose(fp);
        // Exactly two fixed64 fields. Anything else is a torn or foreign file
        // and must not be trusted.
        if (got == sizeof(raw)) {
            size_t off = 0;
            if (ReadFixed64(raw, sizeof(raw), off, &applied)) {
                off += 8;
                ReadFixed64(raw, sizeof(raw), off, &commit);
            }
        }
    }

    // Compaction only drops entries whose effects are covered by an installed
    // snapshot, so the state machine already holds everything below the base.
    const uint64_t floor = std::max(log_base_, last_snapshot_index_);
    if (applied < floor) applied = floor;
    if (commit < applied) commit = applied;

    const uint64_t last = LastLogIndex();
    if (applied > last) applied = last;
    if (commit > last) commit = last;
    if (commit < applied) commit = applied;

    last_applied_ = applied;
    commit_index_ = commit;
}

Status Raft::SavePersistentState() {
    if (!opts_.enable_raft) return Status::OK();

    // 持久化格式：
    // current_term(8) | voted_for(8) | last_snapshot_index(8) | last_snapshot_term(8)
    // | log_count(4) | [entry_size(4) + entry_data] * log_count
    // | config_version(8) | config_len(4) | config_data      ← 新增（可选尾段）
    std::string buf;
    raft_encoding::PutFixed64(&buf, current_term_);
    raft_encoding::PutFixed64(&buf, voted_for_);
    raft_encoding::PutFixed64(&buf, last_snapshot_index_);
    raft_encoding::PutFixed64(&buf, last_snapshot_term_);

    uint32_t log_count = static_cast<uint32_t>(log_.size());
    raft_encoding::PutFixed32(&buf, log_count);
    for (const auto& entry : log_) {
        auto serialized = entry.Serialize();
        raft_encoding::PutFixed32(&buf, static_cast<uint32_t>(serialized.size()));
        buf.append(serialized);
    }

    // configuration_ 必须落盘（audit R4 后续）：kConfChange 条目会被日志压缩
    // 掉，压缩后日志里不再有任何记录能重新推导当前配置。不落盘的话，一次
    // 成员变更 + 压缩 + 重启会让集群悄悄回退到启动时的 opts_.peers 成员表。
    // 尾段格式：config_version(8) | config_len(4) | config_data（老文件没有
    // 这段，加载端按缺失处理，向后兼容）。
    std::string config_blob = configuration_.Serialize();
    raft_encoding::PutFixed64(&buf, config_version_);
    raft_encoding::PutFixed32(&buf, static_cast<uint32_t>(config_blob.size()));
    buf.append(config_blob);

    // 原子写入：先写临时文件，再 rename
    std::string path = RaftStatePath();
    std::string tmp_path = path + ".tmp";
    {
        FILE* fp = fopen(tmp_path.c_str(), "wb");
        if (!fp) return Status::IOError("cannot write raft state");
        size_t written = fwrite(buf.data(), 1, buf.size(), fp);
        // Flush to the OS before the rename (audit R5): the atomic swap only
        // guarantees the name lands atomically, not the bytes. A crash between
        // rename and writeback would otherwise restore an empty/stale state
        // file — exactly the "term/vote silently lost" failure this write path
        // exists to prevent.
        if (written == buf.size() && fflush(fp) != 0) written = 0;
        int fd = fileno(fp);
        if (written == buf.size()) {
#ifdef _WIN32
            if (_commit(fd) != 0) written = 0;
#else
            if (::fsync(fd) != 0) written = 0;
#endif
        }
        fclose(fp);
        if (written != buf.size()) {
            std::remove(tmp_path.c_str());
            return Status::IOError("short write to raft state");
        }
    }
    // Atomic replace: platform_rename(), not std::rename(). MSVC's rename()
    // fails with EEXIST when the target exists, so the first save would be the
    // last one -- every later term/vote/log update would be silently discarded
    // (see docs/缺陷修复方案.md F-2).
    if (platform_rename(tmp_path.c_str(), path.c_str()) != 0) {
        std::remove(tmp_path.c_str());
        return Status::IOError("cannot atomically replace raft state");
    }
    return Status::OK();
}

Status Raft::LoadPersistentState(const std::string& db_path) {
    if (!opts_.enable_raft) return Status::OK();
    db_path_ = db_path;

    std::string path = RaftStatePath();
    FILE* fp = fopen(path.c_str(), "rb");
    if (!fp) {
        // 文件不存在：首次启动，使用初始状态
        return Status::OK();
    }

    // 获取文件大小
    fseek(fp, 0, SEEK_END);
    long file_size = ftell(fp);
    rewind(fp);
    if (file_size <= 0) { fclose(fp); return Status::OK(); }

    std::string buf(static_cast<size_t>(file_size), '\0');
    size_t read_bytes = fread(&buf[0], 1, static_cast<size_t>(file_size), fp);
    fclose(fp);
    if (read_bytes != static_cast<size_t>(file_size)) {
        return Status::Corruption("failed to read raft state");
    }

    Slice slice(buf);
    size_t off = 0;
    // Bounds-checked decode (audit R2): a corrupted state file must be rejected
    // as Corruption, not silently parsed into a garbled log. The raw GetFixed*
    // helpers index without validation, so every field is checked here first.
    auto need = [&](size_t n) { return buf.size() - off >= n; };
    auto rd64 = [&]() -> uint64_t {
        uint64_t v = 0;
        ReadFixed64(buf.data(), buf.size(), off, &v);
        off += 8;
        return v;
    };
    auto rd32 = [&]() -> uint32_t {
        uint32_t v = 0;
        ReadFixed32(buf.data(), buf.size(), off, &v);
        off += 4;
        return v;
    };

    if (!need(8 + 8 + 8 + 8 + 4)) {
        fclose(fp);
        return Status::Corruption("raft state file too short");
    }
    current_term_ = rd64();
    voted_for_ = rd64();
    /* last_snapshot_index = */ rd64();
    /* last_snapshot_term = */ rd64();

    uint32_t log_count = rd32();
    log_.clear();
    log_base_ = 0;
    for (uint32_t i = 0; i < log_count; ++i) {
        if (!need(4)) {
            RAFT_LOG("Corrupt raft state: truncated entry length at entry %u", i);
            log_.clear();
            log_base_ = 0;
            break;
        }
        uint32_t entry_size = rd32();
        if (!need(entry_size)) {
            RAFT_LOG("Corrupt raft state: entry %u length %u runs past EOF (%zu left)",
                     i, entry_size, buf.size() - off);
            log_.clear();
            log_base_ = 0;
            break;
        }
        RaftLogEntry entry;
        // The entry bytes start at `off` (just past the 4-byte length prefix),
        // not at the beginning of the file — pass the correct pointer so the
        // decoder reads THIS entry, not the state-file header.
        if (!RaftLogEntry::TryDeserialize(buf.data() + off, entry_size, &entry,
                                          entry_size)) {
            RAFT_LOG("Corrupt raft state: malformed entry %u", i);
            log_.clear();
            log_base_ = 0;
            break;
        }
        off += entry_size;
        log_.push_back(std::move(entry));
    }

    if (log_.empty()) {
        RaftLogEntry dummy;
        dummy.index = 0;
        dummy.term = 0;
        dummy.type = RaftEntryType::kNoOp;
        log_.push_back(dummy);
        log_base_ = 0;
    } else {
        // log_[i] holds absolute index log_base_ + i, so the base is derivable
        // from the last entry. Old state files (written before compaction kept a
        // base) end at index size-1 and correctly derive base 0.
        log_base_ = log_.back().index - (log_.size() - 1);
        if (log_[0].index != log_base_) {
            // Entries are not evenly spaced -- the file is inconsistent.
            RAFT_LOG("Corrupt raft log: first entry index %lu but base %lu",
                     log_[0].index, log_base_);
            log_.clear();
            RaftLogEntry dummy;
            dummy.index = 0;
            dummy.term = 0;
            dummy.type = RaftEntryType::kNoOp;
            log_.push_back(dummy);
            log_base_ = 0;
        }
    }

    // Optional trailing configuration section (audit R4 follow-up). New files
    // carry config_version(8) | config_len(4) | config_data; files written
    // before this existed simply end after the log, in which case
    // persisted_config_ stays false and Initialize() falls back to seeding
    // from opts_.peers. A present-but-corrupt config section is rejected
    // loudly rather than silently reverted to the startup membership.
    persisted_config_ = false;
    if (need(8 + 4)) {
        uint64_t cfg_version = rd64();
        uint32_t cfg_len = rd32();
        if (need(cfg_len)) {
            RaftConfiguration restored;
            std::string cfg_blob(buf.data() + off, cfg_len);
            if (RaftConfiguration::Deserialize(cfg_blob, &restored)) {
                configuration_ = restored;
                config_version_ = cfg_version;
                persisted_config_ = true;
                RAFT_LOG("Restored persisted configuration: version=%llu "
                         "voters=%zu new_voters=%zu joint=%d",
                         (unsigned long long)config_version_,
                         configuration_.voters.size(),
                         configuration_.new_voters.size(),
                         (int)configuration_.IsJointConsensus());
            } else {
                RAFT_LOG("Corrupt persisted configuration section (version=%llu, "
                         "%u bytes): falling back to opts_.peers seed",
                         (unsigned long long)cfg_version, cfg_len);
            }
        } else {
            RAFT_LOG("Truncated persisted configuration section (%u bytes declared, "
                     "%zu left): falling back to opts_.peers seed",
                     cfg_len, buf.size() - off);
        }
    }

    // The state file's snapshot fields were historically hardcoded to 0, so the
    // payload file is what actually restores the baseline after a restart.
    LoadSnapshotData();

    // Restore the apply watermark LAST: it is clamped against the log base and
    // the snapshot baseline, both of which are only known now. A state file
    // that does not exist at all (first start, or an operator wiping the node's
    // raft state) deliberately skips this — a watermark from a different log
    // must never be paired with a fresh one.
    LoadAppliedState();

    return Status::OK();
}

// ═══════════════════════════════════════════════════
// 快照管理 (Phase C)
// ═══════════════════════════════════════════════════

bool Raft::TriggerSnapshot() {
    std::lock_guard<std::mutex> lock(mu_);

    if (last_applied_ == 0) {
        RAFT_DEBUG("Cannot trigger snapshot: no applied entries");
        return false;
    }
    if (last_snapshot_index_ >= last_applied_) {
        RAFT_DEBUG("Snapshot already up-to-date: %lu", last_snapshot_index_);
        return true;
    }

    uint64_t snap_index = last_applied_;
    uint64_t snap_term = GetLogEntry(snap_index).term;

    // 从状态机获取快照数据
    std::string snap_data;
    if (state_machine_) {
        snap_data = state_machine_->TakeSnapshot();
    }
    if (snap_data.empty()) {
        // The state machine cannot produce a snapshot.
        //
        // Compacting anyway would discard the ONLY copy of every committed entry
        // below snap_index: followers that fell behind could no longer be caught
        // up, and InstallSnapshot would hand them a placeholder instead of real
        // state. The previous code substituted a fake "snapshot_at_<index>"
        // string and compacted anyway, which is a silent divergence path.
        //
        // Keeping the log is strictly better: the cluster stays correct and only
        // the leader's memory/disk grows. A real TakeSnapshot/ApplySnapshot
        // implementation is required to fix this properly
        // (see docs/缺陷修复方案.md, Phase 2.2).
        RAFT_LOG("State machine produced an empty snapshot; refusing to compact "
                 "log (snapshot_index=%lu, log_size=%zu)",
                 snap_index, log_.size());
        return false;
    }

    const uint64_t prev_snap_index = last_snapshot_index_;
    const uint64_t prev_snap_term = last_snapshot_term_;
    std::string prev_snap_data;
    {
        std::lock_guard<std::mutex> snap_lock(snapshot_mutex_);
        prev_snap_data = snapshot_data_;
    }

    last_snapshot_index_ = snap_index;
    last_snapshot_term_ = snap_term;

    {
        std::lock_guard<std::mutex> snap_lock(snapshot_mutex_);
        snapshot_data_ = snap_data;
    }

    // Persist the payload BEFORE compacting. If we crash after this point the
    // log on disk is still the full log, and the snapshot file's baseline still
    // matches it; the other order would leave a payload with no baseline.
    //
    // A failed write must abort the snapshot entirely. Compacting after it would
    // discard committed entries whose only surviving copy is the payload we
    // just failed to store — the exact failure mode F-10 was about.
    Status persisted = SaveSnapshotData();
    if (!persisted.ok()) {
        RAFT_LOG("Refusing to compact log: snapshot could not be persisted (%s)",
                 persisted.ToString().c_str());
        last_snapshot_index_ = prev_snap_index;
        last_snapshot_term_ = prev_snap_term;
        {
            std::lock_guard<std::mutex> snap_lock(snapshot_mutex_);
            snapshot_data_ = prev_snap_data;
        }
        return false;
    }

    // 压缩日志
    CompactLog(snap_index);

    RAFT_LOG("Snapshot generated: index=%lu, term=%lu, log_size=%zu",
             snap_index, snap_term, log_.size());

    SavePersistentState();
    return true;
}

void Raft::CompactLog(uint64_t snap_index) {
    const size_t pos = LogPos(snap_index);
    if (snap_index == 0 || pos == kNoPos) return;

    // Keep exactly the base entry at snap_index. Everything below it now lives
    // only inside the snapshot, so dropping it is the whole point of
    // compaction -- and keeping the entry itself lets AppendEntries still match
    // prev_log_index == last_snapshot_index_.
    RaftLogEntry base = std::move(log_[pos]);
    log_.clear();
    log_.push_back(std::move(base));
    log_base_ = snap_index;

    RAFT_DEBUG("Log compacted: snap_index=%lu, live entries=%zu",
               snap_index, log_.size());
}

// Entries still on this node: everything below the snapshot baseline is either
// absent or a compacted-away placeholder and can never be served, so it must not
// count towards the compaction threshold or the reported log size.
size_t Raft::LiveLogSize() const {
    return log_.size();
}

void Raft::CheckAndCompactLog() {
    std::unique_lock<std::mutex> lock(mu_);
    // Followers inherit the leader's baseline through InstallSnapshot. A
    // follower that compacted on its own would drop entries its leader may
    // still need to ship to a third node.
    if (role_ != RaftRole::kLeader) return;
    const size_t live = LiveLogSize();
    if (live > snapshot_threshold_) {
        RAFT_LOG("Log size %zu exceeds threshold %lu, triggering snapshot",
                 live, snapshot_threshold_);
        lock.unlock();
        TriggerSnapshot();
    }
}

void Raft::SendSnapshotToFollower(uint64_t follower_id) {
    uint64_t term = 0;
    uint64_t leader_id = 0;
    uint64_t snap_index = 0;
    uint64_t snap_term = 0;
    std::string data;
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (role_ != RaftRole::kLeader) return;
        term = current_term_;
        leader_id = opts_.node_id;
        snap_index = last_snapshot_index_;
        snap_term = last_snapshot_term_;
        {
            std::lock_guard<std::mutex> snap_lock(snapshot_mutex_);
            data = snapshot_data_;
        }
        // Nothing to ship yet: the follower will have to be walked forward
        // through the log instead.
        if (data.empty()) return;
    }

    const uint64_t total = data.size();

    // Small snapshots still go out as a single InstallSnapshot: one round trip,
    // and it keeps the well-exercised single-message path in use.
    if (total <= opts_.snapshot_chunk_size) {
        InstallSnapshotRequest req;
        req.term = term;
        req.leader_id = leader_id;
        req.last_included_index = snap_index;
        req.last_included_term = snap_term;
        req.data = data;

        auto resp = rpc_->SendInstallSnapshot(follower_id, req);

        std::lock_guard<std::mutex> lock(mu_);
        if (role_ != RaftRole::kLeader) return;
        if (resp.term > current_term_) {
            BecomeFollower(resp.term);
            return;
        }
        if (!resp.success) return;
        snapshot_sends_.erase(follower_id);
        // next_index_/match_index_ are indexed by peer_slot_ (the configuration's
        // voters in id order), NOT by the position in opts_.peers. Walking
        // opts_.peers wrote another node's progress whenever the startup peer
        // list was not id-ordered, and never advanced a node that a config
        // change added (it is not in opts_.peers at all) — the leader then
        // re-shipped the same snapshot on every tick, forever.
        auto slot_it = peer_slot_.find(follower_id);
        if (slot_it != peer_slot_.end()) {
            next_index_[slot_it->second] = snap_index + 1;
            match_index_[slot_it->second] = snap_index;
        } else {
            RAFT_WARN("Snapshot installed on follower %llu, which has no "
                      "replication slot; it will be asked for the snapshot again",
                      (unsigned long long)follower_id);
        }
        RAFT_LOG("Installed snapshot on follower %lu up to index %lu",
                 follower_id, snap_index);
        return;
    }

    // Large snapshot: push bounded chunks per call so the replication thread is
    // not monopolised for the duration of the transfer. Progress is kept per
    // peer and resumed where it stopped.
    size_t budget = opts_.snapshot_send_budget;
    if (budget == 0) budget = opts_.snapshot_chunk_size;

    for (;;) {
        uint64_t sent = 0;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (role_ != RaftRole::kLeader) return;
            if (current_term_ != term) return;
            auto& st = snapshot_sends_[follower_id];
            // A newer snapshot (or a leadership change) invalidates progress.
            if (st.last_included_index != snap_index ||
                st.last_included_term != snap_term || st.total_size != total) {
                st = SnapshotSendState();
                st.last_included_index = snap_index;
                st.last_included_term = snap_term;
                st.total_size = total;
                st.sent = 0;
            }
            sent = st.sent;
        }

        if (sent >= total) {
            // Everything acknowledged; wait for the follower's completion
            // signal before advancing next_index_ (below).
            std::lock_guard<std::mutex> lock(mu_);
            snapshot_sends_.erase(follower_id);
            // Same slot discipline as the single-message path above.
            auto slot_it = peer_slot_.find(follower_id);
            if (slot_it != peer_slot_.end()) {
                next_index_[slot_it->second] = snap_index + 1;
                match_index_[slot_it->second] = snap_index;
            } else {
                RAFT_WARN("Snapshot installed on follower %llu, which has no "
                          "replication slot; it will be asked for the snapshot again",
                          (unsigned long long)follower_id);
            }
            RAFT_LOG("Installed snapshot on follower %lu up to index %lu",
                     follower_id, snap_index);
            return;
        }

        const size_t take = std::min(opts_.snapshot_chunk_size,
                                     static_cast<size_t>(total - sent));
        InstallSnapshotChunkRequest req;
        req.term = term;
        req.leader_id = leader_id;
        req.last_included_index = snap_index;
        req.last_included_term = snap_term;
        req.chunk_offset = sent;
        req.total_size = total;
        req.is_last = (sent + take >= total);
        req.data = data.substr(static_cast<size_t>(sent), take);

        auto resp = rpc_->SendInstallSnapshotChunk(follower_id, req);

        {
            std::lock_guard<std::mutex> lock(mu_);
            if (role_ != RaftRole::kLeader) return;
            if (resp.term > current_term_) {
                BecomeFollower(resp.term);
                return;
            }
            if (resp.rejected) {
                // Forget progress so the next call restarts from zero rather
                // than resuming into a gap the follower will refuse again.
                snapshot_sends_.erase(follower_id);
                return;
            }
            if (resp.accepted_len <= sent) {
                // No forward progress: the follower is stuck or lying about
                // what it holds. Stop and retry from scratch next tick.
                if (resp.accepted_len < sent) snapshot_sends_.erase(follower_id);
                return;
            }
            snapshot_sends_[follower_id].sent = resp.accepted_len;
        }

        if (budget <= take) break;  // budget for this tick is spent
        budget -= take;
    }
}

std::string Raft::GetSnapshotData() const {
    std::lock_guard<std::mutex> snap_lock(snapshot_mutex_);
    return snapshot_data_;
}

// ═══════════════════════════════════════════════════
// 统计
// ═══════════════════════════════════════════════════

Raft::Stats Raft::GetStats() const {
    std::lock_guard<std::mutex> lock(mu_);
    Stats stats;
    stats.current_term = current_term_;
    stats.commit_index = commit_index_;
    stats.last_applied = last_applied_;
    stats.log_count = static_cast<uint64_t>(LiveLogSize());
    stats.role = role_;
    stats.leader_id = leader_id_;
    return stats;
}

// ═══════════════════════════════════════════════════
// 成员变更 (Joint Consensus，论文 §6)
// ═══════════════════════════════════════════════════

RaftConfiguration Raft::GetConfiguration() const {
    std::lock_guard<std::mutex> lock(mu_);
    return configuration_;
}

bool Raft::IsMajority(int count) const {
    // configuration_ is the source of truth; opts_.peers is only its seed.
    std::lock_guard<std::mutex> lock(mu_);
    return configuration_.IsMajority(static_cast<uint32_t>(count));
}

// All voters in the current configuration (joint period = voters ∪ new_voters).
std::vector<uint64_t> Raft::CurrentVoters() const {
    std::vector<uint64_t> out;
    for (uint64_t id : configuration_.voters) out.push_back(id);
    for (uint64_t id : configuration_.new_voters) {
        if (configuration_.voters.count(id) == 0) out.push_back(id);
    }
    return out;
}

// Majority threshold for the current (single) configuration. During a joint
// period this returns 0 — callers must use OldMajorityThreshold() and
// NewMajorityThreshold() with IsJointMajority() instead.
uint64_t Raft::CurrentMajorityThreshold() const {
    if (configuration_.IsJointConsensus()) return 0;
    return configuration_.voters.size() / 2 + 1;
}

uint64_t Raft::OldMajorityThreshold() const {
    return configuration_.voters.size() / 2 + 1;
}

uint64_t Raft::NewMajorityThreshold() const {
    if (configuration_.new_voters.empty()) {
        return configuration_.voters.size() / 2 + 1;
    }
    return configuration_.new_voters.size() / 2 + 1;
}

// Assign next_index_/match_index_ slots for every voter in the configuration.
// Called after Initialize and after every applied config change. Removed
// nodes keep their slot (harmless; they are simply no longer iterated as
// voters); new nodes append a slot. Slot recycling is deferred — a cluster
// that churns membership heavily would want it, but correctness does not
// depend on it.
void Raft::EnsurePeerSlots() {
    for (uint64_t id : CurrentVoters()) {
        if (peer_slot_.count(id) == 0) {
            peer_slot_[id] = next_index_.size();
            next_index_.push_back(1);
            match_index_.push_back(0);
        }
    }
}

// Apply one committed kConfChange entry. Called from ApplyCommitted under
// mu_. The payload is a RaftConfiguration::Serialize() string; the entry's
// position in the log is what orders the change, so every node reaches the
// same configuration in the same order.
void Raft::ApplyConfigEntry(const RaftLogEntry& entry) {
    RaftConfiguration next;
    if (!RaftConfiguration::Deserialize(entry.data, &next)) {
        RAFT_LOG("Corrupt kConfChange entry at index %lu: cannot parse payload",
                 entry.index);
        return;  // keep the current configuration; a corrupt entry must not
                 // silently reset membership
    }
    configuration_ = next;
    config_version_++;
    persisted_config_ = true;  // a live configuration now exists; it must
                               // survive restarts via SavePersistentState
    conf_change_in_progress_ = false;
    EnsurePeerSlots();
    commit_cv_.notify_all();  // wake WaitForConfiguration
    RAFT_LOG("Applied config change at index %lu (version %llu): voters=%zu "
             "new_voters=%zu joint=%d",
             entry.index, (unsigned long long)config_version_,
             configuration_.voters.size(), configuration_.new_voters.size(),
             (int)configuration_.IsJointConsensus());
}

// Propose a membership change. Two-phase joint consensus:
//   phase 1: C_old -> C_joint   (commit needs old majority AND new majority)
//   phase 2: C_joint -> C_new   (commit needs new majority)
// Both phases are replicated as kConfChange log entries; the configuration
// flips atomically at apply time on every node.
//
// Caller must be the leader. Returns false if not leader, arguments are
// invalid (empty add+remove, duplicate IDs, removing a non-voter), or a
// change is already in flight (paper §6 allows at most one at a time).
bool Raft::ProposeConfChange(const std::vector<uint64_t>& add_peers,
                             const std::vector<uint64_t>& remove_peers,
                             int timeout_ms) {
    std::unique_lock<std::mutex> lock(mu_);
    if (role_ != RaftRole::kLeader) {
        RAFT_WARN("ProposeConfChange called on non-leader node %lu",
                  opts_.node_id);
        return false;
    }
    if (conf_change_in_progress_) {
        RAFT_WARN("ProposeConfChange rejected: a change is already in flight");
        return false;
    }
    if (add_peers.empty() && remove_peers.empty()) {
        return false;  // nothing to do
    }

    // Build the target configuration: (current voters - remove) ∪ add.
    std::set<uint64_t> new_voters = configuration_.voters;
    for (uint64_t id : remove_peers) {
        if (new_voters.erase(id) == 0) {
            RAFT_WARN("ProposeConfChange: cannot remove node %llu (not a voter)",
                      (unsigned long long)id);
            return false;
        }
    }
    for (uint64_t id : add_peers) {
        if (!new_voters.insert(id).second) {
            RAFT_WARN("ProposeConfChange: node %llu already a voter",
                      (unsigned long long)id);
            return false;
        }
    }
    if (new_voters.empty()) {
        return false;  // never allow an empty cluster
    }

    // Phase 1: C_old -> C_joint.
    //
    // The two phases are submitted SERIALLY, not back-to-back (paper §6 /
    // dissertation §4.1). Appending both entries at once would let
    // AdvanceCommitIndex evaluate the final entry while configuration_ is
    // still C_old: the joint-majority rule keys off configuration_.IsJoint-
    // Consensus(), which only flips when the joint entry is APPLIED, so the
    // final entry could be committed under the OLD majority rule before the
    // joint configuration ever took effect — bypassing the dual-majority
    // protection entirely. Serial submission guarantees the joint entry is
    // committed AND applied (configuration_ is now joint) before the final
    // entry exists in the log.
    RaftConfiguration joint;
    joint.voters = configuration_.voters;
    joint.new_voters = new_voters;

    RaftLogEntry e1;
    e1.index = GetLastLogIndex() + 1;
    e1.term = current_term_;
    e1.type = RaftEntryType::kConfChange;
    e1.data = joint.Serialize();
    log_.push_back(e1);
    conf_change_in_progress_ = true;
    SavePersistentState();
    const uint64_t joint_idx = e1.index;
    const uint64_t joint_version_target = config_version_ + 1;
    lock.unlock();

    // Wait for the joint entry to be committed AND applied. Only then is
    // configuration_ actually joint, which is what makes the final entry
    // committable under the dual-majority rule.
    bool joint_done = false;
    if (timeout_ms <= 0) timeout_ms = 10000;
    {
        std::unique_lock<std::mutex> wl(mu_);
        joint_done = commit_cv_.wait_for(wl, std::chrono::milliseconds(timeout_ms),
                                         [&]() {
            return config_version_ >= joint_version_target ||
                   role_ != RaftRole::kLeader;
        });
        if (joint_done && config_version_ < joint_version_target) joint_done = false;
    }
    if (!joint_done) {
        RAFT_WARN("ProposeConfChange: joint entry not committed in time "
                  "(joint_idx=%llu); aborting before submitting the final entry",
                  (unsigned long long)joint_idx);
        std::lock_guard<std::mutex> lg(mu_);
        conf_change_in_progress_ = false;  // allow a retry
        return false;
    }

    // Phase 2: C_joint -> C_new. Appended only AFTER the joint configuration
    // is in effect, so AdvanceCommitIndex evaluates it under the joint
    // (dual-majority) rule.
    std::unique_lock<std::mutex> lg(mu_);
    if (role_ != RaftRole::kLeader) {
        // Lost leadership between phases: the joint entry is committed, but
        // we must not append the final entry from a stale term. The next
        // leader will drive the change to completion from the log.
        conf_change_in_progress_ = false;
        return false;
    }
    if (conf_change_in_progress_ && configuration_.IsJointConsensus()) {
        // Another leader (or a retry after a term change) already drove the
        // joint phase to completion and possibly the final phase too. Do not
        // append a second final entry on top of a configuration that has
        // already moved past the joint we proposed — that would desynchronise
        // the log from the configuration history.
        lg.unlock();
        RAFT_WARN("ProposeConfChange: configuration already advanced past the "
                  "joint phase (version=%llu); abandoning duplicate final entry",
                  (unsigned long long)config_version_);
        return false;
    }
    RaftConfiguration final_cfg;
    final_cfg.voters = new_voters;  // new_voters empty -> single config

    RaftLogEntry e2;
    e2.index = GetLastLogIndex() + 1;
    e2.term = current_term_;
    e2.type = RaftEntryType::kConfChange;
    e2.data = final_cfg.Serialize();
    log_.push_back(e2);
    SavePersistentState();
    const uint64_t final_idx = e2.index;
    const uint64_t final_version_target = config_version_ + 1;
    lg.unlock();

    // Wait for the final entry to be committed AND applied (configuration
    // flipped out of joint to C_new).
    bool done = false;
    {
        std::unique_lock<std::mutex> wl(mu_);
        done = commit_cv_.wait_for(wl, std::chrono::milliseconds(timeout_ms),
                                   [&]() {
            return config_version_ >= final_version_target ||
                   role_ != RaftRole::kLeader;
        });
        if (done && config_version_ < final_version_target) done = false;
    }
    if (!done) {
        RAFT_WARN("ProposeConfChange timed out waiting for config change "
                  "(joint_idx=%llu final_idx=%llu)",
                  (unsigned long long)joint_idx, (unsigned long long)final_idx);
        // Clear the in-progress guard on timeout OR leadership loss (audit
        // follow-up). The final entry may still commit later (the log is
        // durable), but leaving the flag set would block every future
        // ProposeConfChange on this leader until it steps down and re-elects.
        // The next leader drives the change to completion from the log
        // regardless; this node simply allows a retry of a NEW change instead
        // of wedging.
        std::lock_guard<std::mutex> lg(mu_);
        conf_change_in_progress_ = false;
    }
    return done;
}

bool Raft::WaitForConfiguration(int timeout_ms) {
    std::unique_lock<std::mutex> lock(mu_);
    uint64_t target = config_version_ + 1;
    if (timeout_ms <= 0) timeout_ms = 10000;
    return commit_cv_.wait_for(lock, std::chrono::milliseconds(timeout_ms),
                               [&]() { return config_version_ >= target; });
}

// ─── 历史备注 ───
//
// AddPeer/RemovePeer/ApplyConfigChange were removed (audit R4): they appended
// kConfChange entries to the log but never updated `configuration_` or
// `opts_.peers`, and ApplyCommitted() ignored kConfChange entirely — every
// majority calculation stayed pinned to the static peer list, so a caller that
// actually used them would desynchronise cluster membership from the log
// permanently. They have been replaced by ProposeConfChange above, which
// implements real joint consensus: the configuration lives in the log, is
// applied atomically at commit time (ApplyConfigEntry), and every majority
// computation consults configuration_ (CurrentVoters / *MajorityThreshold).

} // namespace lightkv
