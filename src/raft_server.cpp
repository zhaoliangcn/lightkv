#include "lightkv/raft_server.h"
#include "lightkv/raft.h"
#include "lightkv/encoding.h"
#include "lightkv/platform.h"

#include <cstring>
#include <sstream>
#include <chrono>
#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace lightkv {

// Defined here because the recv helpers that honour it are static.
// Thread-local (audit M5): concurrent callers with different timeouts used to
// race on a single static, each silently inheriting another's budget.
int& RaftServer::RecvTimeoutRef() {
    static thread_local int timeout_ms = 5000;
    return timeout_ms;
}

// ══════════════════════════════════════════════════════════
// 网络 IO 辅助函数（非类成员，仅内部使用）
// ══════════════════════════════════════════════════════════

int RaftServer::Connect(const std::string& host, uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    inet_pton(AF_INET, host.c_str(), &addr.sin_addr);

    // 设置连接超时
    struct timeval tv;
    tv.tv_sec = 2;
    tv.tv_usec = 0;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&tv), sizeof(tv));

    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&tv), sizeof(tv));

    if (::connect(fd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        socket_close(fd);
        return -1;
    }

    return fd;
}

bool RaftServer::SendAll(int fd, const std::string& data) {
    size_t remaining = data.size();
    const char* ptr = data.data();
    while (remaining > 0) {
        ssize_t n = ::send(fd, ptr, remaining, 0);
        if (n <= 0) return false;
        ptr += n;
        remaining -= static_cast<size_t>(n);
    }
    return true;
}

bool RaftServer::RecvExact(int fd, char* buf, size_t len) {
    // Deadline-based rather than per-call: a single recv() may return a partial
    // read, and giving each call its own timeout would let a slow-but-alive peer
    // exceed the budget indefinitely.
    //
    // This previously had no timeout at all, so a peer that accepted a
    // connection and then went silent would block the caller's thread forever.
    // The replication thread calls into here once per heartbeat, so that is a
    // permanent wedge of snapshot delivery, not a transient delay.
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(RecvTimeoutRef());
    while (len > 0) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) return false;
        const auto remaining =
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now)
                .count();

        // poll() so we honour the deadline; the socket is blocking, so a plain
        // recv() would sit in the kernel past it.
#ifdef _WIN32
        WSAPOLLFD pfd{};
        pfd.fd = static_cast<SOCKET>(fd);
        pfd.events = POLLIN;
        const int ready = ::WSAPoll(&pfd, 1, static_cast<int>(remaining > 0 ? remaining : 1));
#else
        struct pollfd pfd {};
        pfd.fd = fd;
        pfd.events = POLLIN;
        const int ready = ::poll(&pfd, 1, static_cast<int>(remaining > 0 ? remaining : 1));
#endif
        if (ready <= 0) return false;  // timeout (0) or error (<0)

        const ssize_t n = ::recv(fd, buf, len, 0);
        if (n <= 0) return false;
        buf += n;
        len -= static_cast<size_t>(n);
    }
    return true;
}

bool RaftServer::RecvResponse(int fd, std::string* out, int /*timeout_ms*/) {
    // 先读取 4 字节的消息长度（网络序）
    char len_buf[4];
    if (!RecvExact(fd, len_buf, 4)) return false;

    uint32_t msg_len = 0;
    for (int i = 0; i < 4; ++i) {
        msg_len = (msg_len << 8) | static_cast<uint8_t>(len_buf[i]);
    }

    if (msg_len == 0 || msg_len > 1024 * 1024) return false;  // sanity: max 1MB

    out->resize(msg_len);
    if (!RecvExact(fd, &(*out)[0], msg_len)) return false;

    return true;
}

// ══════════════════════════════════════════════════════════
// 序列化/反序列化
// ══════════════════════════════════════════════════════════

std::string RaftServer::SerializeAppendEntries(const AppendEntriesRequest& req) {
    std::string buf;
    // Format: term(8) | leader_id(8) | prev_log_idx(8) | prev_log_term(8)
    //         | leader_commit(8) | entry_count(4) | [entry_data] * entry_count
    auto put64 = [&](uint64_t v) {
        for (int i = 7; i >= 0; --i) buf.push_back(static_cast<char>((v >> (i * 8)) & 0xff));
    };
    auto put32 = [&](uint32_t v) {
        for (int i = 3; i >= 0; --i) buf.push_back(static_cast<char>((v >> (i * 8)) & 0xff));
    };

    put64(req.term);
    put64(req.leader_id);
    put64(req.prev_log_index);
    put64(req.prev_log_term);
    put64(req.leader_commit);
    put32(static_cast<uint32_t>(req.entries.size()));

    for (const auto& entry : req.entries) {
        std::string entry_data = entry.Serialize();
        put32(static_cast<uint32_t>(entry_data.size()));
        buf.append(entry_data);
    }

    return buf;
}

bool RaftServer::DeserializeAppendEntries(const Slice& data, AppendEntriesRequest* out) {
    if (!out) return false;
    // Bounds-checked decode (audit R2): every length field is validated against
    // the remaining buffer before it is consumed. A truncated or hostile message
    // must fail here, not walk off the end of the buffer.
    out->entries.clear();
    size_t off = 0;
    auto need = [&](size_t n) { return data.size() - off >= n; };

    uint64_t v64[5];
    if (!need(40)) return false;
    for (int i = 0; i < 5; ++i) {
        v64[i] = 0;
        // Big-endian read: data[off] is the MOST significant byte, matching
        // SerializeAppendEntries' put64 which emits the high byte first.
        for (int b = 0; b < 8; ++b) {
            v64[i] |= static_cast<uint64_t>(static_cast<uint8_t>(data.data()[off + b]))
                      << ((7 - b) * 8);
        }
        off += 8;
    }
    out->term = v64[0];
    out->leader_id = v64[1];
    out->prev_log_index = v64[2];
    out->prev_log_term = v64[3];
    out->leader_commit = v64[4];

    if (!need(4)) return false;
    uint32_t entry_count = 0;
    for (int b = 0; b < 4; ++b) {
        entry_count |= static_cast<uint32_t>(static_cast<uint8_t>(data.data()[off + b]))
                       << ((3 - b) * 8);
    }
    off += 4;

    // A legitimate AppendEntries carries at most max_log_entries_per_append
    // entries; refuse absurd counts instead of looping over a forged one.
    if (entry_count > 65536) return false;
    out->entries.reserve(std::min<size_t>(entry_count, 1024));

    for (uint32_t i = 0; i < entry_count; ++i) {
        if (!need(4)) return false;
        uint32_t entry_len = 0;
        // Big-endian read, matching the put32 length prefix above.
        for (int b = 0; b < 4; ++b) {
            entry_len |= static_cast<uint32_t>(static_cast<uint8_t>(data.data()[off + b]))
                         << ((3 - b) * 8);
        }
        off += 4;
        if (!need(entry_len)) return false;
        RaftLogEntry entry;
        // The entry bytes start at `off` (just past its 4-byte length prefix),
        // not at the beginning of the wire message — pass the correct pointer
        // so the decoder reads THIS entry, not the AppendEntries header.
        if (!RaftLogEntry::TryDeserialize(data.data() + off, entry_len, &entry,
                                          entry_len))
            return false;
        off += entry_len;
        out->entries.push_back(std::move(entry));
    }
    return true;
}

std::string RaftServer::SerializeAppendEntriesResp(const AppendEntriesResponse& resp) {
    std::string buf;
    auto put64 = [&](uint64_t v) {
        for (int i = 7; i >= 0; --i) buf.push_back(static_cast<char>((v >> (i * 8)) & 0xff));
    };
    put64(resp.term);
    buf.push_back(resp.success ? 1 : 0);
    put64(resp.conflict_term);
    put64(resp.conflict_index);
    return buf;
}

bool RaftServer::DeserializeAppendEntriesResp(const Slice& data, AppendEntriesResponse* out) {
    if (!out) return false;
    // Bounds-checked (audit R2): term(8) + success(1) + conflict_term(8) +
    // conflict_index(8) = 25 bytes minimum.
    if (data.size() < 25) return false;
    size_t off = 0;
    // Big-endian read: data[off] is the MOST significant byte, matching
    // SerializeAppendEntriesResp's put64 (high byte first).
    auto get64 = [&]() -> uint64_t {
        uint64_t v = 0;
        for (int b = 0; b < 8; ++b) {
            v |= static_cast<uint64_t>(static_cast<uint8_t>(data.data()[off + b]))
                 << ((7 - b) * 8);
        }
        off += 8;
        return v;
    };
    out->term = get64();
    out->success = (data.data()[off++] != 0);
    out->conflict_term = get64();
    out->conflict_index = get64();
    return true;
}

std::string RaftServer::SerializeRequestVote(const RequestVoteRequest& req) {
    std::string buf;
    auto put64 = [&](uint64_t v) {
        for (int i = 7; i >= 0; --i) buf.push_back(static_cast<char>((v >> (i * 8)) & 0xff));
    };
    put64(req.term);
    put64(req.candidate_id);
    put64(req.last_log_index);
    put64(req.last_log_term);
    return buf;
}

bool RaftServer::DeserializeRequestVote(const Slice& data, RequestVoteRequest* out) {
    if (!out) return false;
    // Bounds-checked (audit R2): 4 × u64 = 32 bytes minimum.
    if (data.size() < 32) return false;
    size_t off = 0;
    // Big-endian read: data[off] is the MOST significant byte, matching
    // SerializeRequestVote's put64 (high byte first).
    auto get64 = [&]() -> uint64_t {
        uint64_t v = 0;
        for (int b = 0; b < 8; ++b) {
            v |= static_cast<uint64_t>(static_cast<uint8_t>(data.data()[off + b]))
                 << ((7 - b) * 8);
        }
        off += 8;
        return v;
    };
    out->term = get64();
    out->candidate_id = get64();
    out->last_log_index = get64();
    out->last_log_term = get64();
    return true;
}

std::string RaftServer::SerializeRequestVoteResp(const RequestVoteResponse& resp) {
    std::string buf;
    auto put64 = [&](uint64_t v) {
        for (int i = 7; i >= 0; --i) buf.push_back(static_cast<char>((v >> (i * 8)) & 0xff));
    };
    put64(resp.term);
    buf.push_back(resp.vote_granted ? 1 : 0);
    return buf;
}

bool RaftServer::DeserializeRequestVoteResp(const Slice& data, RequestVoteResponse* out) {
    if (!out) return false;
    // Bounds-checked (audit R2): term(8) + vote_granted(1) = 9 bytes minimum.
    if (data.size() < 9) return false;
    size_t off = 0;
    // Big-endian read: data[off] is the MOST significant byte, matching
    // SerializeRequestVoteResp's put64 (high byte first).
    uint64_t v = 0;
    for (int b = 0; b < 8; ++b) {
        v |= static_cast<uint64_t>(static_cast<uint8_t>(data.data()[off + b]))
             << ((7 - b) * 8);
    }
    off += 8;
    out->term = v;
    out->vote_granted = (data.data()[off] != 0);
    return true;
}

// ══════════════════════════════════════════════════════════
// RPC 消息编帧
// ══════════════════════════════════════════════════════════

bool RaftServer::SendRpcMessage(int fd, RpcType type, const std::string& body) {
    // Header: type(1) | body_len(4) | body(body_len)
    std::string header;
    header.push_back(static_cast<uint8_t>(type));
    uint32_t net_len = htonl(static_cast<uint32_t>(body.size()));
    header.append(reinterpret_cast<const char*>(&net_len), 4);

    if (!SendAll(fd, header)) return false;
    if (!body.empty() && !SendAll(fd, body)) return false;
    return true;
}

bool RaftServer::RecvRpcMessage(int fd, RpcType& out_type, std::string& out_body, int timeout_ms) {
    if (timeout_ms > 0) RecvTimeoutRef() = timeout_ms;

    // 先读 header
    char header_buf[5];
    if (!RecvExact(fd, header_buf, 5)) return false;

    out_type = static_cast<RpcType>(header_buf[0]);

    uint32_t net_len;
    memcpy(&net_len, header_buf + 1, 4);
    uint32_t body_len = ntohl(net_len);

    if (body_len > 0) {
        // Bound the allocation. A corrupt or hostile length would otherwise make
        // the receiver resize to up to 4GB before RecvExact had a chance to
        // fail. Snapshot chunks are capped far below this.
        constexpr uint32_t kMaxBody = 64u * 1024 * 1024;
        if (body_len > kMaxBody) return false;
        out_body.resize(body_len);
        if (!RecvExact(fd, &out_body[0], body_len)) return false;
    }

    return true;
}

// ══════════════════════════════════════════════════════════
// 分块快照传输 编解码
// ══════════════════════════════════════════════════════════

namespace {

void PutU64(std::string* out, uint64_t v) {
    for (int i = 7; i >= 0; --i) out->push_back(static_cast<char>((v >> (i * 8)) & 0xFF));
}
void PutU32(std::string* out, uint32_t v) {
    for (int i = 3; i >= 0; --i) out->push_back(static_cast<char>((v >> (i * 8)) & 0xFF));
}
// Big-endian readers: data[*off] is the MOST significant byte, matching
// PutU64/PutU32 above (high byte first). Keep these in sync with the writers.
uint64_t GetU64(const std::string& s, size_t* off) {
    uint64_t v = 0;
    for (int b = 0; b < 8; ++b) {
        v |= static_cast<uint64_t>(static_cast<uint8_t>(s[(*off) + b])) << ((7 - b) * 8);
    }
    *off += 8;
    return v;
}
uint32_t GetU32(const std::string& s, size_t* off) {
    uint32_t v = 0;
    for (int b = 0; b < 4; ++b) {
        v |= static_cast<uint32_t>(static_cast<uint8_t>(s[(*off) + b])) << ((3 - b) * 8);
    }
    *off += 4;
    return v;
}

}  // namespace

std::string RaftServer::SerializeSnapshotChunk(const InstallSnapshotChunkRequest& req) {
    std::string body;
    // "LSN1" magic: a peer speaking a different chunk layout must fail here
    // rather than misread the fields that follow.
    body.append("LSN1", 4);
    PutU64(&body, req.term);
    PutU64(&body, req.leader_id);
    PutU64(&body, req.last_included_index);
    PutU64(&body, req.last_included_term);
    PutU64(&body, req.chunk_offset);
    PutU64(&body, req.total_size);
    body.push_back(req.is_last ? 1 : 0);
    PutU32(&body, static_cast<uint32_t>(req.data.size()));
    body.append(req.data);
    return body;
}

InstallSnapshotChunkRequest RaftServer::DeserializeSnapshotChunk(const std::string& body) {
    InstallSnapshotChunkRequest req;
    // magic(4) + 5 * u64 + flags(1) + u32(4)
    if (body.size() < 4 + 40 + 1 + 4) return req;
    if (std::memcmp(body.data(), "LSN1", 4) != 0) return req;
    size_t off = 4;
    req.term = GetU64(body, &off);
    req.leader_id = GetU64(body, &off);
    req.last_included_index = GetU64(body, &off);
    req.last_included_term = GetU64(body, &off);
    req.chunk_offset = GetU64(body, &off);
    req.total_size = GetU64(body, &off);
    req.is_last = (body[off++] != 0);
    const uint32_t data_len = GetU32(body, &off);
    if (data_len == 0 || off + data_len > body.size()) return req;
    req.data = body.substr(off, data_len);
    return req;
}

std::string RaftServer::SerializeSnapshotChunkResp(const InstallSnapshotChunkResponse& resp) {
    std::string body;
    PutU64(&body, resp.term);
    PutU64(&body, resp.accepted_len);
    body.push_back(resp.complete ? 1 : 0);
    body.push_back(resp.rejected ? 1 : 0);
    return body;
}

InstallSnapshotChunkResponse RaftServer::DeserializeSnapshotChunkResp(
    const std::string& body) {
    InstallSnapshotChunkResponse resp;
    if (body.size() < 18) return resp;
    size_t off = 0;
    resp.term = GetU64(body, &off);
    resp.accepted_len = GetU64(body, &off);
    resp.complete = (body[off++] != 0);
    resp.rejected = (body[off++] != 0);
    return resp;
}

// ══════════════════════════════════════════════════════════
// 构造函数 & 生命周期
// ══════════════════════════════════════════════════════════

RaftServer::RaftServer(const std::string& host, uint16_t port, Raft* raft)
    : host_(host), port_(port), raft_(raft) {
}

RaftServer::~RaftServer() {
    Stop();
}

Status RaftServer::Initialize(const std::vector<RaftPeer>& peers) {
    peers_ = peers;

    // 初始化 peer 连接表（不实际连接，按需建立）
    for (const auto& peer : peers_) {
        if (peer.id == 0) continue;
        // 使用 try_emplace 避免 mutex 复制问题
        PeerConnection conn;
        conn.host = peer.host;
        conn.port = peer.port;
        conn.fd = -1;
        connections_.try_emplace(peer.id, std::move(conn));
    }

    return Status::OK();
}

void RaftServer::Start() {
    if (running_.exchange(true)) return;

    // 创建监听 socket
    listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
        running_ = false;
        return;
    }

    int opt = 1;
    setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&opt), sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port_);
    inet_pton(AF_INET, host_.c_str(), &addr.sin_addr);

    if (::bind(listen_fd_, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        socket_close(listen_fd_);
        listen_fd_ = -1;
        running_ = false;
        return;
    }

    if (::listen(listen_fd_, 10) < 0) {
        socket_close(listen_fd_);
        listen_fd_ = -1;
        running_ = false;
        return;
    }

    // 接受线程。Capture the descriptor by value: Stop() invalidates the member
    // to signal shutdown, and the accept loop must keep using the descriptor it
    // actually bound to for as long as its close is pending.
    const int listen_fd = listen_fd_;
    accept_thread_ = std::thread([this, listen_fd]() {
        while (running_) {
            struct sockaddr_in client_addr;
            socklen_t addr_len = sizeof(client_addr);
            int conn_fd = ::accept(listen_fd, (struct sockaddr*)&client_addr,
                                    &addr_len);
            if (conn_fd < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                    continue;
                }
                break;
            }
            // 每个连接一个独立处理线程（audit R6）。旧设计在 accept 循环内
            // 同步处理：一个慢速或半开连接会阻塞所有其他入站 RPC（包括健康
            // peer 的心跳），间接导致集群误判 leader 失活。
            std::thread worker([this, conn_fd]() {
                HandleIncomingRPC(conn_fd);
                socket_close(conn_fd);
            });
            {
                std::lock_guard<std::mutex> guard(conn_threads_mu_);
                // Reap finished workers while we're here: the vector would
                // otherwise grow without bound on a busy port.
                for (auto it = conn_threads_.begin(); it != conn_threads_.end();) {
                    if (it->joinable()) {
                        it->join();
                        it = conn_threads_.erase(it);
                    } else {
                        ++it;
                    }
                }
                conn_threads_.push_back(std::move(worker));
            }
        }
    });
}

void RaftServer::Stop() {
    running_ = false;

    // Unblock accept() BEFORE joining. The listen socket is blocking (created
    // with plain socket(), so the EAGAIN branch in the accept loop never fires),
    // which means the thread only leaves ::accept() once the socket is closed or
    // a connection arrives. Joining first deadlocked shutdown whenever the
    // server went idle -- and the destructor calls Stop().
    const int fd = listen_fd_;
    listen_fd_ = -1;
    if (fd >= 0) {
        socket_close(fd);
    }

    if (accept_thread_.joinable()) {
        accept_thread_.join();
    }

    // Join per-connection handler threads (audit R6). Each is bounded by the
    // recv timeout, so this cannot hang indefinitely.
    {
        std::lock_guard<std::mutex> guard(conn_threads_mu_);
        for (auto& t : conn_threads_) {
            if (t.joinable()) t.join();
        }
        conn_threads_.clear();
    }

    DisconnectAll();
}

// ══════════════════════════════════════════════════════════
// 连接管理
// ══════════════════════════════════════════════════════════

int RaftServer::ConnectToPeer(uint64_t peer_id) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = connections_.find(peer_id);
    if (it == connections_.end()) return -1;

    auto& conn = it->second;
    // 检测已有连接是否断开
    if (conn.fd >= 0) {
        // 使用 getsockopt + SO_ERROR 非破坏性检测连接状态
        int error = 0;
        socklen_t len = sizeof(error);
        if (getsockopt(conn.fd, SOL_SOCKET, SO_ERROR, reinterpret_cast<char*>(&error), &len) == 0 && error == 0) {
            // 通过 MSG_PEEK 零字节探测确认连接活跃
            char peek_buf;
            ssize_t ret = ::recv(conn.fd, &peek_buf, 1, MSG_PEEK);
            if (ret == 0) {
                // 连接已关闭（EOF）
                socket_close(conn.fd);
                conn.fd = -1;
            } else if (ret < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                // 连接正常，只是无数据可读
                return conn.fd;
            } else if (ret < 0) {
                // 连接异常
                socket_close(conn.fd);
                conn.fd = -1;
            } else {
                return conn.fd;  // 有数据可读，连接正常
            }
        } else {
            // 连接有错误
            socket_close(conn.fd);
            conn.fd = -1;
        }
    }

    // 建立新连接（自动重连）
    conn.fd = Connect(conn.host, conn.port);
    return conn.fd;
}

void RaftServer::DisconnectAll() {
    std::lock_guard<std::mutex> lock(mu_);
    for (auto& [id, conn] : connections_) {
        (void)id;
        if (conn.fd >= 0) {
            socket_close(conn.fd);
            conn.fd = -1;
        }
    }
}

// ══════════════════════════════════════════════════════════
// 发送 RPC
// ══════════════════════════════════════════════════════════

AppendEntriesResponse RaftServer::SendAppendEntries(uint64_t peer_id, const AppendEntriesRequest& req) {
    AppendEntriesResponse resp;
    resp.term = 0;
    resp.success = false;

    int fd = ConnectToPeer(peer_id);
    if (fd < 0) return resp;

    std::string body = SerializeAppendEntries(req);
    if (!SendRpcMessage(fd, RpcType::kAppendEntries, body)) {
        // 连接断开，下次重试
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (connections_.count(peer_id)) {
                socket_close(connections_[peer_id].fd);
                connections_[peer_id].fd = -1;
            }
        }
        return resp;
    }

    // 读取响应
    RpcType resp_type;
    std::string resp_body;
    if (!RecvRpcMessage(fd, resp_type, resp_body)) {
        return resp;
    }

    if (resp_type == RpcType::kAppendEntriesResp) {
        Slice slice(resp_body);
        AppendEntriesResponse parsed;
        if (DeserializeAppendEntriesResp(slice, &parsed)) {
            resp = parsed;
        }
    }

    return resp;
}

RequestVoteResponse RaftServer::SendRequestVote(uint64_t peer_id, const RequestVoteRequest& req) {
    RequestVoteResponse resp;
    resp.term = 0;
    resp.vote_granted = false;

    int fd = ConnectToPeer(peer_id);
    if (fd < 0) return resp;

    std::string body = SerializeRequestVote(req);
    if (!SendRpcMessage(fd, RpcType::kRequestVote, body)) {
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (connections_.count(peer_id)) {
                socket_close(connections_[peer_id].fd);
                connections_[peer_id].fd = -1;
            }
        }
        return resp;
    }

    RpcType resp_type;
    std::string resp_body;
    if (!RecvRpcMessage(fd, resp_type, resp_body)) {
        return resp;
    }

    if (resp_type == RpcType::kRequestVoteResp) {
        Slice slice(resp_body);
        RequestVoteResponse parsed;
        if (DeserializeRequestVoteResp(slice, &parsed)) {
            resp = parsed;
        }
    }

    return resp;
}

InstallSnapshotResponse RaftServer::SendInstallSnapshot(uint64_t peer_id, const InstallSnapshotRequest& req) {
    InstallSnapshotResponse resp;
    resp.term = 0;
    resp.success = false;

    int fd = ConnectToPeer(peer_id);
    if (fd < 0) return resp;

    // 序列化: term(8) + leader_id(8) + last_included_index(8) + last_included_term(8) + done(1) + data_len(4) + data
    std::string body;
    auto put64 = [&](uint64_t v) {
        for (int i = 7; i >= 0; --i) body.push_back(static_cast<char>((v >> (i * 8)) & 0xff));
    };
    auto put32 = [&](uint32_t v) {
        for (int i = 3; i >= 0; --i) body.push_back(static_cast<char>((v >> (i * 8)) & 0xff));
    };
    put64(req.term);
    put64(req.leader_id);
    put64(req.last_included_index);
    put64(req.last_included_term);
    body.push_back(req.done ? 1 : 0);
    put32(static_cast<uint32_t>(req.data.size()));
    body.append(req.data);

    if (!SendRpcMessage(fd, RpcType::kInstallSnapshot, body)) {
        std::lock_guard<std::mutex> lock(mu_);
        if (connections_.count(peer_id)) {
            socket_close(connections_[peer_id].fd);
            connections_[peer_id].fd = -1;
        }
        return resp;
    }

    RpcType resp_type;
    std::string resp_body;
    if (!RecvRpcMessage(fd, resp_type, resp_body)) return resp;

    if (resp_type == RpcType::kInstallSnapshotResp && resp_body.size() >= 9) {
        size_t off = 0;
        // Big-endian read: resp_body[off] is the MOST significant byte,
        // matching the put64 in SendInstallSnapshot's response writer.
        auto get64 = [&]() -> uint64_t {
            uint64_t v = 0;
            for (int b = 0; b < 8; ++b) {
                v |= static_cast<uint64_t>(static_cast<uint8_t>(resp_body[off + b]))
                     << ((7 - b) * 8);
            }
            off += 8;
            return v;
        };
        resp.term = get64();
        resp.success = (resp_body[off] != 0);
    }
    return resp;
}

InstallSnapshotChunkResponse RaftServer::SendInstallSnapshotChunk(
    uint64_t peer_id, const InstallSnapshotChunkRequest& req) {
    InstallSnapshotChunkResponse resp;
    resp.rejected = true;  // until proven otherwise

    int fd = ConnectToPeer(peer_id);
    if (fd < 0) return resp;

    if (!SendRpcMessage(fd, RpcType::kInstallSnapshotChunk,
                        SerializeSnapshotChunk(req))) {
        std::lock_guard<std::mutex> lock(mu_);
        if (connections_.count(peer_id)) {
            socket_close(connections_[peer_id].fd);
            connections_[peer_id].fd = -1;
        }
        return resp;
    }

    RpcType resp_type;
    std::string resp_body;
    // A bounded wait matters more here than anywhere else: this runs once per
    // chunk on the leader's replication thread.
    if (!RecvRpcMessage(fd, resp_type, resp_body, RecvTimeoutRef())) return resp;
    if (resp_type != RpcType::kInstallSnapshotChunk) return resp;

    resp = DeserializeSnapshotChunkResp(resp_body);
    if (resp.term == 0) resp.rejected = true;
    return resp;
}

// ══════════════════════════════════════════════════════════
// ForwardPropose 实现
// ══════════════════════════════════════════════════════════

bool RaftServer::SendForwardPropose(uint64_t peer_id, const std::string& command) {
    int fd = ConnectToPeer(peer_id);
    if (fd < 0) return false;

    // 序列化：command_len(4) + command_data
    std::string body;
    uint32_t cmd_len = htonl(static_cast<uint32_t>(command.size()));
    body.append(reinterpret_cast<const char*>(&cmd_len), 4);
    body.append(command);

    if (!SendRpcMessage(fd, RpcType::kForwardPropose, body)) {
        std::lock_guard<std::mutex> lock(mu_);
        if (connections_.count(peer_id)) {
            socket_close(connections_[peer_id].fd);
            connections_[peer_id].fd = -1;
        }
        return false;
    }

    // 读取响应（简单确认）
    RpcType resp_type;
    std::string resp_body;
    if (!RecvRpcMessage(fd, resp_type, resp_body)) {
        return false;
    }
    return resp_type == RpcType::kForwardProposeReply;
}

// ══════════════════════════════════════════════════════════
// 处理入站 RPC 请求
// ══════════════════════════════════════════════════════════

void RaftServer::HandleIncomingRPC(int conn_fd) {
    if (!raft_) return;

    RpcType type;
    std::string body;
    if (!RecvRpcMessage(conn_fd, type, body)) return;

    switch (type) {
    case RpcType::kAppendEntries: {
        Slice slice(body);
        AppendEntriesRequest req;
        // Malformed input must be dropped, not parsed (audit R2): the old
        // unchecked decoder walked off the end of `body` on a truncated or
        // forged message. Reply with a rejection so the peer sees a loud error.
        if (!DeserializeAppendEntries(slice, &req)) {
            AppendEntriesResponse resp;
            resp.term = 0;
            resp.success = false;
            SendRpcMessage(conn_fd, RpcType::kAppendEntriesResp,
                           SerializeAppendEntriesResp(resp));
            break;
        }
        auto resp = raft_->HandleAppendEntries(req);
        std::string resp_body = SerializeAppendEntriesResp(resp);
        SendRpcMessage(conn_fd, RpcType::kAppendEntriesResp, resp_body);
        break;
    }
    case RpcType::kRequestVote: {
        Slice slice(body);
        RequestVoteRequest req;
        if (!DeserializeRequestVote(slice, &req)) {
            RequestVoteResponse resp;
            resp.term = 0;
            resp.vote_granted = false;
            SendRpcMessage(conn_fd, RpcType::kRequestVoteResp,
                           SerializeRequestVoteResp(resp));
            break;
        }
        auto resp = raft_->HandleRequestVote(req);
        std::string resp_body = SerializeRequestVoteResp(resp);
        SendRpcMessage(conn_fd, RpcType::kRequestVoteResp, resp_body);
        break;
    }
    case RpcType::kInstallSnapshot: {
        // 反序列化 InstallSnapshot 请求（边界检查，audit R2）：
        // term(8)+leader_id(8)+last_included_index(8)+last_included_term(8)
        // +done(1)+data_len(4) = 37 字节头部，之后是 data_len 字节负载。
        InstallSnapshotResponse resp;
        resp.term = 0;
        resp.success = false;
        if (body.size() < 37) {
            std::string resp_body;
            raft_encoding::PutFixed64(&resp_body, resp.term);
            resp_body.push_back(resp.success ? 1 : 0);
            SendRpcMessage(conn_fd, RpcType::kInstallSnapshotResp, resp_body);
            break;
        }
        size_t off = 0;
        // Big-endian readers: body[off] is the MOST significant byte, matching
        // SendInstallSnapshot's put64/put32 body writer.
        auto get64 = [&]() -> uint64_t {
            uint64_t v = 0;
            for (int b = 0; b < 8; ++b) {
                v |= static_cast<uint64_t>(static_cast<uint8_t>(body[off + b]))
                     << ((7 - b) * 8);
            }
            off += 8;
            return v;
        };
        auto get32 = [&]() -> uint32_t {
            uint32_t v = 0;
            for (int b = 0; b < 4; ++b) {
                v |= static_cast<uint32_t>(static_cast<uint8_t>(body[off + b]))
                     << ((3 - b) * 8);
            }
            off += 4;
            return v;
        };
        InstallSnapshotRequest req;
        req.term = get64();
        req.leader_id = get64();
        req.last_included_index = get64();
        req.last_included_term = get64();
        req.done = (body[off++] != 0);
        uint32_t data_len = get32();
        // data_len 必须恰好覆盖剩余字节：多退少补都视为畸形。
        if (off + data_len != body.size()) {
            std::string resp_body;
            raft_encoding::PutFixed64(&resp_body, resp.term);
            resp_body.push_back(resp.success ? 1 : 0);
            SendRpcMessage(conn_fd, RpcType::kInstallSnapshotResp, resp_body);
            break;
        }
        req.data = body.substr(off, data_len);
        resp = raft_->HandleInstallSnapshot(req);
        std::string resp_body;
        raft_encoding::PutFixed64(&resp_body, resp.term);
        resp_body.push_back(resp.success ? 1 : 0);
        SendRpcMessage(conn_fd, RpcType::kInstallSnapshotResp, resp_body);
        break;
    }
    case RpcType::kInstallSnapshotChunk: {
        // Chunked snapshot transfer. A peer that does not recognise this type
        // falls through the switch without replying, so the leader's bounded
        // RecvRpcMessage times out and retries -- a loud failure rather than a
        // silently truncated snapshot.
        auto req = DeserializeSnapshotChunk(body);
        auto resp = raft_->HandleInstallSnapshotChunk(req);
        SendRpcMessage(conn_fd, RpcType::kInstallSnapshotChunk,
                       SerializeSnapshotChunkResp(resp));
        break;
    }
    case RpcType::kForwardPropose: {
        if (body.size() < 4) break;
        uint32_t cmd_len;
        memcpy(&cmd_len, body.data(), 4);
        cmd_len = ntohl(cmd_len);
        std::string command = body.substr(4, cmd_len);
        raft_->Propose(command);
        // 回复确认
        SendRpcMessage(conn_fd, RpcType::kForwardProposeReply, "");
        break;
    }
    default:
        break;
    }
}

} // namespace lightkv
