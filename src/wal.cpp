#include "lightkv/wal.h"
#include "lightkv/encoding.h"
#include "lightkv/platform.h"
#include <cstring>
#include <mutex>   // std::unique_lock (wal.h only pulls in <shared_mutex>)

namespace lightkv {

static constexpr size_t kInitialFileSize = 64 * 1024 * 1024;
static constexpr size_t kBlockSize = 4096;

WALWriter::WALWriter(const std::string& filename)
    : filename_(filename), fd_(-1), mmap_base_(nullptr),
      file_size_(kInitialFileSize), write_pos_(0) {}

WALWriter::~WALWriter() { Close(); }

Status WALWriter::Open() {
    // O_BINARY: the WAL is a binary record stream. In text mode the CRT would
    // translate 0x0A/0x0D inside record payloads, corrupting keys and values.
    fd_ = ::open(filename_.c_str(), O_RDWR | O_CREAT | O_TRUNC | O_BINARY, 0644);
    if (fd_ < 0) {
        const int e = platform_errno();
        return Status::IOError("cannot open WAL file: " + filename_ +
                               " (errno=" + std::to_string(e) + " " +
                               platform_strerror(e) + ")");
    }

    if (::ftruncate(fd_, static_cast<off_t>(file_size_)) < 0) {
        ::close(fd_);
        fd_ = -1;
        return Status::IOError("cannot truncate WAL file");
    }

    mmap_base_ = platform_mmap(nullptr, file_size_, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
    if (mmap_base_ == MAP_FAILED) {
        ::close(fd_);
        fd_ = -1;
        mmap_base_ = nullptr;
        return Status::IOError("cannot mmap WAL file");
    }

    return Status::OK();
}

Status WALWriter::GrowFile() {
    // Exclusive against Sync(): the fsync below msync()s the region we are
    // about to unmap, and touching an unmapped range is not a recoverable error.
    std::unique_lock<std::shared_mutex> g(map_mu_);
    platform_munmap(mmap_base_, file_size_);
    size_t new_size = file_size_ * 2;
    if (::ftruncate(fd_, static_cast<off_t>(new_size)) < 0) {
        mmap_base_ = nullptr;
        return Status::IOError("cannot grow WAL file");
    }
    mmap_base_ = platform_mmap(nullptr, new_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
    if (mmap_base_ == MAP_FAILED) {
        mmap_base_ = nullptr;
        return Status::IOError("cannot remap WAL file");
    }
    file_size_ = new_size;
    return Status::OK();
}

Status WALWriter::Append(uint64_t seq, WALRecord::Type type, const Slice& key, const Slice& value) {
    uint32_t key_size = static_cast<uint32_t>(key.size());
    uint32_t val_size = static_cast<uint32_t>(value.size());
    int key_varint_len = VarintLength(key_size);
    int val_varint_len = VarintLength(val_size);

    uint32_t record_len = 1 + key_varint_len + key_size + val_varint_len + val_size + 8;
    uint32_t total = 8 + record_len;

    if (write_pos_ + total + kBlockSize >= file_size_) {
        auto s = GrowFile();
        if (!s.ok()) return s;
    }

    char* buf = static_cast<char*>(mmap_base_) + write_pos_;

    // Write record first, then compute CRC over serialized bytes
    char* p = buf + 8;
    char type_byte = static_cast<char>(type);
    *p++ = type_byte;
    p = EncodeVarint32(p, key_size);
    memcpy(p, key.data(), key_size);
    p += key_size;
    p = EncodeVarint32(p, val_size);
    memcpy(p, value.data(), val_size);
    p += val_size;
    EncodeFixed64(p, seq);

    uint32_t crc = Crc32cExtend(0, buf + 8, record_len);
    EncodeFixed32(buf, crc);
    EncodeFixed32(buf + 4, record_len);

    write_pos_ += total;
    return Status::OK();
}

Status WALWriter::AppendRangeDelete(uint64_t seq, const Slice& begin_key, const Slice& end_key) {
    uint32_t begin_size = static_cast<uint32_t>(begin_key.size());
    uint32_t end_size = static_cast<uint32_t>(end_key.size());
    int begin_varint_len = VarintLength(begin_size);
    int end_varint_len = VarintLength(end_size);

    // Format: type(1) + begin_key_len(varint) + begin_key + end_key_len(varint) + end_key + seq(8)
    uint32_t record_len = 1 + begin_varint_len + begin_size + end_varint_len + end_size + 8;
    uint32_t total = 8 + record_len;

    if (write_pos_ + total + kBlockSize >= file_size_) {
        auto s = GrowFile();
        if (!s.ok()) return s;
    }

    char* buf = static_cast<char*>(mmap_base_) + write_pos_;

    // Write record first, then compute CRC over serialized bytes
    char* p = buf + 8;
    char type_byte = static_cast<char>(WALRecord::Type::kTypeRangeDeletion);
    *p++ = type_byte;
    p = EncodeVarint32(p, begin_size);
    memcpy(p, begin_key.data(), begin_size);
    p += begin_size;
    p = EncodeVarint32(p, end_size);
    memcpy(p, end_key.data(), end_size);
    p += end_size;
    EncodeFixed64(p, seq);

    uint32_t crc = Crc32cExtend(0, buf + 8, record_len);
    EncodeFixed32(buf, crc);
    EncodeFixed32(buf + 4, record_len);

    write_pos_ += total;
    return Status::OK();
}

Status WALWriter::AppendBatch(uint64_t seq, const std::vector<WALRecord::BatchOp>& ops) {
    if (ops.empty()) return Status::OK();

    // 格式: type(1) + count(varint) + [ op_type(1) + key_len(varint) + key +
    //         (value_len(varint) + value | begin_len(varint) + begin + end_len(varint) + end) ] × count +
    //         seq(8)
    // 先计算总长，避免重复推算
    uint32_t record_len = 1 + VarintLength(static_cast<uint32_t>(ops.size()));
    for (const auto& op : ops) {
        record_len += 1;  // op_type
        uint32_t klen = static_cast<uint32_t>(op.key.size());
        record_len += VarintLength(klen) + klen;
        if (op.type == WALRecord::Type::kTypeRangeDeletion) {
            uint32_t blen = static_cast<uint32_t>(op.begin_key.size());
            uint32_t elen = static_cast<uint32_t>(op.end_key.size());
            record_len += VarintLength(blen) + blen + VarintLength(elen) + elen;
        } else {
            uint32_t vlen = static_cast<uint32_t>(op.value.size());
            record_len += VarintLength(vlen) + vlen;
        }
    }
    record_len += 8;  // seq
    uint32_t total = 8 + record_len;

    if (write_pos_ + total + kBlockSize >= file_size_) {
        auto s = GrowFile();
        if (!s.ok()) return s;
    }

    char* buf = static_cast<char*>(mmap_base_) + write_pos_;
    char* p = buf + 8;
    *p++ = static_cast<char>(WALRecord::Type::kTypeBatch);
    p = EncodeVarint32(p, static_cast<uint32_t>(ops.size()));
    for (const auto& op : ops) {
        *p++ = static_cast<char>(op.type);
        uint32_t klen = static_cast<uint32_t>(op.key.size());
        p = EncodeVarint32(p, klen);
        memcpy(p, op.key.data(), klen);
        p += klen;
        if (op.type == WALRecord::Type::kTypeRangeDeletion) {
            uint32_t blen = static_cast<uint32_t>(op.begin_key.size());
            p = EncodeVarint32(p, blen);
            memcpy(p, op.begin_key.data(), blen);
            p += blen;
            uint32_t elen = static_cast<uint32_t>(op.end_key.size());
            p = EncodeVarint32(p, elen);
            memcpy(p, op.end_key.data(), elen);
            p += elen;
        } else {
            uint32_t vlen = static_cast<uint32_t>(op.value.size());
            p = EncodeVarint32(p, vlen);
            memcpy(p, op.value.data(), vlen);
            p += vlen;
        }
    }
    EncodeFixed64(p, seq);

    uint32_t crc = Crc32cExtend(0, buf + 8, record_len);
    EncodeFixed32(buf, crc);
    EncodeFixed32(buf + 4, record_len);

    write_pos_ += total;
    return Status::OK();
}

// Caller holds map_mu_ either way: shared for Sync, exclusive for the paths
// that are about to unmap or remap the region.
Status WALWriter::SyncLocked() {
    if (!mmap_base_) return Status::OK();
    const size_t upto = write_pos_.load(std::memory_order_acquire);
    if (upto > 0) platform_msync(mmap_base_, upto, MS_SYNC);
    ::fsync(fd_);
    return Status::OK();
}

Status WALWriter::Sync() {
    std::shared_lock<std::shared_mutex> g(map_mu_);
    return SyncLocked();
}

void WALWriter::Close() {
    std::unique_lock<std::shared_mutex> g(map_mu_);
    if (mmap_base_ && mmap_base_ != MAP_FAILED) {
        SyncLocked();
        platform_munmap(mmap_base_, file_size_);
        mmap_base_ = nullptr;
    }
    if (fd_ >= 0) {
        if (::ftruncate(fd_, static_cast<off_t>(write_pos_)) < 0) {
            // best effort
        }
        ::close(fd_);
        fd_ = -1;
    }
}

Status WALWriter::Truncate() {
    if (fd_ < 0) return Status::IOError("WAL not open");
    std::unique_lock<std::shared_mutex> g(map_mu_);
    SyncLocked();

    // Unmap BEFORE truncating. On Windows _chsize() maps to SetEndOfFile(), which
    // fails with ERROR_USER_MAPPED_FILE while the file still has a live mapping
    // (surfaced as errno 13 / EACCES). POSIX ftruncate() has no such restriction,
    // so this ordering only matters on Windows — but it is the correct order
    // everywhere.
    if (mmap_base_ && mmap_base_ != MAP_FAILED) {
        platform_munmap(mmap_base_, file_size_);
        mmap_base_ = nullptr;
    }

    // A zero-length file cannot be mapped; keep one block so writes still work.
    const size_t written = write_pos_.load(std::memory_order_acquire);
    size_t new_size = written ? written : kBlockSize;

    if (::ftruncate(fd_, static_cast<off_t>(new_size)) < 0) {
        const int e = platform_errno();
        file_size_ = 0;
        return Status::IOError("failed to truncate WAL to " + std::to_string(new_size) +
                               " bytes (errno=" + std::to_string(e) + " " +
                               platform_strerror(e) + ")");
    }

    file_size_ = new_size;
    mmap_base_ = platform_mmap(nullptr, file_size_, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
    if (mmap_base_ == MAP_FAILED) {
        mmap_base_ = nullptr;
        file_size_ = 0;
        return Status::IOError("failed to remap WAL after truncate");
    }
    return Status::OK();
}

WALReader::WALReader(const std::string& filename)
    : filename_(filename), fd_(-1), mmap_base_(nullptr),
      file_size_(0), read_pos_(0) {}

WALReader::~WALReader() { Close(); }

Status WALReader::Open() {
    fd_ = ::open(filename_.c_str(), O_RDONLY | O_BINARY);
    if (fd_ < 0) return Status::IOError("cannot open WAL file for reading");

    struct stat st;
    if (::fstat(fd_, &st) < 0) {
        ::close(fd_);
        fd_ = -1;
        return Status::IOError("cannot stat WAL file");
    }
    file_size_ = static_cast<size_t>(st.st_size);
    if (file_size_ > 0) {
        mmap_base_ = platform_mmap(nullptr, file_size_, PROT_READ, MAP_PRIVATE, fd_, 0);
        if (mmap_base_ == MAP_FAILED) {
            ::close(fd_);
            fd_ = -1;
            return Status::IOError("cannot mmap WAL for reading");
        }
    }

    return Status::OK();
}

bool WALReader::ReadRecord(WALRecord* record) {
    if (read_pos_ + 8 > file_size_) return false;

    const char* base = static_cast<const char*>(mmap_base_);
    uint32_t crc = DecodeFixed32(base + read_pos_);
    uint32_t len = DecodeFixed32(base + read_pos_ + 4);

    if (read_pos_ + 8 + len > file_size_) return false;

    const char* record_start = base + read_pos_ + 8;
    const char* record_end = record_start + len;

    // Compute CRC the same way as the writer
    uint32_t actual_crc = Crc32cExtend(0, record_start, len);
    if (crc != actual_crc) return false;

    read_pos_ += 8;

    record->type = static_cast<WALRecord::Type>(record_start[0]);
    const char* p = record_start + 1;

    if (record->type == WALRecord::Type::kTypeRangeDeletion) {
        uint32_t begin_len;
        p = GetVarint32(p, record_end, &begin_len);
        if (p == nullptr || p + begin_len > record_end) return false;
        record->begin_key.assign(p, begin_len);
        p += begin_len;

        uint32_t end_len;
        p = GetVarint32(p, record_end, &end_len);
        if (p == nullptr || p + end_len > record_end) return false;
        record->end_key.assign(p, end_len);
        p += end_len;
    } else if (record->type == WALRecord::Type::kTypeBatch) {
        // v2.0: 批量记录解码 — 展开为 BatchOp 列表
        uint32_t count;
        p = GetVarint32(p, record_end, &count);
        if (p == nullptr) return false;
        record->batch_ops.clear();
        record->batch_ops.reserve(count);
        for (uint32_t i = 0; i < count; ++i) {
            if (p >= record_end) return false;
            WALRecord::BatchOp op;
            op.type = static_cast<WALRecord::Type>(*p++);
            uint32_t klen;
            p = GetVarint32(p, record_end, &klen);
            if (p == nullptr || p + klen > record_end) return false;
            op.key.assign(p, klen);
            p += klen;
            if (op.type == WALRecord::Type::kTypeRangeDeletion) {
                uint32_t blen;
                p = GetVarint32(p, record_end, &blen);
                if (p == nullptr || p + blen > record_end) return false;
                op.begin_key.assign(p, blen);
                p += blen;
                uint32_t elen;
                p = GetVarint32(p, record_end, &elen);
                if (p == nullptr || p + elen > record_end) return false;
                op.end_key.assign(p, elen);
                p += elen;
            } else {
                uint32_t vlen;
                p = GetVarint32(p, record_end, &vlen);
                if (p == nullptr || p + vlen > record_end) return false;
                op.value.assign(p, vlen);
                p += vlen;
            }
            record->batch_ops.emplace_back(std::move(op));
        }
    } else {
        uint32_t key_len;
        p = GetVarint32(p, record_end, &key_len);
        if (p == nullptr || p + key_len > record_end) return false;
        record->key.assign(p, key_len);
        p += key_len;

        uint32_t value_len;
        p = GetVarint32(p, record_end, &value_len);
        if (p == nullptr || p + value_len > record_end) return false;
        record->value.assign(p, value_len);
        p += value_len;
    }

    record->seq = DecodeFixed64(p);

    read_pos_ += len;
    return true;
}

Status WALReader::Close() {
    if (mmap_base_ && mmap_base_ != MAP_FAILED) {
        platform_munmap(mmap_base_, file_size_);
        mmap_base_ = nullptr;
    }
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
    return Status::OK();
}

} // namespace lightkv