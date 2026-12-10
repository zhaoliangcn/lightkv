# LightKV API 文档

本文档描述 LightKV 的 C++ 库 API（嵌入式 `DB`）与 RESP 客户端 SDK（`Client`）。
所有接口签名以 `include/lightkv/` 下的头文件为准（`client.h`、`db.h`、`options.h`、`wal.h`、`status.h`、`transaction.h`），
命令清单以服务端 `src/server.cpp` 的命令表为准。若本文与头文件不一致，以头文件为准。

> **重要约定**
> - C++ `Client` 通过 TCP 使用 RESP（Redis 协议）连接 LightKV 服务端。
> - `Client::Set(key, value)` **不带 TTL 参数**；过期时间用 `SetEx(key, seconds, value)` 或 `Expire`。
> - 大多数读操作返回 `std::optional<...>`（不存在时为 `std::nullopt`），写操作返回 `bool`（是否被服务端接受）。
> - 多值参数（Hash 字段、List/Set/ZSet 成员等）统一使用 `std::vector` 批量形式。

## 目录

1. [C++ 嵌入式库 API（DB）](#db-api)
2. [配置与读写选项](#options)
3. [RESP 客户端 SDK API（Client）](#client-api)
4. [数据类型与命令支持](#commands)
5. [高级功能](#advanced)
6. [错误处理](#errors)
7. [示例代码](#examples)
8. [性能优化建议](#perf)
9. [兼容性说明](#compat)

---

## C++ 嵌入式库 API（DB） {#db-api}

`lightkv::DB` 是嵌入式存储引擎接口（LSM-Tree），用于在同一进程内直接读写数据。

```cpp
#include "lightkv/db.h"
#include "lightkv/options.h"

lightkv::Options options;
options.db_path = "./lightkv_data";

lightkv::DB* db = nullptr;
lightkv::Status s = lightkv::DB::Open(options, &db);
if (!s.ok()) {
    // 打开失败，s.ToString() 给出原因
}

lightkv::WriteOptions wo;   // 默认 sync=false
lightkv::ReadOptions  ro;   // 默认 snapshot_seq=0（读最新）

s = db->Put(wo, "key", "value");          // 写入（key/value 隐式转换为 Slice）
s = db->Delete(wo, "key");               // 删除
s = db->DeleteRange(wo, "begin", "end"); // 范围删除

std::string value;
s = db->Get(ro, "key", &value);          // 不存在时 s.IsNotFound()
bool exists = db->Exists(ro, "key");

// 前缀扫描，最多 limit 条
std::vector<std::pair<std::string, std::string>> results;
s = db->Scan(ro, "prefix/", 100, &results);

// 原子自增：不存在视为 0
int64_t new_value = 0;
s = db->Increment(wo, "counter", 1, &new_value);

// 重命名（dst 存在则覆盖）
s = db->Rename(wo, "src", "dst");

// 备份到目录
s = db->Backup("./backup_2026");

delete db;   // 关闭并释放
```

### 原子批量写入（BatchWrite）

`BatchWrite` 将多个操作放入**单个 WAL 提交**，crash 后要么全部可见、要么全部丢弃；
所有操作共享同一序列号，作为单一原子单元。

```cpp
#include "lightkv/wal.h"

std::vector<lightkv::WALRecord::BatchOp> ops;

lightkv::WALRecord::BatchOp put1;
put1.type = lightkv::WALRecord::kTypeValue;
put1.key = "k1";
put1.value = "v1";
ops.push_back(put1);

lightkv::WALRecord::BatchOp del1;
del1.type = lightkv::WALRecord::kTypeDeletion;
del1.key = "k2";
ops.push_back(del1);

lightkv::Status s = db->BatchWrite(wo, ops);
```

`WALRecord::BatchOp` 字段：`type`（`kTypeValue`=1 / `kTypeDeletion`=2 / `kTypeRangeDeletion`=3）、`key`、`value`，
范围删除时另需 `begin_key` / `end_key`。

---

## 配置与读写选项 {#options}

`lightkv::Options`（`options.h`）主要字段与默认值：

| 字段 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `memtable_size` | `size_t` | 64 MB | MemTable 容量，超过触发 Flush |
| `wal_file_size` | `size_t` | 256 MB | 单个 WAL 文件阈值 |
| `block_cache_size` | `size_t` | 512 MB | Block Cache 容量 |
| `block_size` | `size_t` | 4 KB | SSTable 数据块大小 |
| `max_level` | `size_t` | 7 | LSM 最大层级数 |
| `l0_file_num_trigger` | `size_t` | 4 | L0 触发 Compaction 的文件数 |
| `level_multiplier` | `size_t` | 10 | 相邻层大小倍率 |
| `bloom_filter ... bloom_bits_per_key` | `size_t` | 10 | Bloom Filter 每键位数 |
| `compression` | `CompressionType` | `kNoCompression` | `kNoCompression` 或 `kLZ4Compression`（需安装 LZ4） |
| `db_path` | `std::string` | `./lightkv_data` | 数据目录 |
| `create_if_missing` | `bool` | `true` | 目录不存在时创建 |
| `paranoid_checks` | `bool` | `false` | 打开时做额外一致性校验 |
| `value_threshold` | `size_t` | 64 KB | 超过该大小的 value 走 vlog 分离存储 |
| `compaction_rate_limit` | `uint64_t` | 0 | Compaction 限速（bytes/sec，0=不限） |
| `enable_raft` | `bool` | `false` | 启用 Raft 集群模式 |
| `raft_node_id` / `raft_host` / `raft_port` | - | 0 / `0.0.0.0` / 16379 | Raft 节点配置 |

### ReadOptions / WriteOptions

```cpp
struct ReadOptions {
    bool verify_checksums = false;
    bool fill_cache = true;
    uint64_t snapshot_seq = 0;  // 0 = 读最新；非 0 = 读该快照
};

struct WriteOptions {
    bool sync = false;  // true = 每次写入同步刷 WAL
};
```

---

## RESP 客户端 SDK API（Client） {#client-api}

`lightkv::Client`（`client.h`）是 C++ 客户端，通过 TCP 以 RESP 协议访问 LightKV 服务端。
其余语言（Go / Python / Node.js / Java / C# / Rust）位于 `clients/` 目录，命令语义与 C++ 版一致。

### 连接管理

```cpp
#include "lightkv/client.h"

lightkv::Client client;
bool ok = client.Connect("127.0.0.1", 6379);   // 连接失败返回 false
bool connected = client.IsConnected();

// 服务端启用认证时
client.Auth("mysecret");

client.Disconnect();   // 关闭连接
```

### 核心 KV 操作

| 方法 | 签名 | 说明 |
|------|------|------|
| `Set` | `bool Set(const std::string& key, const std::string& value)` | 写入 |
| `Get` | `std::optional<std::string> Get(const std::string& key)` | 读取，不存在返回 `nullopt` |
| `Delete` | `bool Delete(const std::string& key)` | 删除单个 key |
| `DeleteRange` | `bool Delete(const std::string& begin, const std::string& end)` | 范围删除 |

### String 扩展

| 方法 | 返回 | 说明 |
|------|------|------|
| `Incr` / `Decr` | `std::optional<int64_t>` | 自增 / 自减 1 |
| `IncrBy(key, delta)` / `DecrBy(key, delta)` | `std::optional<int64_t>` | 加 / 减 delta |
| `IncrByFloat(key, delta)` | `std::optional<std::string>` | 浮点自增 |
| `MSet(kvs)` | `bool` | 批量写，`kvs` 为 `vector<pair<string,string>>` |
| `MGet(keys)` | `std::vector<std::optional<std::string>>` | 批量读 |
| `SetEx(key, seconds, value)` | `bool` | 写入并设置过期 |
| `SetNx(key, value)` | `bool` | 不存在才写 |
| `GetSet(key, value)` | `std::optional<std::string>` | 写并返回旧值 |
| `Append(key, value)` | `int64_t` | 追加，返回新长度 |
| `StrLen(key)` | `int64_t` | 字符串长度 |

### 通用命令

| 方法 | 返回 | 说明 |
|------|------|------|
| `Exists(keys)` | `int64_t` | 返回存在的 key 数量 |
| `Expire(key, seconds)` / `Persist(key)` | `bool` | 设置 / 清除过期 |
| `Ttl(key)` / `Pttl(key)` | `int64_t` | 剩余秒 / 毫秒（-1 永不过期，-2 不存在） |
| `Type(key)` | `std::string` | 类型名 |
| `Rename(src, dst)` / `RenameNx(src, dst)` | `bool` | 重命名 |
| `Keys(pattern)` | `std::vector<std::string>` | 按 glob 模式匹配 |

### Hash

| 方法 | 说明 |
|------|------|
| `HSet(key, vector<pair<string,string>>)` | 批量写字段，返回新增字段数 |
| `HGet(key, field)` | `optional<string>` |
| `HMSet(key, fields)` / `HMGet(key, vector<fields>)` | 批量写 / 读 |
| `HGetAll(key)` | `vector<pair<string,string>>` |
| `HDel(key, vector<fields>)` | 返回删除数 |
| `HExists(key, field)` | `bool` |
| `HLen(key)` / `HKeys(key)` / `HVals(key)` | 字段数 / 字段名 / 字段值 |
| `HIncrBy(key, field, delta)` | `int64_t` |
| `HStrLen(key, field)` | `int64_t` |

### List

| 方法 | 说明 |
|------|------|
| `LPush(key, vector<string>)` / `RPush(key, vector<string>)` | 左 / 右推，返回长度 |
| `LPop(key)` / `RPop(key)` | `optional<string>` |
| `LRange(key, start, stop)` | `vector<string>` |
| `LLen(key)` / `LIndex(key, idx)` | 长度 / 取索引值 |
| `LSet(key, idx, value)` / `LTrim(key, start, stop)` | `bool` |
| `LRem(key, count, value)` | 返回删除数 |

### Set

`SAdd(key, vector<members>)` / `SRem(key, vector<members>)` / `SMembers(key)` /
`SIsMember(key, member)` / `SCard(key)` / `SPop(key)` / `SRandMember(key)` / `SMove(src, dst, member)`。

### ZSet（有序集合）

| 方法 | 说明 |
|------|------|
| `ZAdd(key, vector<pair<double,string>>)` | 批量增，返回新增数 |
| `ZRem(key, vector<members>)` | 返回删除数 |
| `ZScore(key, member)` | `optional<string>`（分数字符串） |
| `ZRange(key, start, stop, withscores=false)` | `vector<string>` |
| `ZRangeWithScores(key, start, stop)` | `vector<pair<string,double>>` |
| `ZRangeByScore(key, min, max, offset=0, count=-1, withscores=false)` | 按分数范围 |
| `ZRevRange(key, start, stop, withscores=false)` | 反向范围 |
| `ZCard(key)` / `ZCount(key, min, max)` | 数量 |
| `ZRank(key, member)` / `ZRevRank(key, member)` | `optional<int64_t>`（不存在为 `nullopt`） |

### Bitmap / HyperLogLog / Geo

| 方法 | 说明 |
|------|------|
| `SetBit(key, offset, value)` / `GetBit(key, offset)` | `int64_t` |
| `BitCount(key, start=0, end=-1)` / `BitPos(key, bit, start=0, end=-1)` | `int64_t` |
| `PfAdd(key, vector<elements>)` | 返回新增基数变化量 |
| `PfCount(vector<keys>)` | 跨 key 基数估算 |
| `PfMerge(dest, vector<sources>)` | `bool` |
| `GeoAdd(key, vector<tuple<double,double,string>>)` | `(lon, lat, member)` |
| `GeoPos(key, vector<members>)` | `vector<pair<double,double>>` |
| `GeoDist(key, m1, m2, unit="m")` | `optional<double>` |

### 工具与 Pipeline

```cpp
client.Ping();                       // 连通性
client.Auth("mysecret");            // 认证
client.ConfigGet("maxmemory");       // 读配置
client.ConfigSet("key", "value");    // 写配置
auto stats = client.Stats();         // key-value 形式统计信息

// Pipeline（减少 RTT）
client.Pipeline();
client.Queue({"SET", "a", "1"});
client.Queue({"GET", "a"});
auto replies = client.ExecPipeline();
```

### 错误获取

```cpp
std::string err = client.GetLastError();   // 最近一次失败操作的错误信息，无错误时为空
```

> 注意：`Client` 为**单连接、非线程安全**对象，请在单个线程内使用；多核并发请每线程一个 `Client`
> 或使用对应语言 SDK 的连接池（如 Python `LightKVPool`、Node.js `pool.js`）。

---

## 数据类型与命令支持 {#commands}

以下为服务端 `src/server.cpp` 命令表实际实现的命令集合（以代码为准）。
**未实现**的命令（如 `GETDEL`、`SETRANGE`、`LINSERT`、`LPUSHX`/`RPUSHX`、`SINTER`/`SUNION`/`SDIFF`、
`ZINCRBY`、`BITOP`、`HSCAN`、`GEOHASH`/`GEORADIUS*`、`SELECT`/`FLUSHDB`/`FLUSHALL`）请避免使用。

| 类型 | 已实现命令 |
|------|-----------|
| String | `SET` `GET` `GETSET` `MGET` `MSET` `INCR` `DECR` `INCRBY` `DECRBY` `INCRBYFLOAT` `APPEND` `STRLEN` `GETRANGE` `SETEX` `PSETEX` `SETNX` |
| Hash | `HSET` `HGET` `HDEL` `HEXISTS` `HGETALL` `HKEYS` `HVALS` `HLEN` `HMGET` `HMSET` `HINCRBY` `HSTRLEN` |
| List | `LPUSH` `RPUSH` `LPOP` `RPOP` `LLEN` `LRANGE` `LINDEX` `LSET` `LREM` `LTRIM` |
| Set | `SADD` `SREM` `SMEMBERS` `SISMEMBER` `SCARD` `SPOP` `SRANDMEMBER` `SMOVE` |
| ZSet | `ZADD` `ZREM` `ZSCORE` `ZRANK` `ZREVRANK` `ZCARD` `ZRANGE` `ZREVRANGE` `ZRANGEBYSCORE` `ZCOUNT` |
| Bitmap | `SETBIT` `GETBIT` `BITCOUNT` `BITPOS` |
| HyperLogLog | `PFADD` `PFCOUNT` `PFMERGE` |
| Geo | `GEOADD` `GEOPOS` `GEODIST` |
| 通用 | `DEL` `DELRANGE` `EXISTS` `TYPE` `RENAME` `RENAMENX` `SCAN` `DBSIZE` `KEYS` `RANDOMKEY` `PING` `QUIT` `AUTH` `INFO` `EXPIRE` `PEXPIRE` `EXPIRETIME` `TTL` `PTTL` `PERSIST` `CONFIG` `WATCH` `UNWATCH` `SLOWLOG` `STATS` `PUBLISH` `SUBSCRIBE` `PSUBSCRIBE` |
| 复制/集群 | `PSYNC` `REPLCONF` `REPLICAOF` `CLUSTER`（`SLOTS` `NODES` `KEYSLOT` `GETKEYSINSLOT` `COUNTKEYSINSLOT` `MYID`） |

---

## 高级功能 {#advanced}

### 事务（Transaction）

`lightkv::Transaction`（`transaction.h`）基于快照序列号提供缓冲写入，供嵌入式场景使用：

```cpp
#include "lightkv/transaction.h"

// 需持有具体实现 DBImpl* 与一个快照序列号
lightkv::Transaction tx(db_impl, snapshot_seq);
tx.Put("k1", "v1");
tx.Delete("k2");
lightkv::Status s = tx.Commit();   // 或 tx.Rollback()
bool done = tx.IsCommitted();
```

> 事务提供**原子提交**（`Commit` 时一次性应用缓冲）与基于 `snapshot_seq` 的读一致性；
> 写操作在 `Commit` 前对外不可见。跨进程的高层事务请改用 `Client` 的 `Pipeline`。

### 主从复制（Master-Slave）

服务端启动参数（`tools/server_main.cpp`）：

| 参数 | 说明 |
|------|------|
| `--master-host` / `--master-port` | 以从库模式启动并连接主库 |
| `--master-auth` | 连接主库的认证口令 |
| `--readonly` | 从库只读 |
| `--requirepass` | 本实例访问口令 |

内部复制命令 `PSYNC` / `REPLCONF` / `REPLICAOF` 由服务端之间使用，一般不直接对客户端暴露。

### Raft 集群（v2.0，可选）

```cpp
lightkv::Options options;
options.enable_raft = true;
options.raft_node_id = 1;
options.raft_peers_config = "1:192.168.1.10:16379:1,2:192.168.1.11:16379:1,3:192.168.1.12:16379:1";
```

服务端对应 `--cluster` `--node-id` `--raft-host` `--raft-port` `--raft-peers`
`--election-timeout` `--heartbeat-interval`。集群命令通过 `CLUSTER` 子命令访问。

### 认证

- 服务端：`--requirepass <pass>` 或 `CONFIG SET requirepass <pass>`。
- 客户端：`client.Auth("<pass>")`；未认证时除 `AUTH`/`PING`/复制相关命令外会被拒绝。

### 监控

- HTTP 监控端口：`--http-port`（默认 8080）。
- `INFO` / `STATS` / `SLOWLOG` 命令用于查询运行状态与慢查询。
- 大数据量场景关注 MemTable 容量（`memtable_size`）与 Compaction 限速（`compaction_rate_limit`）。

---

## 错误处理 {#errors}

### 嵌入式 `Status`

`lightkv::Status`（`status.h`）错误码：

| 错误码 | 说明 | 判定方法 |
|--------|------|----------|
| `kOk` | 成功 | `s.ok()` |
| `kNotFound` | 键不存在 | `s.IsNotFound()` |
| `kCorruption` | 数据损坏 | `s.IsCorruption()` |
| `kNotSupported` | 操作不受支持 | `s.code() == Status::kNotSupported` |
| `kInvalidArgument` | 参数非法 | `s.code() == Status::kInvalidArgument` |
| `kIOError` | I/O 错误 | `s.IsIOError()` |

`Status::ToString()` 返回可读描述；`Status::message()` 返回 `std::string_view`。

### RESP 客户端

- 写类方法返回 `bool`（服务端是否接受），读类方法返回 `std::optional`（`nullopt` 表示空）。
- 失败时通过 `client.GetLastError()` 获取最近一次错误信息。
- 连接失败：`Connect()` 返回 `false`，随后 `GetLastError()` 可读原因。

---

## 示例代码 {#examples}

### 基本使用（C++ 嵌入式）

```cpp
#include "lightkv/db.h"
#include "lightkv/options.h"
#include <iostream>

int main() {
    lightkv::Options options;
    options.db_path = "./demo";

    lightkv::DB* db = nullptr;
    if (!lightkv::DB::Open(options, &db).ok()) return 1;

    lightkv::WriteOptions wo;
    lightkv::ReadOptions ro;

    db->Put(wo, "user:1", "Alice");
    std::string value;
    if (db->Get(ro, "user:1", &value).ok())
        std::cout << "Value: " << value << "\n";

    int64_t counter = 0;
    db->Increment(wo, "visits", 1, &counter);
    std::cout << "Counter: " << counter << "\n";

    delete db;
    return 0;
}
```

### 基本使用（C++ 客户端 + RESP）

```cpp
#include "lightkv/client.h"
#include <iostream>

int main() {
    lightkv::Client client;
    if (!client.Connect("127.0.0.1", 6379)) {
        std::cerr << "connect failed: " << client.GetLastError() << "\n";
        return 1;
    }

    client.Set("key1", "value1");
    if (auto value = client.Get("key1"))
        std::cout << "Value: " << *value << "\n";

    if (auto count = client.Incr("counter"))
        std::cout << "Counter: " << *count << "\n";

    client.HSet("user:1", {{"name", "Alice"}, {"age", "30"}});
    if (auto name = client.HGet("user:1", "name"))
        std::cout << "Name: " << *name << "\n";

    client.LPush("mylist", {"element1", "element2"});
    auto last = client.RPop("mylist");
    std::cout << "Last: " << (last ? *last : "nil") << "\n";

    client.SAdd("myset", {"member1", "member2"});
    std::cout << "Set size: " << client.SCard("myset") << "\n";

    client.Disconnect();
    return 0;
}
```

### 批量与 Pipeline

```cpp
lightkv::Client client;
client.Connect("127.0.0.1", 6379);

// 批量写 / 读
client.MSet({{"k0", "v0"}, {"k1", "v1"}});
for (auto& v : client.MGet({"k0", "k1"}))
    std::cout << (v ? *v : std::string("<nil>")) << " ";

// 范围删除
client.DeleteRange("k0", "k1");

// Pipeline 降低 RTT
client.Pipeline();
client.Queue({"SET", "a", "1"});
client.Queue({"GET", "a"});
auto replies = client.ExecPipeline();
```

### 连接与认证管理

```cpp
lightkv::Client client;
if (!client.Connect("127.0.0.1", 6379)) return 1;

// 服务端启用 --requirepass 时
client.Auth("mysecret");

if (!client.Set("k", "v"))
    std::cerr << "write failed: " << client.GetLastError() << "\n";

std::cout << "connected=" << client.IsConnected() << "\n";
client.Disconnect();
```

---

## 性能优化建议 {#perf}

1. **批量操作**：用 `MSet`/`MGet`（嵌入式 `BatchWrite`）减少往返与 WAL 提交次数。
2. **Pipeline**：客户端批量命令用 `Pipeline()` + `Queue()` + `ExecPipeline()` 合并发送。
3. **连接复用**：`Client` 非线程安全，单线程长连接复用；多核场景每线程一个客户端或使用连接池。
4. **大 value 分离**：将 `Options::value_threshold` 调大，让超大 value 走 vlog，减少 SSTable 碎片。
5. **Compaction 限速**：IO 敏感场景设置 `compaction_rate_limit`，避免后台合并挤占前台带宽。
6. **内存预算**：`block_cache_size` / `memtable_size` 按可用内存分配，避免与 OS 缓存争用。

---

## 兼容性说明 {#compat}

- LightKV 服务端实现 **RESP（Redis 协议）**，`redis-cli` 及多数 RESP 客户端可直接连接。
- 命令集为 **子集**：常用 String/Hash/List/Set/ZSet/Bitmap/HLL/Geo 已覆盖，
  但并非全部 Redis 命令（见上文“未实现命令”列表），迁移前请用 `SCAN`/`KEYS` 核对依赖。
- 数据迁移：使用 `tools/migrate_main.cpp`（`lightkv_migrate`）从 Redis 导入。
- 由于命令为子集，**不建议**直接复用依赖完整 Redis 语义（如 `FLUSHALL`、`SELECT` 多库、
  Lua 脚本、`GEORADIUS`）的应用代码，需先做兼容性评估。

---

## 联系方式

- GitHub: https://github.com/zhaoliangcn/lightkv
- Issue: https://github.com/zhaoliangcn/lightkv/issues
