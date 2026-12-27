# `fstore-bridge` — AI Data Lakehouse Bridge (`fos` ↔ `vecdb` + `fos` ↔ `FFS`)

`fstore-bridge` 打通 [`FStore`](https://github.com/youyou-myheart/FStore) 生态下的三大上层系统——对象存储 [`fos`](https://github.com/youyou-myheart/fos)、并行文件系统 [`FFS`](https://github.com/youyou-myheart/FFS) 与向量数据库 [`vecdb`](https://github.com/youyou-myheart/vecdb)，消除数据孤岛，构建统一 AI 数据底座。

## 核心组件

### 1. `fos-indexer`（事件驱动 RAG 自动向量化管道，默认 `:9107`）
- 复用 `fos-replicator` 的分布式租约 HA 模式，订阅 `fos-meta` 持久化变更流（`GET /v1/events`）。
- 对象 `PUT` 时自动流式拉取内容、语义分块（Chunking）、生成向量（内置零依赖确定性 Hash/N-gram Dense Embedder，同时支持 OpenAI 兼容 `/v1/embeddings` 接口），批量写入 `vecdb`（`POST /v1/records:batch`），同时写入 `body` 文本支持 **BM25 + 向量 RRF 混合检索**。
- 对象覆写/删除（`DELETE`）时自动清理旧 Chunk 向量，杜绝脏索引。

### 2. `fos-ffs-bridge`（`fos` S3 ↔ `FFS` POSIX 零拷贝双协议视图，默认 `:9108`）
- **正向零拷贝投影（`fos` → `FFS`）**：扫描 `fos` Bucket 对象元数据，通过 FStore `ListBlobChunks` 解析 128 位 `ChunkID`，按 FFS 规范切分到严格不跨界的 **64 MiB 逻辑槽**（`ino:<be64(ino)>` + `dir:<be64(dir)>:0` + `ext/<be64(slot)>/<be64(gen)>`），生成 `immutable=true` 的只读 POSIX 目录树，**数据面 0 字节拷贝**。
- **反向零拷贝导出（`FFS` → `fos`）**：解析 FFS 文件的区间树（高 `commit_gen` 覆盖低版本并过滤空洞），直接生成指向相同 FStore `BlobID + (Offset, Length)` 的 S3 `ObjectMeta`，立即可通过 S3 下载。
- 提供 `/v1/ffs/ls`、`/v1/ffs/read` 直接通过投影元数据从 FStore `ReadChunk` 零拷贝读取验证。

## 快速运行

```bash
go test -race -v ./...
CGO_ENABLED=1 go test -race -tags="fstore" -v ./...
```
