# `fstore-bridge` 特性说明文档

## 一、核心特性矩阵

| 组件 | 特性 | 说明 |
| :--- | :--- | :--- |
| **`fos-indexer`** | 多规则 Bucket/Prefix/扩展名过滤 | 支持按 `source_bucket`、`prefix`、`extensions`（如 `.md/.txt/.go`）精细路由至不同 `vecdb` Tenant/Collection |
| **`fos-indexer`** | 重叠滑动窗口分块（UTF-8/CJK 安全） | 按 rune 切分可配 `chunk_size` 与 `chunk_overlap`，不截断中文多字节字符 |
| **`fos-indexer`** | 双 Embedder 插件化 | 内置零依赖 `LocalHashEmbedder`（适合离线/测试/低成本混合检索）与 `OpenAIEmbedder`（对接任意 `/v1/embeddings`） |
| **`fos-indexer`** | 自动更新/删除一致性与租约 HA | `PUT` 覆写自动裁剪多余尾块，`DELETE` 全块回收；分布式租约支持多副本高可用部署 |
| **`fos-indexer`** | 一键混合 RAG 检索代理 | `POST /v1/search` 自动向量化查询词并转发 `vecdb` 执行 Dense + BM25 RRF 融合检索 |
| **`fos-ffs-bridge`** | S3 → POSIX 零拷贝投影 | 兼容普通对象、Multipart 多段对象、小对象 Pack 切片及 `GLACIER_EC` 冷池对象，0 字节数据搬迁 |
| **`fos-ffs-bridge`** | POSIX → S3 反向零拷贝导出 | 将 FFS 不可变文件直接导出为 `fos` `ObjectMeta`，立即可供 S3 下载 |
| **`fos-ffs-bridge`** | 不可变元数据缓存与跨 Chunk 直读 | 热点只读路径 0 次 FMeta KV RPC，支持任意偏移/长度跨 Chunk 精确区间读 |

## 二、边界与限制
- `fos-ffs-bridge` 投影生成的 FFS 文件为**只读不可变视图（`immutable=true`, `mode=0444`）**，不对 S3 源对象执行就地随机改写；若 S3 对象覆盖，可重新执行投影更新目录项指向新 Inode。
- `fos-indexer` 单对象默认拉取上限 `16 MiB`（防止超大二进制对象打爆内存），建议通过 `extensions` 过滤文本/代码/文档类对象。


---

## v2 生产化增强特性（2026-12）

### `fos-indexer`
- **FMeta KV 持久化状态**：通过 `StateBackend`（CLI `--fstore-master` + `--fstore-hot-pool`）将 `rules`、`cursors`、`chunkCounts` 与 `dlq` 持久化到 `fos-indexer-state` 路由组；进程重启或主备切主后精确断点续传，且 `DELETE` 对象能完整删除多 Chunk 历史向量、不残留孤儿数据。
- **按 Key 保序并发 Worker Pool + 重试 + DLQ**：不同对象并发拉取/切片/向量化，同一对象的 PUT/DELETE 严格保序；支持严格游标模式（`EnableDLQ=false`）与毒丸隔离 DLQ 模式（`EnableDLQ=true`，提供 `GET /v1/dlq` 与 `POST /v1/dlq/retry`）。
- **多格式语义切片器**：新增 `ChunkDocument`，原生支持 Markdown 按标题层级切分、Go/Python/JS/TS/Rust/C++/Java 按函数/类型边界切分、HTML 标签清洗与纯 Go PDF（含 `FlateDecode` 压缩流）文本提取。
- **OpenAI Embedder 批处理与限流退避**：自动按 `MaxBatchSize` 拆分大批量请求，对 HTTP 429/5xx 指数退避重试。

### `fos-ffs-bridge`
- **真 `FFS` Protobuf 线格式对齐**：默认 `MetaFormat=protobuf`，按 `FFS/proto/ffs_meta.proto` 精确字段号编码 `InodeAttrPB`、`DentryPB`、`ExtentPB`，读取自动兼容 JSON 与 Protobuf，供真实 `FFS` FUSE/POSIX 客户端直读。
- **FMeta CAS 分布式 Inode 号段分配器**：每次原子预分配 1024 个 Inode 号段（`ffs-ino-alloc`），多实例与重启零冲突。
- **跨协议共享 Blob 引用计数与实时镜像同步**：`ProjectObjectToFFS`/`UnprojectPath` 维护 `ffs-blob-refs` 引用计数，支持 `SyncFosEventsOnce`（CLI `--fos-meta`）持续监听 `fos /v1/events` 自动投影与清理；`ReadFileZeroCopy` 采用 4 MiB 安全分片读与 `pkg/lru` 缓存。
- **治理与部署**：全服务集成 `httpx`（鉴权/限流/Trace-ID/Prometheus 延迟直方图/TLS），新增 `Dockerfile` 与 `deploy/docker-compose.yml`。


---

## v0.3.0 RAG 溯源、FFS 深度兼容与 Kubernetes Helm

- **`fos-indexer` SHA-256 向量 LRU 缓存 + RAG 重排带引用溯源**：默认启用 `CachedEmbedder`（文档局部更新时跳过未变 Chunk 的 Embedding 调用）；新增 `POST /v1/rag/query` 进行 3× 召回、去重、词法+向量混合重排，并输出带 `s3://bucket/key#chunk-N` 引用编号的 LLM 上下文块。
- **`fos-ffs-bridge` `FFS` Inline 小文件与目录分片感知**：完整解析 `InodeAttrPB` 的 `layout_type=LAYOUT_INLINE`（直接读 `ino:<ino>/inline`，0 ChunkServer 跳数）与 `dir_shard_count > 1`（按 `fnv1a32(name)%shardCount` 路由 `dir:<ino>:<bucket>`）；新增批量投影接口 `POST /v1/project/batch`。
- **Kubernetes Helm Chart**：新增 `deploy/helm/`（支持多副本 Leader 选主与 Protobuf 镜像配置）。
