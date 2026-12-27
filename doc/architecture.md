# `fstore-bridge` 架构与详细设计文档

## 一、概要架构

```mermaid
flowchart LR
    subgraph Lake["统一 FStore 底层存储集群"]
        FMeta[("FMeta KV<br/>fos/objects/* & FFS ino:*/dir:*")]
        FServer[("FServer Frozen Chunks<br/>128-bit 不可变块 (Hot 3x / Cold EC)")]
    end

    FOS["fos-meta / fos-gateway (S3)"] -->|"GET /v1/events (PUT/DELETE)"| IDX["fos-indexer (:9107)<br/>Lease HA + Chunker + Embedder"]
    IDX -->|"POST /v1/records:batch<br/>DELETE /v1/records/{id}"| VDB["vecdb (HNSW + BM25 RRF)"]

    FOS -->|"ObjectMeta (BlobID, Offset, Len)"| BR["fos-ffs-bridge (:9108)<br/>零拷贝元数据投影 + 不可变读缓存"]
    BR -->|"ListBlobChunks (0 字节拷贝)"| FMeta
    BR -->|"写入 FFS ino:*/dir:*/ext/*<br/>或导出 fos ObjectMeta"| FMeta
    BR -->|"ReadFileZeroCopy 直读"| FServer
```

---

## 二、详细设计

### 1. `fos-indexer` 事件驱动同步协议
- **主备高可用（Active-Standby Lease）**：复刻 `fos-replicator` 模式，每轮消费前调用 `POST {fos-meta}/v1/leases/acquire` 抢占 `fos-indexer-leader` 分布式租约；备节点收到 `409 Conflict` 或 `acquired=false` 自动跳过，主节点宕机后租约到期秒级接管。
- **游标强安全推进**：仅当某条事件对应的 `vecdb` 批量写入或删除返回 `2xx` 后才推进规则游标 `cursors[rule.ID]`；任何上游 `5xx`/网络抖动都会保留旧游标，下轮携带确定性 `request_id = fosidx-{rule}-{seq}-{chunk}` 幂等重试。
- **增量缩容防脏数据**：内存记录 `chunkCounts[ruleID|bucket/key]`；当对象被覆写且新分块数小于旧分块数时，自动向 `vecdb` 下发尾部多余 Chunk 的 `DELETE` 请求。
- **单遍零分配本地向量化（`LocalHashEmbedder`）**：采用无堆分配单遍扫描 + 内联 64-bit FNV-1a 哈希（Unigram 权重 `1.0` + Bigram 权重 `0.5`，支持英文与 CJK 汉字切分）+ `sync.Pool` 复用浮点累加器 + L2 单位归一化。

### 2. `fos-ffs-bridge` 零拷贝双协议视图协议
- **核心前提**：`fos` 对象（含 Multipart 拼接与小对象 Pack Blob）与 `FFS` 封存文件在 FStore 底层均为不可变 `Frozen` Blob/Chunk，具备全局唯一的 128 位 `ChunkID`。
- **正向零拷贝投影（`fos` → `FFS`）**：
  1. 解析 S3 Key 路径，在 FFS 元数据命名空间（`dir:<be64(dir_ino)>:00000000/d/<name>` 与 `ino:<be64(ino)>/attr`）下递归创建不可变目录与只读文件 Inode（`mode=0444`, `immutable=true`）。
  2. 对每个 `FosBlobExtent{BlobID, Offset, Length}` 调用 `Backend.ListBlobChunks(tier, seqID)` 获取物理 128 位 Chunk 清单（**不读取任何数据字节**）。
  3. 严格按 FFS 契约（`LogicalSlotSize = 64 MiB`）将物理区间切分为永不跨槽的 `FFSExtent`，写入 `ino:<be64(ino)>/ext/<be64(slot)>/<be64(gen)>`。
- **不可变元数据读缓存**：利用 `immutable=true` 特性，投影完成后将 `(cleanPath -> {FFSInode, sorted []FFSExtent})` 缓存在 4096 容量的读写锁缓存中；`ReadFileZeroCopy` 命中缓存后跳过全部 `FMeta` 路径遍历与 `ext/` 扫描，直接调用 `Backend.ReadChunk` 从 `FServer` 读取精确字节切片。
- **反向零拷贝导出（`FFS` → `fos`）**：按 `CommitGen` 归并 FFS 文件的非空洞 Extent，反查所属 Blob 的逻辑偏移，生成标准 `FosObjectMeta`（`Extents[]` 指向完全相同的 FStore `BlobSeqID`），全程 `DataBytesCopied == 0`。
