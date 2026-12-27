# `fstore-bridge` 文档导航与概要总览

## 1. 概要介绍（Executive Summary）

在 AI 数据基础设施中，企业往往同时维护对象存储（存原始文档/数据集）、并行文件系统（供 GPU 集群训练读取）和向量数据库（供 Agent/RAG 检索），传统方案需要大量 ETL 数据拷贝。`fstore-bridge` 依托三大产品共享同一套 **FStore** 底座的天然优势，提供两个无状态微服务：

1. **`fos-indexer`（`:9107`）**：监听 `fos-meta` 持久化变更流（`/v1/events`），自动拉取对象正文、分块、向量化并同步到 `vecdb`（同时保留 `body` 文本支持 BM25 + 向量 RRF 混合检索）；对象更新/删除自动回收旧向量。
2. **`fos-ffs-bridge`（`:9108`）**：在 `fos` S3 与 `FFS` POSIX 之间建立**零字节拷贝双向元数据投影**——S3 数据集秒级以只读不可变 POSIX 目录树暴露给 GPU 训练，FFS 训练产出的 Checkpoint 秒级反向导出为 S3 对象。

## 2. 组件结构

| 路径 | 职责 |
| :--- | :--- |
| `internal/indexer` | 文本分块、零分配 Hash/N-gram Embedder、OpenAI Embedder、事件消费与 `vecdb` 同步引擎 |
| `internal/ffsbridge` | `fos` ↔ `FFS` 64 MiB 逻辑槽映射、不可变元数据缓存与 FStore Chunk 直读引擎 |
| `cmd/fos-indexer` | `fos-indexer` 独立微服务进程入口 |
| `cmd/fos-ffs-bridge` | `fos-ffs-bridge` 独立微服务进程入口 |
| `tests` | HTTP E2E、上游故障演练与零拷贝/性能准入测试门禁 |

## 3. 文档地图

- 架构与协议细则 → [architecture.md](architecture.md)
- 特性与规则配置 → [features.md](features.md)
- 测试与 CI 体系 → [testing.md](testing.md)
- 性能分析与优化 → [performance.md](performance.md)
- API 与运维手册 → [usage.md](usage.md)
