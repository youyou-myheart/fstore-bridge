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
