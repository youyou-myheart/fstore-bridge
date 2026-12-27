# `fstore-bridge` 性能测试、瓶颈分析与优化报告

## 一、瓶颈分析与优化措施

### 瓶颈 1：`LocalHashEmbedder` 高频堆分配（1,565 allocs/op）
- **根因**：初版在每段文本上先用 `strings.Builder` 构造 `[]string` token 切片，再为每个 unigram/bigram 调用 `fnv.New64a()` 堆分配哈希对象和拼接字符串 `"u:" + tok`，同时为每段文本重新分配 `[]float64`。
- **优化**：改写为单遍零分配字节/rune 扫描 + 内联 64 位 FNV-1a 算术哈希（ASCII 现场小写化），并通过 `sync.Pool` 复用 `[]float64` 累加缓冲。

### 瓶颈 2：`fos-ffs-bridge` 每次读取重复穿透 FMeta 元数据
- **根因**：初版每次 `ReadFileZeroCopy` 都执行多跳 `dir:*` 路径 `Get` 与 `ino:*/ext/` `Scan` + JSON 反序列化（93 allocs/op，真实集群下产生 3–5 次 FMeta 网络 RTT）。
- **优化**：引入不可变文件元数据缓存（`fileCache`，容量 4096），投影或首次读后缓存 `(FFSInode, sorted []FFSExtent)`，后续读取 **0 次 FMeta KV RPC**，直接穿透到 FStore `ReadChunk`。

## 二、优化前后实测对比（Apple M1, Go 1.24.4）

| Benchmark | 优化前 (Before) | 优化后 (After) | 提升幅度 |
| :--- | ---: | ---: | :--- |
| `BenchmarkLocalHashEmbedder-8` (4×长文档, 128d) | `119,488 ns/op` / `56,993 B` / `1,565 allocs` | **`18,792 ns/op`** / **`2,144 B`** / **`5 allocs`** | **6.36× 提速**，内存 **`-96.2%`**，分配 **`-99.7%`** |
| `BenchmarkZeroCopyReadProjectedFile-8` (4 KiB Range) | `8,243 ns/op` / `11,764 B` / `93 allocs` | **`959.0 ns/op`** / **`8,320 B`** / **`6 allocs`** | **8.60× 提速**，分配 **`-93.5%`**，FMeta RPC → **0** |
| `TestAcceptanceGateBridge` (`-race`) | — | Embedder **263,952 docs/s**，200 次读 **0 FMeta RPC**，**0 B 拷贝** | 全部远超准入门槛 |

## 三、真实 9 节点 FStore 集群实测
- `TestLiveFStoreFosToFFSZeroCopy` 在 9 节点 FStore（5 `chunk_server` + 3 `fmeta` + 1 `fmaster`）上写入两段真实 Frozen Blob（合计 3,800 B），完成 S3→FFS 投影、跨 Chunk 零拷贝直读校验与 FFS→S3 反向导出，总耗时仅 **40 ms**，`DataBytesCopied == 0`。


---

## v2 实测结果（Apple M1, Go 1.24.4）

| 基准项 | v2 实测 | 内存/分配 | 说明 |
| :--- | :--- | :--- | :--- |
| `BenchmarkFFSProtobufCodec-8` | `211.0 ns/op` | `280 B / 7 allocs` | 零依赖 `InodeAttrPB` 线格式编解码 |
| `BenchmarkZeroCopyReadProjectedFile-8` | `1,045 ns/op` | `8,320 B / 6 allocs` | LRU 缓存命中，0 FMeta KV RPC |
| `BenchmarkLocalHashEmbedder-8` | `19,063 ns/op` | `2,144 B / 5 allocs` | 准入实测 `169,737 docs/s` |
