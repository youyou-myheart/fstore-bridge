# `fstore-bridge` 测试体系文档

## 一、五层测试矩阵

| 测试层级 | 命令 / 位置 | 覆盖重点 |
| :--- | :--- | :--- |
| **1. 单元测试 (UT)** | `make ut` (`./internal/...`) | UTF-8/CJK 分块、Embedder L2 归一化与相似度单调性、OpenAI HTTP 客户端、S3↔FFS 跨 Chunk 投影与反向导出 |
| **2. 端到端测试 (E2E)** | `make e2e` (`./tests/...`) | `fos-ffs-bridge` 完整 HTTP 投影/直读/反向导出链路；`fos-indexer` `PUT -> Search -> DELETE` 全生命周期 |
| **3. 故障与混沌测试 (Fault)** | `make fault` (`./tests/...`) | `vecdb` 返回 `503` 时游标绝不前跳 + 恢复后自动补录；租约被占时备节点静默跳过（`SkippedStandby=true`） |
| **4. 准入测试门禁 (Gate)** | `make gate` (`./tests/...`) | 强制校验 `DataBytesCopied == 0`、200 次缓存零拷贝读 `FMeta Get/Scan == 0`、Embedder 吞吐 `>= 10,000 docs/s` |
| **5. CI 流水线 & 真实 FStore 联调** | `make pipeline` / `.github/workflows/ci.yml` / `TestLiveFStoreFosToFFSZeroCopy` | Linux 真实 9 节点 FStore 上写入真实 `Frozen` Blob → 零拷贝投影 → 直读 `FServer` Chunk 逐字节校验 |

## 二、常用测试命令

```bash
# 本地完整流水线
make pipeline

# 分层执行
make ut
make e2e
make fault
make gate
make bench

# Linux 真实 9 节点 FStore 零拷贝验证
FSTORE_MASTER=127.0.0.1:8090 FSTORE_HOT_POOL=eco-hot \
CGO_ENABLED=1 go test -race -count=1 -v -tags="fstore" ./...
```
