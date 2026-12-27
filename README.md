# `fstore-bridge` — AI Data Lakehouse Bridge (`fos` ↔ `vecdb` + `fos` ↔ `FFS`)

`fstore-bridge` 打通 [`FStore`](https://github.com/youyou-myheart/FStore) 生态下的三大上层系统——对象存储 [`fos`](https://github.com/youyou-myheart/fos)、并行文件系统 [`FFS`](https://github.com/youyou-myheart/FFS) 与向量数据库 [`vecdb`](https://github.com/youyou-myheart/vecdb)，消除 AI 训练、知识库与归档之间的数据孤岛。

## 文档目录（`doc/`）

| 文档 | 内容说明（概要 + 详细） |
| :--- | :--- |
| [doc/README.md](doc/README.md) | 项目概要总览、双服务架构速查与文档导航 |
| [doc/architecture.md](doc/architecture.md) | 事件驱动 RAG 管道与 `fos` ↔ `FFS` 64 MiB 逻辑槽零拷贝双协议视图详细设计 |
| [doc/features.md](doc/features.md) | 特性矩阵、分块/向量化策略、租约 HA、零拷贝元数据投影与反向导出说明 |
| [doc/testing.md](doc/testing.md) | UT / CI 流水线 / 准入测试门禁 / HTTP E2E / 故障注入与真实 9 节点 FStore 联调手册 |
| [doc/performance.md](doc/performance.md) | 性能剖析与优化报告（Embedder **6.36× 提速 / 分配降 99.7%**，零拷贝读 **8.6× 提速 / 0 FMeta RPC**） |
| [doc/usage.md](doc/usage.md) | 快速启动、完整 HTTP REST API 参考、OpenAI Embedding 接入与排障指南 |

## 快速开始

```bash
# 运行完整本地 CI 流水线（vet + UT + E2E + Fault + Gate + Bench）
make pipeline

# Linux 真实 FStore 零拷贝联调
CGO_ENABLED=1 make test-fstore
```
