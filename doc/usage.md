# `fstore-bridge` 使用介绍与运维指南

## 一、快速启动

### 1. 启动 `fos-indexer`（S3 → `vecdb` 自动向量化）
```bash
go build -o bin/fos-indexer ./cmd/fos-indexer
./bin/fos-indexer \
  -listen=:9107 \
  -fos-meta=http://127.0.0.1:9101 \
  -fos-gateway=http://127.0.0.1:9100 \
  -vecdb=http://127.0.0.1:8080 \
  -vecdb-token=your-vecdb-token \
  -holder-id=indexer-node-1 \
  -embed-dim=128
```
> 如需接入外部模型（如 OpenAI / vLLM Embedding 服务），追加 `-embed-api=https://api.openai.com -embed-key=$API_KEY -embed-model=text-embedding-3-small`。

### 2. 配置索引规则与混合检索
```bash
# 创建自动索引规则
curl -s -X POST http://127.0.0.1:9107/v1/rules -H 'Content-Type: application/json' -d '{
  "id": "kb-docs",
  "source_bucket": "knowledge",
  "prefix": "docs/",
  "extensions": [".md", ".txt"],
  "chunk_size": 512,
  "chunk_overlap": 64,
  "tenant_id": "acme",
  "collection": "rag",
  "enabled": true
}'

# 手动触发一轮同步并查看统计
curl -s -X POST http://127.0.0.1:9107/v1/index/run-once

# 混合 RAG 检索（Dense + BM25 RRF）
curl -s -X POST http://127.0.0.1:9107/v1/search -H 'Content-Type: application/json' -d '{
  "query": "FStore Paxos erasure coding",
  "k": 5,
  "tenant_id": "acme",
  "collection": "rag"
}'
```

---

### 3. 启动 `fos-ffs-bridge`（S3 ↔ FFS 零拷贝桥接）
```bash
# Linux 生产模式（连接真实 FStore）
CGO_ENABLED=1 go build -tags="fstore" -o bin/fos-ffs-bridge ./cmd/fos-ffs-bridge
./bin/fos-ffs-bridge \
  -listen=:9108 \
  -fstore-master=10.0.0.10:8090 \
  -fstore-hot-pool=eco-hot \
  -fstore-cold-pool=eco-cold
```

### 4. `fos-ffs-bridge` HTTP API 速查

| 接口 | 说明 |
| :--- | :--- |
| `POST /v1/project/fos-to-ffs` | 将 `FosObjectMeta` 零拷贝投影至指定 `mount_prefix` 下的 FFS 目录树 |
| `POST /v1/export/ffs-to-fos` | 将 FFS 文件零拷贝反向导出为 `FosObjectMeta` |
| `GET /v1/ffs/ls?path=/s3/...` | 列出投影后的 FFS 目录项 |
| `GET /v1/ffs/read?path=...&offset=0&length=4096` | 直接按 FFS Extent 元数据从 FStore Chunk 零拷贝读取区间字节 |
| `GET /v1/stats` | 查看累计投影文件数、映射字节数与 `data_bytes_copied`（恒为 `0`） |
| `GET /healthz` | 健康检查探针 |


---

## v2 Docker 与新增命令行参数

```bash
# 使用 Docker Compose 一键启动双桥服务
docker compose -f deploy/docker-compose.yml up --build

# fos-indexer 持久化状态 + 并发 Worker + DLQ + 鉴权限流
./bin/fos-indexer \
  --listen=:9107 --workers=4 --enable-dlq=true \
  --fstore-master=127.0.0.1:8100 --fstore-hot-pool=default \
  --auth-token=secret --rate-limit-rps=200

# fos-ffs-bridge Protobuf 模式 + 实时 S3 事件镜像同步
./bin/fos-ffs-bridge \
  --listen=:9108 --meta-format=protobuf \
  --fstore-master=127.0.0.1:8100 --fstore-hot-pool=default --fstore-cold-pool=ec_cold \
  --fos-meta=http://127.0.0.1:9101 --sync-mount=s3-mirror
```
