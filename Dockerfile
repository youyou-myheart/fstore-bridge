# syntax=docker/dockerfile:1
FROM golang:1.24-alpine AS builder
WORKDIR /src
ENV GOPROXY=https://proxy.golang.org,direct
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/fos-indexer ./cmd/fos-indexer && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/fos-ffs-bridge ./cmd/fos-ffs-bridge

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /out/fos-indexer /usr/local/bin/fos-indexer
COPY --from=builder /out/fos-ffs-bridge /usr/local/bin/fos-ffs-bridge
EXPOSE 9107 9108
ENTRYPOINT ["/usr/local/bin/fos-indexer"]
