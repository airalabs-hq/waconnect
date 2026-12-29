# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder
WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=auto

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN go build -trimpath -ldflags="-s -w" -o /out/waconnect ./cmd/waconnect

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata ffmpeg wget \
    && addgroup -S -g 1000 waconnect \
    && adduser -S -u 1000 -G waconnect -h /data waconnect \
    && mkdir -p /data && chown -R waconnect:waconnect /data

COPY --from=builder /out/waconnect /usr/local/bin/waconnect

USER waconnect
WORKDIR /data
VOLUME ["/data"]

EXPOSE 18742

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD wget -qO- http://127.0.0.1:18742/healthz || exit 1

ENTRYPOINT ["waconnect"]
CMD ["serve", "--dir", "/data", "--addr", "0.0.0.0:18742", "--allow-non-loopback"]
