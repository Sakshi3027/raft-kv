# build. runs on the builder's own arch and cross compiles, so an arm64
# image doesn't mean compiling under qemu
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN export CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
 && go build -trimpath -ldflags="-s -w" -o /out/raft-kv ./cmd/server \
 && go build -trimpath -ldflags="-s -w" -o /out/raftctl ./cmd/client

# image for test/jepsen: same binaries plus iptables and tc so the tests can
# cut real network links. runs as root because iptables needs it.
FROM alpine:3.21 AS jepsen
RUN apk add --no-cache iptables iproute2
COPY --from=build /out/raft-kv /out/raftctl /usr/local/bin/
ENTRYPOINT ["raft-kv", "-raft-addr", ":7000", "-client-addr", ":8000", "-metrics-addr", ":9000", "-data", "/data"]

# run
FROM alpine:3.21
RUN adduser -D -u 10001 raft && mkdir /data && chown raft /data
COPY --from=build /out/raft-kv /out/raftctl /usr/local/bin/
USER raft
VOLUME /data
EXPOSE 7000 8000 9000
HEALTHCHECK --interval=5s --timeout=2s CMD wget -qO- http://localhost:9000/healthz || exit 1
ENTRYPOINT ["raft-kv", "-raft-addr", ":7000", "-client-addr", ":8000", "-metrics-addr", ":9000", "-data", "/data"]
