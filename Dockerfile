# build
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/raft-kv ./cmd/server \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/raftctl ./cmd/client

# run
FROM alpine:3.21
RUN adduser -D -u 10001 raft && mkdir /data && chown raft /data
COPY --from=build /out/raft-kv /out/raftctl /usr/local/bin/
USER raft
VOLUME /data
EXPOSE 7000 8000 9000
HEALTHCHECK --interval=5s --timeout=2s CMD wget -qO- http://localhost:9000/healthz || exit 1
ENTRYPOINT ["raft-kv", "-raft-addr", ":7000", "-client-addr", ":8000", "-metrics-addr", ":9000", "-data", "/data"]
