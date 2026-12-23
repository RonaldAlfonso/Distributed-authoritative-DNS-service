# One node of the service, in Go (docs/operations.md). Two stages: the official Go toolchain, pinned by digest, builds one static binary
# from the standard library only; the image that runs holds that binary and nothing else.
FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /p18-node ./cmd/p18-node

FROM scratch
COPY --from=build /p18-node /p18-node
# 7000 peers (TCP), 5353 DNS (UDP and TCP), 8800 administration (HTTP). Run it with --user and a volume on /data, as deploy.py does.
EXPOSE 7000/tcp 5353/udp 5353/tcp 8800/tcp
ENTRYPOINT ["/p18-node"]
