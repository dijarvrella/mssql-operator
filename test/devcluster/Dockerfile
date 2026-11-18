# sqlkit image of the dev-cluster test kit (SQLOP-15). Build from the repository root:
#   docker build -f test/devcluster/Dockerfile -t <image> .
# Same pinned bases as the operator image (Dockerfile at the root).
FROM golang:1.26@sha256:4165ee6bf3b7811fd7b40373290405c83d0167dcb87ee5f29c427cdcef45ff8f AS builder
WORKDIR /workspace
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -o sqlkit ./test/devcluster/sqlkit

FROM gcr.io/distroless/static:nonroot@sha256:aafe993665bf6200db38a02c11a9351e782a84b6a45e7f33b6695638c88e3931
COPY --from=builder /workspace/sqlkit /sqlkit
USER 65532:65532
ENTRYPOINT ["/sqlkit"]
