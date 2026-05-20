# Build the manager binary
FROM hub.docker.alibaba-inc.com/chorus-ci/golang:1.25 AS builder
ARG TARGETOS
ARG TARGETARCH
ARG VERSION

WORKDIR /workspace
# Copy the Go Modules manifests
COPY ../go.mod go.mod
COPY ../go.sum go.sum
# cache deps before building and copying source so that we don't need to re-download as much
# and so that source changes don't invalidate our downloaded layer

# Copy the go source
# Copy the whole cmd/agent-sandbox-controller directory (not just main.go) so that
# sibling files like inner.go are linked into the binary. Without this, blank-imports
# placed in inner.go (e.g. enterprise SecurityTokenPropagator registration in
# pkg/utils/identityutils/core/inner_security_token_propagator.go) would be silently
# dropped and their init() would never run.
COPY ../cmd/agent-sandbox-controller/ cmd/agent-sandbox-controller/
COPY ../api api/
COPY ../pkg pkg/
COPY ../client client/
COPY ../proto proto/
COPY ../test test/

ENV GOPROXY=${GOPROXY:-"https://goproxy.cn/,http://gomodule-repository.aone.alibaba-inc.com,https://mirrors.aliyun.com/goproxy/,direct"} \
    GOPRIVATE=${GOPRIVATE:-"gitlab.alibaba-inc.com"} \
    GO111MODULE="on"
RUN git config --global url."git@gitlab.alibaba-inc.com:".insteadOf "https://gitlab.alibaba-inc.com/" && \
mkdir -p -m 0600 ~/.ssh && ssh-keyscan gitlab.alibaba-inc.com >> ~/.ssh/known_hosts && \
env | grep "GO"
# Build
RUN --mount=type=ssh go mod download
# the GOARCH has not a default value to allow the binary be built according to the host where the command
# was called. For example, if we call make docker-build in a local env which has the Apple Silicon M1 SO
# the docker BUILDPLATFORM arg will be linux/arm64 when for Apple x86 it will be linux/amd64. Therefore,
# by leaving it empty we can ensure that the container and binary shipped on it will have the same platform.
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} go build  -ldflags "-X main.version=${VERSION}" -a -o manager ./cmd/agent-sandbox-controller

# Use distroless as minimal base image to package the manager binary
# Refer to https://github.com/GoogleContainerTools/distroless for more details
FROM registry-cn-hangzhou.ack.aliyuncs.com/dev/alpine:3.20-update
WORKDIR /

RUN apk add --no-cache tzdata

RUN mkdir -p /home/nonroot/sandbox-controller-webhook-certs && \
    chmod 777 /home/nonroot/sandbox-controller-webhook-certs && \
    chown 65532:65532 /home/nonroot/sandbox-controller-webhook-certs \

RUN set -eux; \
    rm -rf /usr/local/sbin/* && \
    rm -rf /usr/local/bin/* && \
    rm -rf /usr/sbin/* && \
    rm -rf /usr/bin/* && \
    rm -rf /sbin/* && \
    rm -rf /bin/*

COPY --from=builder /workspace/manager .
USER 65532:65532

ENTRYPOINT ["/manager"]