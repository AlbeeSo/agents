# Build the manager binary
FROM hub.docker.alibaba-inc.com/chorus-ci/golang:1.24 AS builder
ARG TARGETOS
ARG TARGETARCH
ARG VERSION
ARG NERDCTL_BRANCH

WORKDIR /workspace
# Copy the Go Modules manifests
COPY ../go.mod go.mod
COPY ../go.sum go.sum
# cache deps before building and copying source so that we don't need to re-download as much
# and so that source changes don't invalidate our downloaded layer
# Copy the go source
COPY ../cmd/agent-job/main.go cmd/main.go
COPY ../api api/
COPY ../pkg pkg/
COPY ../client client/
ENV GOPROXY=${GOPROXY:-"https://goproxy.cn/,http://gomodule-repository.aone.alibaba-inc.com,https://mirrors.aliyun.com/goproxy/,direct"} \
    GOPRIVATE=${GOPRIVATE:-"gitlab.alibaba-inc.com"} \
    GO111MODULE="on"
RUN git config --global url."git@gitlab.alibaba-inc.com:".insteadOf "https://gitlab.alibaba-inc.com/" && \
mkdir -p -m 0600 ~/.ssh && ssh-keyscan gitlab.alibaba-inc.com >> ~/.ssh/known_hosts && \
env | grep "GO" && echo "NERDCTL_BRANCH ${NERDCTL_BRANCH}"
# Build
RUN --mount=type=ssh go mod download
# the GOARCH has not a default value to allow the binary be built according to the host where the command
# was called. For example, if we call make docker-build in a local env which has the Apple Silicon M1 SO
# the docker BUILDPLATFORM arg will be linux/arm64 when for Apple x86 it will be linux/amd64. Therefore,
# by leaving it empty we can ensure that the container and binary shipped on it will have the same platform.
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} go build  -ldflags "-X main.version=${VERSION}" -a -o agent-job cmd/main.go

RUN  mkdir nerdctl-builder && cd nerdctl-builder
WORKDIR /workspace/nerdctl-builder
RUN --mount=type=ssh  git clone -b ${NERDCTL_BRANCH}  git@gitlab.alibaba-inc.com:containerd/nerdctl.git
RUN --mount=type=ssh  cd nerdctl && make
# Use distroless as minimal base image to package the manager binary
# Refer to https://github.com/GoogleContainerTools/distroless for more details
FROM registry-cn-hangzhou.ack.aliyuncs.com/dev/alpine:3.20-update
WORKDIR /


RUN set -eux; \
    rm -rf /usr/local/sbin/* && \
    rm -rf /usr/local/bin/* && \
    rm -rf /usr/sbin/* && \
    rm -rf /usr/bin/* && \
    rm -rf /sbin/* && \
    rm -rf /bin/*

COPY --from=builder /workspace/agent-job .
COPY --from=builder /workspace/nerdctl-builder/nerdctl/_output/nerdctl /usr/bin/nerdctl
USER 65532:65532

ENTRYPOINT ["/agent-job"]