FROM golang:1.25-alpine AS builder

# Install dependencies
RUN apk update && \
    apk upgrade && \
    apk add --no-cache git curl bash openssh-client && \
    ssh-keyscan -H github.com >> /etc/ssh/ssh_known_hosts

WORKDIR /workspace

COPY ../go.mod go.mod
COPY ../go.sum go.sum

# Copy the go source
COPY ../cmd/agent-recovery-cli/ cmd/agent-recovery-cli/
COPY ../api api/
COPY ../pkg pkg/
COPY ../client client/
COPY ../proto proto/
COPY ../test test/

RUN git config --global url."git@gitlab.alibaba-inc.com:".insteadOf "https://gitlab.alibaba-inc.com/"
RUN mkdir -p -m 0600 ~/.ssh && ssh-keyscan gitlab.alibaba-inc.com >> ~/.ssh/known_hosts

ENV GOPROXY=${GOPROXY:-"https://goproxy.cn/,http://gomodule-repository.aone.alibaba-inc.com,https://mirrors.aliyun.com/goproxy/,direct"} \
    GOPRIVATE=${GOPRIVATE:-"gitlab.alibaba-inc.com"} \
    GO111MODULE="on"

RUN --mount=type=ssh go mod download

ARG VERSION
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags "-X main.version=${VERSION}" -a -o agent-recovery-cli ./cmd/agent-recovery-cli

# Final stage — keep bash and common diagnostic tools for ephemeral container usage
FROM registry-cn-hangzhou.ack.aliyuncs.com/dev/alpine:3.20-update AS runtime
WORKDIR /workspace
COPY --from=builder /workspace/agent-recovery-cli /workspace/agent-recovery-cli

ENV DYNAMIC_STORAGE_DRIVER_LIST="nasplugin.csi.alibabacloud.com,ossplugin.csi.alibabacloud.com"

RUN apk add --no-cache bash shadow tzdata && addgroup sudo

RUN apk --no-cache add \
        jq \
        curl \
        vim \
        net-tools \
        bind-tools \
        iproute2 \
        iputils \
        tcpdump \
        wget \
        bc && \
    mkdir -p /var/log/agent-recovery && \
    mkdir -p /configuration && \
    echo '{"annotationKeys":[],"labelKeys":[]}' > /configuration/sandbox.resume.acs.pod.persistent.content.json

CMD ["sh", "-c", "trap 'exit 0' TERM; tail -f /dev/null & wait"]
