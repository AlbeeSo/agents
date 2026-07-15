FROM golang:1.26-alpine AS builder

# Install dependencies
RUN apk update && \
    apk upgrade && \
    apk add --no-cache git curl bash openssh-client && \
    ssh-keyscan -H github.com >> /etc/ssh/ssh_known_hosts


RUN git config --global url."git@gitlab.alibaba-inc.com:".insteadOf "https://gitlab.alibaba-inc.com/"
RUN mkdir -p -m 0600 ~/.ssh && ssh-keyscan gitlab.alibaba-inc.com >> ~/.ssh/known_hosts

WORKDIR /go/src

RUN --mount=type=ssh git clone git@gitlab.alibaba-inc.com:serverlessinfra/infra-envd.git -b 2026.22-opt-v1
RUN cd infra-envd/packages/envd && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -a -o bin/envd
ARG CACHE_BUSTER=1
RUN rm -rf e2b-validation
RUN --mount=type=ssh git clone git@gitlab.alibaba-inc.com:qiuyuanhui.qyh/e2b-validation.git -b acs.v0.4
RUN cd e2b-validation/cmd_v2 && git log && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o sandbox-runtime-storage main.go

# Use distroless as minimal base image to package the manager binary
# Refer to https://github.com/GoogleContainerTools/distroless for more details
FROM registry-cn-hangzhou.ack.aliyuncs.com/dev/alpine:3.20-update AS runtime
WORKDIR /workspace
COPY --from=builder /go/src/infra-envd/packages/envd/bin/envd /workspace/envd
COPY --from=builder /go/src/e2b-validation/cmd_v2/sandbox-runtime-storage /workspace/sandbox-runtime-storage
COPY "../cmd/agent-runtime/entrypoint_inner.sh" /workspace/entrypoint_inner.sh
COPY ../pkg/agent-runtime/envd-run.sh /workspace/envd-run.sh
COPY ../pkg/agent-runtime/script/run_with_envs.sh /workspace/run_with_envs.sh
COPY ../pkg/agent-runtime/script/run_with_envs.sh /mnt/envd/run_with_envs.sh

RUN apk add --no-cache bash shadow && addgroup sudo && chmod +x /workspace/run_with_envs.sh /mnt/envd/run_with_envs.sh
CMD ["sh", "-c", "trap 'exit 0' TERM; tail -f /dev/null & wait"]
