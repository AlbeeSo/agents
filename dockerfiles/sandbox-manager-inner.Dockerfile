# Build stage
FROM hub.docker.alibaba-inc.com/chorus-ci/golang:1.25 AS builder

WORKDIR /app

# Copy go mod and sum files
COPY ../go.mod go.sum ./

# Copy the source code
COPY ../cmd/sandbox-manager ./cmd/sandbox-manager
COPY ../pkg ./pkg
COPY ../api  ./api
COPY ../client ./client
COPY ../proto ./proto
COPY ../test ./test

ENV GOPROXY=${GOPROXY:-"https://goproxy.cn/,http://gomodule-repository.aone.alibaba-inc.com,https://mirrors.aliyun.com/goproxy/,direct"} \
    GOPRIVATE=${GOPRIVATE:-"gitlab.alibaba-inc.com"} \
    GO111MODULE="on"
RUN git config --global url."git@gitlab.alibaba-inc.com:".insteadOf "https://gitlab.alibaba-inc.com/" && \
mkdir -p -m 0600 ~/.ssh && ssh-keyscan gitlab.alibaba-inc.com >> ~/.ssh/known_hosts && \
env | grep "GO"
# Build
RUN --mount=type=ssh go mod download

# Build the binary
RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o sandbox-manager ./cmd/sandbox-manager

# Final stage
FROM registry-cn-hangzhou.ack.aliyuncs.com/dev/alpine:3.20-update as runtime

RUN apk add --no-cache tzdata

RUN sed -i 's/dl-cdn.alpinelinux.org/mirrors.aliyun.com/g' /etc/apk/repositories && \
    apk --no-cache add ca-certificates && \
    rm -rf /usr/local/sbin/* && \
    rm -rf /usr/local/bin/* && \
    rm -rf /usr/sbin/* && \
    rm -rf /usr/bin/* && \
    rm -rf /sbin/* && \
    rm -rf /bin/*

WORKDIR /
# Copy the binary from builder stage
COPY --from=builder /app/sandbox-manager .
USER 65532:65532

# Expose port
EXPOSE 8080

# Run the binary
CMD ["/sandbox-manager"]
