FROM hub.docker.alibaba-inc.com/chorus-ci/golang:1.25 AS builder

WORKDIR /build
COPY go.mod go.sum ./

COPY . .

ENV GOPROXY=${GOPROXY:-"https://goproxy.cn/,http://gomodule-repository.aone.alibaba-inc.com,https://mirrors.aliyun.com/goproxy/,direct"} \
    GOPRIVATE=${GOPRIVATE:-"gitlab.alibaba-inc.com"} \
    GO111MODULE="on"
RUN git config --global url."git@gitlab.alibaba-inc.com:".insteadOf "https://gitlab.alibaba-inc.com/" && \
mkdir -p -m 0600 ~/.ssh && ssh-keyscan gitlab.alibaba-inc.com >> ~/.ssh/known_hosts && \
env | grep "GO"

RUN --mount=type=ssh go mod download
RUN CGO_ENABLED=1 go build -buildmode=c-shared -trimpath -ldflags="-s -w" -o sandbox-gateway.so ./cmd/sandbox-gateway/.

FROM envoyproxy/envoy:contrib-v1.37.1

COPY --from=builder /build/sandbox-gateway.so /etc/envoy/sandbox-gateway.so
# COPY envoy.yaml /etc/envoy/envoy.yaml

ENTRYPOINT ["envoy", "-c", "/etc/envoy/envoy.yaml"]
