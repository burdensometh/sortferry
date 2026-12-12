ARG GO_IMAGE=forgecache-go:1.24.2-aliyun-20261125
FROM ${GO_IMAGE} AS app
ARG GOPROXY=https://mirrors.aliyun.com/goproxy/,https://proxy.golang.org,direct
ENV PATH=/opt/forgecache-go-1.24.2/bin:${PATH} GOPROXY=${GOPROXY} GOTOOLCHAIN=local CGO_ENABLED=0
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY stableorder ./stableorder
COPY runwriter ./runwriter
COPY publish ./publish
COPY merge ./merge
COPY cursor ./cursor
COPY verify ./verify
COPY cmd ./cmd
COPY internal ./internal
RUN go build -mod=readonly -trimpath -o /out/sortferry ./cmd/sortferry

FROM app AS checked
RUN go version && go vet -mod=readonly ./... && go test -mod=readonly -count=1 ./...

FROM ghcr.io/astral-sh/uv:python3.12-alpine AS client
COPY --from=app /out/sortferry /usr/local/bin/sortferry
COPY ops/scenario.py /opt/sortferry/scenario.py
COPY ops/driver.py /opt/sortferry/driver.py
COPY ops/model_smoke.py /opt/sortferry/model_smoke.py
COPY ops/follow_smoke.py /opt/sortferry/follow_smoke.py
USER 1000:1000
WORKDIR /tmp
ENTRYPOINT ["python3", "-B"]

FROM scratch AS service
COPY --from=app /out/sortferry /sortferry
USER 1000:1000
ENTRYPOINT ["/sortferry"]
