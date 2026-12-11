# syntax=docker/dockerfile:1.29.0@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183

ARG GO_VERSION=1.27.5
ARG ALPINE_VERSION=3.24

FROM golang:${GO_VERSION}-alpine3.24 AS build
RUN apk add --no-cache --upgrade ca-certificates=20261020-r0 ca-certificates-bundle=20261020-r0
RUN apk add --no-cache ca-certificates git
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 GOEXPERIMENT=simd GOOS=linux go build -trimpath \
    -ldflags="-s -w -X github.com/openclaw/gitcrawl/internal/cli.version=${VERSION}" \
    -o /out/gitcrawl ./cmd/gitcrawl

FROM alpine:${ALPINE_VERSION}
RUN apk add --no-cache --upgrade ca-certificates=20261020-r0 ca-certificates-bundle=20261020-r0
RUN apk add --no-cache ca-certificates git openssh-client tzdata \
    && adduser -D -u 10001 -h /home/gitcrawl gitcrawl \
    && mkdir -p /data/config /data/data /data/cache /data/state \
    && chown -R gitcrawl:gitcrawl /data
ENV HOME=/home/gitcrawl \
    XDG_CONFIG_HOME=/data/config \
    XDG_DATA_HOME=/data/data \
    XDG_CACHE_HOME=/data/cache \
    XDG_STATE_HOME=/data/state
VOLUME ["/data"]
WORKDIR /data
COPY --from=build /out/gitcrawl /usr/local/bin/gitcrawl
USER gitcrawl
ENTRYPOINT ["gitcrawl"]
CMD ["--help"]
