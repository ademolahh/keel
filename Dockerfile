ARG GO_VERSION=1.27.3
ARG ALPINE_VERSION=3.23

FROM --platform=${BUILDPLATFORM} golang:${GO_VERSION}-alpine${ALPINE_VERSION} AS base
ARG TARGETOS
ARG TARGETARCH

WORKDIR /src
ENV CGO_ENABLED=0
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download && go mod verify

COPY . .
RUN GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build -trimpath -ldflags="-s -w" -o /keel ./cmd/keel

RUN mkdir -p /data/persist /data/snapshot

FROM gcr.io/distroless/static-debian13:nonroot

COPY --from=base /keel /keel
COPY --from=base --chown=nonroot:nonroot /data /data

USER nonroot:nonroot

ENTRYPOINT ["/keel"]
