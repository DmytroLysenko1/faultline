ARG GO_IMAGE=golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e
ARG RUNTIME_IMAGE=gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab

FROM ${GO_IMAGE} AS build

WORKDIR /src
ENV CGO_ENABLED=0 \
    GOTOOLCHAIN=local

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY cmd ./cmd
COPY internal ./internal
COPY pkg ./pkg

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -ldflags="-w" -o /out/faultline ./cmd/faultline

FROM ${RUNTIME_IMAGE} AS runtime

COPY --from=build /out/faultline /faultline

ARG BUILD_COMMIT
ARG BUILD_COMMIT_TIME
ARG BUILD_MODIFIED
ENV BUILD_COMMIT=${BUILD_COMMIT} \
    BUILD_COMMIT_TIME=${BUILD_COMMIT_TIME} \
    BUILD_MODIFIED=${BUILD_MODIFIED}

USER 65532:65532
EXPOSE 4317 4318 8080
ENTRYPOINT ["/faultline", "all"]
