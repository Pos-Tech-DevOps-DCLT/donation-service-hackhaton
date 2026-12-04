# syntax=docker/dockerfile:1.7

# ---------- Build stage ----------
FROM --platform=$BUILDPLATFORM golang:1.23-alpine AS builder

ARG TARGETOS=linux
ARG TARGETARCH=amd64

WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY main.go ./

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/donation-service .

# ---------- Runtime stage ----------
# distroless/static ships CA certificates (needed for HTTPS calls to AWS SQS)
# and runs as a non-root user (UID 65532).
FROM gcr.io/distroless/static-debian12:nonroot

WORKDIR /app
COPY --from=builder /out/donation-service /app/donation-service

ENV PORT=8082
EXPOSE 8082

USER nonroot:nonroot

ENTRYPOINT ["/app/donation-service"]
