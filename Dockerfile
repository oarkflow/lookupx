# syntax=docker/dockerfile:1

# Build stage. The Go version matches go.mod; bump both together.
FROM golang:1.27-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath \
      -ldflags="-s -w -X main.version=${VERSION}" \
      -o /out/lookupx ./cmd/lookupx

# Runtime stage: distroless, non-root, no shell.
FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=build /out/lookupx /app/lookupx
COPY config/lookupx.bcl /app/config/lookupx.bcl
COPY web /app/web
VOLUME ["/app/data"]
EXPOSE 8089
# LOOKUPX_SESSION_SECRET must be provided at runtime (>= 32 chars).
ENV ADDR=0.0.0.0:8089 \
    LOOKUPX_CONFIG=/app/config/lookupx.bcl \
    LOOKUPX_DATA_DIR=/app/data/indexes \
    LOOKUPX_WEB_DIR=/app/web
USER nonroot:nonroot
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD ["/app/lookupx", "healthcheck"]
ENTRYPOINT ["/app/lookupx", "serve"]
