FROM golang:1.24.8-bookworm AS build
ARG MINIO_VERSION=RELEASE.2025-10-15T17-29-55Z
ARG MC_VERSION=RELEASE.2025-08-13T08-35-41Z
ENV CGO_ENABLED=0 GOBIN=/out
RUN go install "github.com/minio/minio@${MINIO_VERSION}" \
    && go install "github.com/minio/mc@${MC_VERSION}"

FROM debian:bookworm-slim
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/ /usr/local/bin/
USER 1000:1000
ENTRYPOINT ["/usr/local/bin/minio"]
