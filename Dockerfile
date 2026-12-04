# Multi-stage build: one static binary, no runtime dependencies.
#
#   docker build -t teton .
#   docker run --rm --network host \
#     -e DATABASE_URL=postgres://teton:teton@localhost:5432/teton?sslmode=disable teton
#
# With --network host the service listens on the host's :8080 and reaches the
# database at the same DSN the host flow uses. On the compose network instead:
# --network teton_default, DATABASE_URL=...@db:5432/teton?sslmode=disable, and
# -p 8080:8080.

# Pinned: the toolchain is part of the artifact, and the CI tests this exact
# version. Bump it in one commit with the CI matrix.
FROM golang:1.26.11 AS build
WORKDIR /src
COPY . .
# The vendor directory is committed, so the build needs no network access.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/teton ./cmd/teton

FROM scratch
COPY --from=build /out/teton /teton
EXPOSE 8080
ENTRYPOINT ["/teton"]
