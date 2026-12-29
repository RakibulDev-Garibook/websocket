# Build stage: compile pure Dart server into a small native binary
FROM dart:stable AS build

WORKDIR /app
COPY server.dart ./
RUN dart compile exe server.dart -o /app/server

# Runtime stage: lightweight container with just the binary + visual UI
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=build /app/server /app/server
COPY index.html /app/index.html

EXPOSE 8080
CMD ["/app/server"]
