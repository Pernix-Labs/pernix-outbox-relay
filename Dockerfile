# Global args: must precede the first FROM to be usable in FROM ${BASE_IMAGE}.
ARG BASE_IMAGE=mcr.microsoft.com/dotnet/aspnet:10.0

FROM ${BASE_IMAGE} AS runtime-base

FROM mcr.microsoft.com/dotnet/sdk:10.0.401 AS build
WORKDIR /src

# librdkafka ssl.ca.location=probe needs the system CA bundle (spec 2026-11-30-kafka-oauthbearer-auth Req2 AC5).
# Checked here so a shell-less (chiseled) BASE_IMAGE still fails the build when the bundle is missing or empty.
COPY --from=runtime-base /etc/ssl/certs/ca-certificates.crt /tmp/runtime-ca-check.crt
RUN test -s /tmp/runtime-ca-check.crt

COPY ["global.json", "Directory.Build.props", "Directory.Packages.props", "NuGet.Config", "./"]
COPY ["src/RelayPackage.props", "src/"]
COPY ["src/Pernix.OutboxRelay.Host/Pernix.OutboxRelay.Host.csproj", "src/Pernix.OutboxRelay.Host/"]
COPY ["src/Pernix.OutboxRelay.Hosting/Pernix.OutboxRelay.Hosting.csproj", "src/Pernix.OutboxRelay.Hosting/"]
COPY ["src/Pernix.OutboxRelay.Core/Pernix.OutboxRelay.Core.csproj", "src/Pernix.OutboxRelay.Core/"]
COPY ["src/Pernix.OutboxRelay.Outbox.PostgreSql/Pernix.OutboxRelay.Outbox.PostgreSql.csproj", "src/Pernix.OutboxRelay.Outbox.PostgreSql/"]
COPY ["src/Pernix.OutboxRelay.Destination.Kafka/Pernix.OutboxRelay.Destination.Kafka.csproj", "src/Pernix.OutboxRelay.Destination.Kafka/"]
COPY ["src/Pernix.OutboxRelay.Destination.Http/Pernix.OutboxRelay.Destination.Http.csproj", "src/Pernix.OutboxRelay.Destination.Http/"]
COPY ["src/Pernix.OutboxRelay.Credentials.Google/Pernix.OutboxRelay.Credentials.Google.csproj", "src/Pernix.OutboxRelay.Credentials.Google/"]

RUN dotnet restore src/Pernix.OutboxRelay.Host/Pernix.OutboxRelay.Host.csproj

COPY ["src/", "src/"]
RUN dotnet publish src/Pernix.OutboxRelay.Host/Pernix.OutboxRelay.Host.csproj -c Release --no-restore -o /app/publish

FROM ${BASE_IMAGE} AS final

ARG BUILD_VERSION=1.0.0
ARG BUILD_COMMIT=unknown

ENV SERVICE_NAME=outbox-relay \
    SERVICE_VERSION=$BUILD_VERSION \
    SERVICE_COMMIT=$BUILD_COMMIT \
    KESTREL__ENDPOINTS__DIAGNOSTICS__URL=http://+:5612

LABEL org.opencontainers.image.revision=$BUILD_COMMIT \
      org.opencontainers.image.version=$BUILD_VERSION \
      org.opencontainers.image.title=outbox-relay

# CVE-2026-136270: aspnet:10.0 ships glibc 2.39-0ubuntu8.12, fixed in 2.39-0ubuntu8.13 (noble-security).
# Requires a BASE_IMAGE with apt and a shell; remove once the base image carries the fix.
RUN apt-get update \
 && apt-get install -y --no-install-recommends --only-upgrade libc6 libc-bin \
 && rm -rf /var/lib/apt/lists/*

EXPOSE 5612
WORKDIR /app
COPY --from=build --chown=1654:1654 /app/publish .
USER 1654:1654

# Exec form so SIGTERM reaches dotnet as PID 1.
ENTRYPOINT ["dotnet", "Pernix.OutboxRelay.Host.dll"]
