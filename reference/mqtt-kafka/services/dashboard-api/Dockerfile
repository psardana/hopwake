# The dashboard API, built from the repository root:
#   docker build -f reference/mqtt-kafka/services/dashboard-api/Dockerfile -t hopwake-mqtt-kafka-dashboard-api-dotnet .
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
ARG SERVICE=reference/mqtt-kafka/services/dashboard-api/src/DashboardApi

# Restore first, so a source change does not redo it.
COPY pkg/hook/dotnet/src/Hopwake.Hook/Hopwake.Hook.csproj pkg/hook/dotnet/src/Hopwake.Hook/
COPY ${SERVICE}/DashboardApi.csproj ${SERVICE}/
RUN dotnet restore ${SERVICE}/DashboardApi.csproj

COPY pkg/hook/dotnet/src/ pkg/hook/dotnet/src/
COPY ${SERVICE}/ ${SERVICE}/
RUN dotnet publish ${SERVICE}/DashboardApi.csproj -c Release --no-restore -o /out

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /out .
ENV ASPNETCORE_HTTP_PORTS= \
    DASHBOARD_LISTEN=:8082
EXPOSE 8082
ENTRYPOINT ["dotnet", "DashboardApi.dll"]
