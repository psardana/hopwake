# The app proxy, built from the repository root:
#   docker build -f reference/energy-storage/services/app-proxy/Dockerfile -t hopwake-energy-storage-app-proxy-dotnet .
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
ARG SERVICE=reference/energy-storage/services/app-proxy/src/AppProxy

# Restore first, so a source change does not redo it.
COPY pkg/hook/dotnet/src/Hopwake.Hook/Hopwake.Hook.csproj pkg/hook/dotnet/src/Hopwake.Hook/
COPY ${SERVICE}/AppProxy.csproj ${SERVICE}/
RUN dotnet restore ${SERVICE}/AppProxy.csproj

COPY pkg/hook/dotnet/src/ pkg/hook/dotnet/src/
COPY ${SERVICE}/ ${SERVICE}/
RUN dotnet publish ${SERVICE}/AppProxy.csproj -c Release --no-restore -o /out

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /out .
ENV ASPNETCORE_HTTP_PORTS= \
    PROXY_LISTEN=:8082
EXPOSE 8082
ENTRYPOINT ["dotnet", "AppProxy.dll"]
