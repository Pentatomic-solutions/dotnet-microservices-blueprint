ARG DOTNET_VERSION=10.0
FROM mcr.microsoft.com/dotnet/sdk:${DOTNET_VERSION} AS build
ARG PROJECT_PATH
ARG ASSEMBLY_NAME
WORKDIR /src

COPY Directory.Build.props Directory.Packages.props ./
COPY src/ ./src/
RUN dotnet restore "${PROJECT_PATH}"
RUN dotnet publish "${PROJECT_PATH}" -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:${DOTNET_VERSION} AS runtime
ARG ASSEMBLY_NAME
WORKDIR /app
RUN useradd --create-home --uid 10001 appuser
COPY --from=build /app/publish .
USER appuser
ENV ASPNETCORE_URLS=http://+:8080
ENV DOTNET_ENTRY_DLL="${ASSEMBLY_NAME}.dll"
EXPOSE 8080
ENTRYPOINT ["sh", "-c", "exec dotnet \"/app/${DOTNET_ENTRY_DLL}\""]
