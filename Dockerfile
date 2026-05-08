# ─── Stage 1: Build ───────────────────────────────────────────────────────────
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

# Copy csproj and restore dependencies (cached layer)
COPY ["NotificationRabbitMQ/NotificationRabbitMQ.csproj", "NotificationRabbitMQ/"]
RUN dotnet restore "NotificationRabbitMQ/NotificationRabbitMQ.csproj"

# Copy the rest of the source and publish
COPY . .
WORKDIR "/src/NotificationRabbitMQ"
RUN dotnet publish "NotificationRabbitMQ.csproj" \
    -c Release \
    -o /app/publish \
    --no-restore

# ─── Stage 2: Runtime ─────────────────────────────────────────────────────────
FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app

# Create a non-root user for security (Debian-based image uses groupadd/useradd)
RUN groupadd --system appgroup && useradd --system --gid appgroup appuser
USER appuser

COPY --from=build /app/publish .

EXPOSE 8080

ENTRYPOINT ["dotnet", "NotificationRabbitMQ.dll"]
