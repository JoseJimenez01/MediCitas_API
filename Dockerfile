FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src
COPY Project_MediCitas_API/Project_MediCitas_API.csproj Project_MediCitas_API/
RUN dotnet restore Project_MediCitas_API/Project_MediCitas_API.csproj
COPY Project_MediCitas_API/ Project_MediCitas_API/
RUN dotnet publish Project_MediCitas_API/Project_MediCitas_API.csproj -c Release -o /app --no-restore

FROM build AS tests
COPY Project_MediCitas_API.Tests/ Project_MediCitas_API.Tests/
#Agregada la linea siguiente
#RUN dotnet restore Project_MediCitas_API.Tests/Project_MediCitas_API.Tests.csproj
RUN dotnet build Project_MediCitas_API.Tests/Project_MediCitas_API.Tests.csproj -c Release
ENTRYPOINT ["dotnet", "test", "Project_MediCitas_API.Tests/Project_MediCitas_API.Tests.csproj", "-c", "Release", "--no-build"]

FROM mcr.microsoft.com/dotnet/aspnet:8.0
WORKDIR /app
COPY --from=build /app ./
COPY --chmod=755 scripts/api-entrypoint.sh /app/api-entrypoint.sh
USER $APP_UID
EXPOSE 8080
ENTRYPOINT ["/app/api-entrypoint.sh"]
