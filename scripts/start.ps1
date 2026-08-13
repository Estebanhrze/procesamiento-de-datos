$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $projectRoot

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw 'Docker no esta instalado o no se encuentra en PATH.'
}

$dockerOutput = & docker info 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host 'Docker Desktop esta instalado, pero su motor Linux no esta disponible.' -ForegroundColor Yellow
    Write-Host 'Abre Docker Desktop y espera hasta que indique que el motor esta ejecutandose.'
    Write-Host 'Luego comprueba con: docker info'
    throw 'El motor de Docker no esta iniciado.'
}
if (-not (Test-Path -LiteralPath '.env')) {
    Copy-Item -LiteralPath '.env.example' -Destination '.env'
    Write-Host 'Se creo .env a partir de .env.example.'
}

docker compose up --build -d
if ($LASTEXITCODE -ne 0) {
    throw 'No fue posible iniciar la plataforma. Revisa: docker compose logs'
}
docker compose ps
Write-Host 'Dashboard: http://localhost:8501'
Write-Host 'Spark:     http://localhost:8080'
Write-Host 'HDFS:      http://localhost:9870'
