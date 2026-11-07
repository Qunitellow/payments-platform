# Поднимает всю платформу в локальном Kubernetes (kind) одной командой:
#   pwsh deploy/kind/up.ps1            # кластер, сборка, образы, манифесты
#   pwsh deploy/kind/up.ps1 -SkipBuild # без mvn package, если jar уже собраны
# Нужны Docker, kind, kubectl, Java 21 и Maven. Шлюз после запуска: http://localhost:18080
param(
    [switch]$SkipBuild
)

$ErrorActionPreference = 'Stop'
$Cluster = 'payments'
$Version = '0.1.0'
$Services = 'api-gateway', 'payment-service', 'fraud-service', 'notification-service'
# Сторонние образы из манифестов deploy/k8s
$InfraImages = 'postgres:17', 'apache/kafka:4.0.0', 'redis:7', 'busybox:1.36'
$Root = Resolve-Path (Join-Path $PSScriptRoot '../..')
Set-Location $Root

function Invoke-Native([string]$What, [scriptblock]$Command) {
    Write-Host "==> $What" -ForegroundColor Cyan
    & $Command
    if ($LASTEXITCODE -ne 0) { throw "Не удалось: $What (код $LASTEXITCODE)" }
}

# kind load docker-image падает на многоплатформенных образах в хранилище containerd Docker Desktop
# ("content digest ... not found"): в индексе есть все архитектуры, а слои скачаны только для одной.
# Поэтому сохраняем образ только под архитектуру узла и грузим архивом
$Arch = docker version --format '{{.Server.Arch}}'
function Import-Image([string]$Image) {
    $archive = Join-Path ([IO.Path]::GetTempPath()) ("kind-" + ($Image -replace '[/:]', '_') + '.tar')
    try {
        Invoke-Native "Сохраняю $Image (linux/$Arch)" { docker save --platform "linux/$Arch" -o $archive $Image }
        Invoke-Native "Загружаю $Image в kind" { kind load image-archive $archive --name $Cluster }
    } finally {
        Remove-Item $archive -ErrorAction SilentlyContinue
    }
}

$existing = kind get clusters 2>$null
if ($existing -notcontains $Cluster) {
    # kind передаёт HTTP(S)_PROXY с хоста в узел. Прокси на 127.0.0.1/localhost внутри узла указывает
    # на сам узел и ломает скачивание образов, поэтому такой прокси в кластер не передаём
    foreach ($name in 'HTTP_PROXY', 'HTTPS_PROXY', 'http_proxy', 'https_proxy') {
        $value = [Environment]::GetEnvironmentVariable($name)
        if ($value -match '://(127\.0\.0\.1|localhost)[:/]') {
            Write-Host "Не передаю в kind $name=$value (адрес хоста недоступен из узла)" -ForegroundColor Yellow
            [Environment]::SetEnvironmentVariable($name, $null)
        }
    }
    Invoke-Native "Создаю кластер kind '$Cluster'" { kind create cluster --name $Cluster --config deploy/kind/kind-config.yaml }
}
Invoke-Native 'Переключаю kubectl на кластер' { kubectl config use-context "kind-$Cluster" }

if (-not $SkipBuild) {
    Invoke-Native 'Собираю jar (mvn package, без тестов)' { mvn -B -q package -DskipTests }
}

# Все образы скачиваются на хосте и загружаются в kind: узлу не нужен доступ к Docker Hub
foreach ($image in $InfraImages) {
    docker image inspect $image *> $null
    if ($LASTEXITCODE -ne 0) {
        Invoke-Native "Скачиваю $image" { docker pull -q --platform "linux/$Arch" $image }
    }
    Import-Image $image
}

foreach ($service in $Services) {
    $image = "payments/${service}:$Version"
    Invoke-Native "Собираю образ $image" { docker build -q -f deploy/docker/Dockerfile --build-arg SERVICE=$service -t $image . }
    Import-Image $image
}

Invoke-Native 'Применяю манифесты (kustomize)' { kubectl apply -k deploy/k8s }

Invoke-Native 'Жду базу, Kafka и Redis' {
    kubectl -n payments rollout status statefulset/postgres --timeout=300s
    kubectl -n payments rollout status deployment/kafka --timeout=300s
    kubectl -n payments rollout status deployment/redis --timeout=300s
}
foreach ($service in $Services) {
    # Перезапуск подхватывает свежий образ с тем же тегом
    Invoke-Native "Перезапускаю $service" { kubectl -n payments rollout restart deployment/$service }
}
foreach ($service in $Services) {
    Invoke-Native "Жду $service" { kubectl -n payments rollout status deployment/$service --timeout=420s }
}

kubectl -n payments get pods
Write-Host "`nГотово. Шлюз: http://localhost:18080 (нагрузка: k6 run deploy/load/payments.js)" -ForegroundColor Green
