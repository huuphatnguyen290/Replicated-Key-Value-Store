param(
    [ValidateRange(3,60)][int]$Duration = 8,
    [ValidateRange(1,60)][int]$Warmup = 3,
    [string]$Run = 'sweep'
)
$ErrorActionPreference = 'Stop'
if ($Run -notmatch '^[a-z0-9][a-z0-9-]{0,19}$') { throw 'Use a lowercase alphanumeric run label' }

function Start-SweepCluster([string]$Project, [int]$Voters, [int]$AppendEntries) {
    $env:QKV_APPEND_ENTRIES = [string]$AppendEntries
    $composeArguments = @('compose','-p',$Project,'-f','docker-compose.yml')
    if ($Voters -eq 1) { $composeArguments += @('-f','infrastructure/docker/factor-one.yml') }
    if ($Voters -eq 3) { $composeArguments += @('-f','infrastructure/docker/factor-three.yml') }
    $members = @(1..$Voters | ForEach-Object { "node-$_" })
    $existingVolumes = @(docker volume ls --filter "label=com.docker.compose.project=$Project" --format '{{.Name}}')
    if ($LASTEXITCODE -or $existingVolumes.Count -gt 0) { throw "Use a fresh run label for $Project" }
    docker @composeArguments up -d --no-build --wait @members | Out-Host
    if ($LASTEXITCODE) { throw "Could not start $Project" }
    return $composeArguments
}

function Invoke-Scenario([string]$Project, [string]$Name, [int]$Voters, [string[]]$Options) {
    $dir = New-Item -ItemType Directory -Path "benchmarks/results/$Run/$Name" -Force
    $endpointList = (1..$Voters | ForEach-Object { "node-$_=node-${_}:50051" }) -join ','
    $clientName = "$Project-client"
    $client = @('run','--detach','--name',$clientName,'--network',"${Project}_default",
        '--cpus','3','--memory','768m','--env',"QKV_ENDPOINTS=$endpointList",
        '--env',"QKV_CLIENT_TOKEN=$env:QKV_CLIENT_TOKEN",
        '--mount',"type=bind,source=$script:toolsJar,target=/opt/tools.jar,readonly",
        '--mount',"type=bind,source=$($dir.FullName),target=/results",'eclipse-temurin:21-jre-jammy',
        'java','-XX:ActiveProcessorCount=3','-XX:MaxRAMPercentage=65','-jar','/opt/tools.jar',
        'bench','--duration',"$Duration",'--warmup-seconds',"$Warmup",'--output','/results')
    try {
        docker @client @Options | Out-Null
        if ($LASTEXITCODE) { throw "Could not launch $Name" }
        Start-Sleep -Seconds ($Warmup + 1)
        $ids = @(docker ps --filter "label=com.docker.compose.project=$Project" -q)
        $stats = Join-Path $dir.FullName 'container-stats.csv'
        'container,cpu,memory,network_io,block_io' | Set-Content -Encoding ascii $stats
        docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}},{{.NetIO}},{{.BlockIO}}' @ids $clientName |
            Add-Content -Encoding ascii $stats
        $status = docker wait $clientName
        if ($LASTEXITCODE -or $status -ne '0' -or -not (Test-Path (Join-Path $dir.FullName 'summary.json'))) {
            docker logs $clientName
            throw "No successful result for $Name"
        }
        $summary = Get-Content (Join-Path $dir.FullName 'summary.json') -Raw | ConvertFrom-Json
        Write-Host "$Name $($summary.successful_ops_per_second) ops/s, p99 $($summary.p99_ms) ms"
    } finally {
        if ((docker ps -a --filter "name=^/$clientName$" --format '{{.Names}}') -eq $clientName) {
            docker rm -f $clientName | Out-Null
        }
    }
}

Push-Location (Join-Path $PSScriptRoot '..')
try {
    $script:toolsJar = (Resolve-Path 'modules/tools/target/tools-0.1.0-SNAPSHOT-all.jar').Path
    $root = New-Item -ItemType Directory -Path "benchmarks/results/$Run" -Force
    @(
        "time_utc=$((Get-Date).ToUniversalTime().ToString('o')) duration=$Duration warmup=$Warmup"
        "client=Compose network, Temurin 21, 3 CPU, 768 MiB, ActiveProcessorCount=3"
        "node_cpus=$env:QKV_NODE_CPUS node_memory=$env:QKV_NODE_MEMORY jvm=$env:QKV_JAVA_OPTIONS"
        "image=$(docker image inspect quorumkv-node:local --format '{{.Id}}')"
        "host_cpu=$((Get-CimInstance Win32_Processor | Select-Object -First 1).Name)"
    ) | Set-Content -Encoding utf8 (Join-Path $root.FullName 'environment.txt')

    $project = "qkv-$Run-five"
    $compose = Start-SweepCluster $project 5 128
    try {
        foreach ($clients in 1,10,25,50,100,250,500) {
            Invoke-Scenario $project "concurrency-$clients" 5 @('--clients',"$clients",'--max-in-flight',"$clients")
        }
        foreach ($pct in 95,80,50,20,0) {
            $ratio = ($pct / 100.0).ToString([System.Globalization.CultureInfo]::InvariantCulture)
            Invoke-Scenario $project "mix-$pct" 5 @('--clients','100','--read-ratio',$ratio)
        }
        foreach ($bytes in 64,128,256,1024,4096,16384) {
            Invoke-Scenario $project "value-$bytes" 5 @('--clients','100','--value-size',"$bytes")
        }
        Invoke-Scenario $project 'open-loop' 5 @('--clients','100','--target-ops','12000','--mode','open')
        Invoke-Scenario $project 'factor-five' 5 @('--clients','30')
        Invoke-Scenario $project 'batched' 5 @('--clients','25','--read-ratio','0')
    } finally { docker @compose down }

    foreach ($voters in 1,3) {
        $project = "qkv-$Run-factor$voters"
        $compose = Start-SweepCluster $project $voters 128
        try {
            Invoke-Scenario $project "factor-$voters" $voters @('--clients','30')
        } finally { docker @compose down }
    }

    $project = "qkv-$Run-single"
    $compose = Start-SweepCluster $project 5 1
    try {
        Invoke-Scenario $project 'single-entry' 5 @('--clients','25','--read-ratio','0')
    } finally { docker @compose down }
} finally { Pop-Location }
