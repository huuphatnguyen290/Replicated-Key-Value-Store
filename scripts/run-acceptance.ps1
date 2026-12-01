param(
    [ValidateRange(1,10)][int]$Trials = 3,
    [ValidateRange(1,86400)][int]$Duration = 300,
    [ValidateRange(0,86400)][int]$Warmup = 60,
    [string]$Run = 'acceptance',
    [switch]$SkipBuild
)
$ErrorActionPreference = 'Stop'
if ($Run -notmatch '^[a-z0-9][a-z0-9-]{0,23}$') { throw 'Use a lowercase alphanumeric run label' }
Push-Location (Join-Path $PSScriptRoot '..')
try {
    if (-not $SkipBuild) {
        mvn -B -ntp -pl modules/tools -am -DskipTests package
        if ($LASTEXITCODE) { throw 'Tools build failed' }
        docker compose build node-1
        if ($LASTEXITCODE) { throw 'Node image build failed' }
    }
    $toolsJar = (Resolve-Path 'modules/tools/target/tools-0.1.0-SNAPSHOT-all.jar').Path
    $endpointList = (1..5 | ForEach-Object { "node-$_=node-${_}:50051" }) -join ','
    foreach ($trial in 1..$Trials) {
        $project = "qkv-$Run-$trial"
        $output = New-Item -ItemType Directory -Path "benchmarks/results/$Run-$trial" -Force
        $volumes = @(docker volume ls --filter "label=com.docker.compose.project=$project" --format '{{.Name}}')
        if ($LASTEXITCODE -or $volumes.Count -gt 0) { throw "Use a fresh run label for $project" }
        $arguments = @('bench','--clients','100','--duration',"$Duration",'--warmup-seconds',"$Warmup",
            '--target-ops','12000','--read-ratio','0.8','--key-count','100000','--key-size','16',
            '--value-size','128','--max-in-flight','256','--seed',"$((41+$trial))",'--output','/results')
        $clientName = "$project-client"
        try {
            docker compose -p $project up -d --no-build --wait
            if ($LASTEXITCODE) { throw 'Acceptance cluster did not start' }
            $dockerInfo = docker info --format 'Docker={{.ServerVersion}} CPUs={{.NCPU}} memory_bytes={{.MemTotal}} OS={{.OperatingSystem}} kernel={{.KernelVersion}}'
            $cpu = Get-CimInstance Win32_Processor | Select-Object -First 1
            $system = Get-CimInstance Win32_ComputerSystem | Select-Object -First 1
            $windows = Get-CimInstance Win32_OperatingSystem | Select-Object -First 1
            $disk = Get-PhysicalDisk | Select-Object -ExpandProperty FriendlyName
            @(
                "time_utc=$((Get-Date).ToUniversalTime().ToString('o'))"
                "cpu=$($cpu.Name) cores=$($cpu.NumberOfCores) logical_processors=$($cpu.NumberOfLogicalProcessors)"
                "host_memory_bytes=$($system.TotalPhysicalMemory) host_os=$($windows.Caption) build=$($windows.BuildNumber)"
                "host_disks=$($disk -join ', ')"
                "$dockerInfo"
                "client=image:eclipse-temurin:21-jre-jammy network:compose cpus:3 memory:768m ActiveProcessorCount:3"
                "node_cpus=$($env:QKV_NODE_CPUS) node_memory=$($env:QKV_NODE_MEMORY) jvm=$($env:QKV_JAVA_OPTIONS)"
                "raft_election_min_ms=$($env:QKV_ELECTION_MIN_MS) raft_election_max_ms=$($env:QKV_ELECTION_MAX_MS) raft_peer_deadline_ms=$($env:QKV_PEER_DEADLINE_MS)"
                "endpoints=$endpointList"
                "arguments=$($arguments -join ' ')"
                (docker compose -p $project exec -T node-1 sh -c 'java -version 2>&1')
            ) | Set-Content -Encoding utf8 (Join-Path $output.FullName 'environment.txt')
            $dockerArguments = @('run','--detach','--name',$clientName,'--network',"${project}_default",
                '--cpus','3','--memory','768m','--env',"QKV_ENDPOINTS=$endpointList",
                '--env',"QKV_CLIENT_TOKEN=$env:QKV_CLIENT_TOKEN",
                '--mount',"type=bind,source=$toolsJar,target=/opt/tools.jar,readonly",
                '--mount',"type=bind,source=$($output.FullName),target=/results",'eclipse-temurin:21-jre-jammy',
                'java','-XX:ActiveProcessorCount=3','-XX:MaxRAMPercentage=65','-jar','/opt/tools.jar')
            docker @dockerArguments @arguments
            if ($LASTEXITCODE) { throw 'Benchmark client failed to start' }
            $sampleDeadline = (Get-Date).AddSeconds($Warmup + $Duration + 120)
            $samples = Join-Path $output.FullName 'container-stats.csv'
            'time_utc,container,cpu,memory' | Set-Content -Encoding ascii $samples
            $containerIds = @(docker compose -p $project ps -q)
            while ((Get-Date) -lt $sampleDeadline -and (docker ps --filter "name=^/$clientName$" --format '{{.Names}}') -eq $clientName) {
                $sampleTime = (Get-Date).ToUniversalTime().ToString('o')
                docker stats --no-stream --format "$sampleTime,{{.Name}},{{.CPUPerc}},{{.MemUsage}}" @containerIds $clientName |
                    Add-Content -Encoding ascii $samples
                Start-Sleep -Seconds 12
            }
            docker logs $clientName
            $status = docker inspect --format '{{.State.ExitCode}},{{.State.Running}}' $clientName
            if ($LASTEXITCODE -or $status -ne '0,false' -or -not (Test-Path (Join-Path $output.FullName 'summary.json'))) {
                throw 'Benchmark exited without a successful result'
            }
        } finally {
            if ((docker ps -a --filter "name=^/$clientName$" --format '{{.Names}}') -eq $clientName) {
                docker rm -f $clientName | Out-Null
            }
            docker compose -p $project down
        }
    }
} finally { Pop-Location }
