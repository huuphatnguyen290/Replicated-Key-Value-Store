$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    $env:COMPOSE_PROJECT_NAME = 'quorumkv-faults'
    $env:QKV_TEST_PROJECT = 'quorumkv-faults'
    $env:QKV_SNAPSHOT_ENTRIES = '32'
    $env:QKV_PROXY_PORT = '8574'
    $env:QKV_PROXY_URL = 'http://127.0.0.1:8574'
    $faultEndpoints = foreach ($i in 1..5) {
        Set-Item "Env:QKV_CLIENT_PORT_$i" (51050+$i)
        Set-Item "Env:QKV_METRICS_PORT_$i" (9200+$i)
        "node-$i=127.0.0.1:$(51050+$i)"
    }
    $env:QKV_ENDPOINTS = $faultEndpoints -join ','
    docker compose build node-1
    if ($LASTEXITCODE) { throw 'Docker image build failed' }
    docker compose up -d --no-build --wait
    if ($LASTEXITCODE) { throw 'Fault cluster did not start' }
    mvn -B -ntp -pl modules/tools -am '-Dqkv.faults=true' test @args
    $testExit = $LASTEXITCODE
} finally {
    docker compose down
    Pop-Location
}
exit $testExit
