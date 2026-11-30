$jarPath = Join-Path $PSScriptRoot '../modules/tools/target/tools-0.1.0-SNAPSHOT-all.jar'
if (-not (Test-Path -LiteralPath $jarPath)) { throw 'Build the tools with mvn package first' }
& java -jar $jarPath @args
exit $LASTEXITCODE
