[CmdletBinding()]
param(
    [Parameter(Mandatory,Position=0)]
    [ValidateSet('init','doctor','demo','report','simulate-changes','run','test','airflow','trigger','stop','qabas','benchmark')]
    [string] $Action,
    [switch] $Large
)
$ErrorActionPreference = 'Stop'
$Action = $Action.ToLowerInvariant()
if ($Action -eq 'benchmark') { $Large = $true }
if ($Large -and $Action -eq 'qabas') { throw 'Use qabas in the standard project only.' }
$project = if ($Large) { 'qabas-analytics-large' } else { 'qabas-analytics' }
$port = if ($Large) { 55435 } else { 55432 }
$settings = Join-Path $PSScriptRoot '.env'
$oldPort = $env:ANALYTICS_PORT
$env:ANALYTICS_PORT = "$port"
function Invoke-QabasCompose {
    & docker compose --project-directory $PSScriptRoot --env-file $settings -f (Join-Path $PSScriptRoot 'compose.yaml') -p $project @args
    if ($LASTEXITCODE -ne 0) { throw "Compose failed for $project. Check Docker Desktop and the local configuration." }
}
function New-QabasSecret {
    $buf = New-Object byte[] 32
    $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
    try { $rng.GetBytes($buf) } finally { $rng.Dispose() }
    return ([BitConverter]::ToString($buf)).Replace('-','').ToLowerInvariant()
}
function Initialize-QabasSettings {
    if (Test-Path -LiteralPath $settings) { return }
    $lines = foreach ($name in 'ADMIN_PASSWORD','SEED_PASSWORD','READER_PASSWORD','LOADER_PASSWORD','BI_PASSWORD','HMAC_KEY') {
        "$name=$(New-QabasSecret)"
    }
    $bytes = [Text.Encoding]::ASCII.GetBytes(($lines -join [Environment]::NewLine) + [Environment]::NewLine)
    $stream = [IO.File]::Open($settings,[IO.FileMode]::CreateNew,[IO.FileAccess]::Write,[IO.FileShare]::None)
    try { $stream.Write($bytes,0,$bytes.Length) } finally { $stream.Dispose() }
    Write-Output 'Generated data-engineering/.env. Keep it private and retain it with the volumes.'
}
try {
    if ($Action -eq 'init') { Initialize-QabasSettings; return }
    if ($Action -eq 'doctor') {
        Write-Output ([Environment]::OSVersion.VersionString)
        Write-Output "Logical processors available to PowerShell: $([Environment]::ProcessorCount)"
        if (Get-Command Get-CimInstance -ErrorAction SilentlyContinue) {
            Get-CimInstance Win32_Processor | Select-Object Name,NumberOfCores,NumberOfLogicalProcessors | Format-Table
            Get-CimInstance Win32_OperatingSystem | Select-Object Caption,TotalVisibleMemorySize,FreePhysicalMemory | Format-Table
            Get-CimInstance Win32_LogicalDisk -Filter 'DriveType=3' | Select-Object DeviceID,Size,FreeSpace | Format-Table
        }
        if (Get-Command wsl.exe -ErrorAction SilentlyContinue) { & wsl.exe --list --verbose }
        else { Write-Output 'WSL not detected.' }
        $probe = [Net.Sockets.TcpClient]::new()
        try { $probe.Connect('127.0.0.1',$port); Write-Output "Port $port is in use. Check docker ps for $project." }
        catch { Write-Output "No TCP listener detected on 127.0.0.1:$port" }
        finally { $probe.Dispose() }
        if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { throw 'Docker CLI unavailable.' }
        & docker compose version
        if ($LASTEXITCODE) { throw 'Compose v2 unavailable.' }
        & docker info --format 'Docker {{.ServerVersion}} / {{.OSType}} / CPUs {{.NCPU}} / RAM bytes {{.MemTotal}}'
        if ($LASTEXITCODE) { throw 'Docker engine unavailable.' }
        if (Test-Path $settings) { Invoke-QabasCompose --profile check --profile qabas --profile airflow config --quiet }
        return
    }
    if ($Action -in 'demo','benchmark','test') { Initialize-QabasSettings }
    if (-not (Test-Path $settings)) { throw 'Start with demo or restore the original data-engineering/.env.' }
    if ($Action -eq 'stop') { Invoke-QabasCompose --profile airflow stop airflow db; return }
    if ($Action -eq 'test') {
        Invoke-QabasCompose --profile check build tests
        Invoke-QabasCompose --profile check up -d --wait checkdb
        try { Invoke-QabasCompose --profile check run --no-deps --rm -T tests }
        finally { Invoke-QabasCompose --profile check stop checkdb }
        return
    }
    if ($Action -eq 'airflow') { Invoke-QabasCompose --profile airflow up --build -d --wait airflow; return }
    if ($Action -eq 'trigger') {
        Invoke-QabasCompose --profile airflow exec -T airflow airflow dags unpause qabas_local
        Invoke-QabasCompose --profile airflow exec -T airflow airflow dags trigger qabas_local
        return
    }
    Invoke-QabasCompose up -d --wait db
    if ($Action -eq 'qabas') { Invoke-QabasCompose --profile qabas run --build --no-deps --rm -T real; return }
    $job = if ($Large -and $Action -eq 'demo') { 'large' } else { $Action }
    if ($Action -in 'demo','benchmark') { Invoke-QabasCompose build worker }
    Invoke-QabasCompose run --no-deps --rm -T worker $job
    if ($Action -in 'demo','run','benchmark') { Invoke-QabasCompose run --no-deps --rm -T worker report }
}
finally { $env:ANALYTICS_PORT = $oldPort }
