[CmdletBinding()]
param(
    [string]$ComposeProject = 'slg-stage13-candidate',
    [Parameter(Mandatory = $true)][string]$Schema,
    [string]$WebSocketUrl = 'ws://127.0.0.1:8080/v1/game/ws',
    [int]$Players = 1000,
    [int]$RequestsPerSecond = 200,
    [int]$DurationSeconds = 1800,
    [int]$BacklogTasks = 100000,
    [int]$DueTasks = 16,
    [int]$DueDelaySeconds = 0,
    [string]$JwtSecret = $env:SLG_JWT_SECRET,
    [string]$ReportDirectory = '',
    [switch]$AllowShort,
    [switch]$SkipSeed,
    [switch]$CleanupAfter
)

$ErrorActionPreference = 'Stop'
if ($Schema -in @('', 'slg', 'slg_dev', 'slg_test')) {
    throw 'Schema must name an isolated non-default Stage 13 schema.'
}
if ($DurationSeconds -lt 1800 -and -not $AllowShort) {
    throw 'Pass -AllowShort explicitly when DurationSeconds is below 1800.'
}
if ([string]::IsNullOrEmpty($JwtSecret) -or [Text.Encoding]::UTF8.GetByteCount($JwtSecret) -lt 32) {
    throw 'JwtSecret must be the candidate stack secret and contain at least 32 bytes.'
}
if ($Players -lt 1 -or $Players -gt 4096 -or $BacklogTasks -lt 1 -or
        $BacklogTasks -gt 1000000 -or ($BacklogTasks -lt 100000 -and -not $AllowShort) -or
        $DueTasks -lt 1 -or $DueTasks -gt 32 -or
        $DueTasks -gt $Players) {
    throw 'Fixture counts are outside the bounded Stage 13 ranges.'
}
if ($DueDelaySeconds -eq 0) {
    $DueDelaySeconds = if ($AllowShort) { 10 } else { 600 }
}
if ($DueDelaySeconds -lt 1 -or $DueDelaySeconds -gt 1200 -or
        $DueDelaySeconds -ge $DurationSeconds) {
    throw 'DueDelaySeconds must fall inside the configured load window.'
}

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
if ([string]::IsNullOrWhiteSpace($ReportDirectory)) {
    $ReportDirectory = Join-Path $repoRoot '_build\stage13-soak'
}
New-Item -ItemType Directory -Force -Path $ReportDirectory | Out-Null
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$reportFile = Join-Path $ReportDirectory "stage13-soak-$stamp.json"
$taskReportFile = Join-Path $ReportDirectory "stage13-task-delay-$stamp.json"

function Invoke-Stage13Sql {
    param([Parameter(Mandatory = $true)][string]$Path, [string]$Prefix = '')
    $sql = $Prefix + [Environment]::NewLine + (Get-Content -LiteralPath $Path -Raw)
    $sql | & docker compose -p $ComposeProject exec -T -e "STAGE13_SCHEMA=$Schema" mysql `
        sh -lc 'exec mysql --batch --skip-column-names -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" "$STAGE13_SCHEMA"'
    if ($LASTEXITCODE -ne 0) { throw "Stage 13 SQL failed: $Path" }
}

if (-not $SkipSeed) {
    $prefix = "SET @stage13_players=$Players; SET @stage13_backlog_tasks=$BacklogTasks; " +
        "SET @stage13_due_tasks=$DueTasks; SET @stage13_allow_small_fixture=" +
        $(if ($AllowShort) { '1;' } else { '0;' })
    Invoke-Stage13Sql -Path (Join-Path $PSScriptRoot 'seed.sql') -Prefix $prefix
    $activationPrefix = "SET @stage13_due_tasks=$DueTasks; " +
        "SET @stage13_due_delay_seconds=$DueDelaySeconds;"
    Invoke-Stage13Sql -Path (Join-Path $PSScriptRoot 'activate-due.sql') `
        -Prefix $activationPrefix
}

$oldEnvironment = @{}
$soakEnvironment = @{
    SLG_SOAK_WS_URL = $WebSocketUrl
    SLG_SOAK_JWT_SECRET = $JwtSecret
    SLG_SOAK_PLAYERS = [string]$Players
    SLG_SOAK_RPS = [string]$RequestsPerSecond
    SLG_SOAK_DURATION_SECONDS = [string]$DurationSeconds
    SLG_SOAK_ALLOW_SHORT = $(if ($AllowShort) { 'true' } else { 'false' })
    SLG_SOAK_REPORT_FILE = $reportFile
    SLG_SOAK_EXPECTED_DELIVERIES = [string]$DueTasks
}
foreach ($entry in $soakEnvironment.GetEnumerator()) {
    $oldEnvironment[$entry.Key] = [Environment]::GetEnvironmentVariable($entry.Key, 'Process')
    [Environment]::SetEnvironmentVariable($entry.Key, $entry.Value, 'Process')
}

try {
    Push-Location (Join-Path $repoRoot 'tools\web-test-client')
    try {
        & node scripts/stage13-soak.mjs
        $soakExitCode = $LASTEXITCODE
    } finally {
        Pop-Location
    }
    if ($soakExitCode -ne 0) { throw "Soak thresholds failed with exit code $soakExitCode" }
    $soakReport = Get-Content -LiteralPath $reportFile -Raw | ConvertFrom-Json
    $windowStart = ([datetime]$soakReport.started_at).ToUniversalTime().ToString('yyyy-MM-dd HH:mm:ss.ffffff')
    $windowFinish = ([datetime]$soakReport.finished_at).ToUniversalTime().ToString('yyyy-MM-dd HH:mm:ss.ffffff')
    $taskPrefix = "SET @stage13_window_start='$windowStart'; " +
        "SET @stage13_window_finish='$windowFinish'; SET @stage13_expected_due=$DueTasks;"
    Invoke-Stage13Sql -Path (Join-Path $PSScriptRoot 'task-delay-report.sql') `
        -Prefix $taskPrefix | Set-Content -LiteralPath $taskReportFile -Encoding utf8
    $taskReport = Get-Content -LiteralPath $taskReportFile -Raw | ConvertFrom-Json
    if ($taskReport.sample_count -ne $DueTasks -or $taskReport.still_pending -ne 0 -or
            $null -eq $taskReport.p95_ms -or $taskReport.p95_ms -gt 1000 -or
            $null -eq $taskReport.p99_ms -or $taskReport.p99_ms -gt 3000) {
        throw 'Task-delay thresholds failed inside the measured load window.'
    }
} finally {
    foreach ($entry in $oldEnvironment.GetEnumerator()) {
        [Environment]::SetEnvironmentVariable($entry.Key, $entry.Value, 'Process')
    }
    if ($CleanupAfter) {
        Invoke-Stage13Sql -Path (Join-Path $PSScriptRoot 'cleanup.sql')
    }
}

Write-Host "Soak report: $reportFile"
Write-Host "Task delay report: $taskReportFile"
