[CmdletBinding()]
param(
    [ValidatePattern('^[a-zA-Z0-9_-]+$')][string]$Dataset = "v1",
    [switch]$Generate,
    [ValidateRange(1,99)][int]$Rounds = 3,
    [ValidatePattern('^[a-z0-9_,-]+$')][string]$Cases = "all",
    [ValidatePattern('^[a-z0-9_,-]+$')][string]$Presets = "default",
    [string]$Baseline,
    [string]$Java21,
    [string]$Java25,
    [switch]$Paranoid
)

$ErrorActionPreference = "Stop"
$root = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "../..")).Path
$jdkRoot = Join-Path $root "../../java"
function Find-ReplayJdk([string]$HomePath, [int]$Major) {
    if ($HomePath) { return (Resolve-Path -LiteralPath $HomePath).Path }
    $jdk = Get-ChildItem -Path "$jdkRoot/jdk-$Major.*" -Directory -ErrorAction SilentlyContinue |
        Sort-Object Name -Descending | Select-Object -First 1
    if (!$jdk) { throw "Pass -Java$Major with the path of JDK $Major" }
    return $jdk.FullName
}
if ($Rounds % 2 -eq 0) { throw "Use an odd number of rounds" }
$oldJdk = $env:JAVA_HOME
Push-Location -LiteralPath $root
try {
    $Java21 = Find-ReplayJdk $Java21 21
    $env:JAVA_HOME = Find-ReplayJdk $Java25 25
    $options = @("--offline", "--console=plain", "-Porg.gradle.java.installations.paths=$Java21,$env:JAVA_HOME")
    $base = "run/replay/$Dataset"
    if ($Generate) {
        if (Test-Path -LiteralPath "$base/manifest.sha256") {
            throw "Dataset $Dataset already exists. Use a new -Dataset name for regeneration."
        }
        & python tools/replay/profiles.py --out $base
        if ($LASTEXITCODE) { throw "Profile extraction failed" }
        & .\gradlew.bat @options :netopt-fabric:generateReplay "--args=$base"
        if ($LASTEXITCODE) { throw "Trace generation failed" }
    }
    if (!(Test-Path -LiteralPath "$base/manifest.sha256")) {
        throw "Missing $base/manifest.sha256. Use -Generate or restore the frozen dataset."
    }
    $stamp = Get-Date -Format "yyyyMMdd-HHmmss-fff"
    $csv = "run/replay/results/$Dataset-$stamp.csv"
    if ($Paranoid) { $options += "-PreplayLeaks=paranoid" }
    & .\gradlew.bat @options :netopt-core:replay "--args=$base $csv $Rounds $Cases $Presets"
    if ($LASTEXITCODE) { throw "Replay failed" }
    Write-Output "CSV $root/$csv"
    if (!$Paranoid -and (Get-Command python -ErrorAction SilentlyContinue)) {
        if (!$Baseline) {
            $Baseline = "$base/baseline.csv"
            if (!(Test-Path -LiteralPath $Baseline)) {
                Copy-Item -LiteralPath $csv -Destination $Baseline
            }
        }
        & python tools/replay/report.py $csv --data $base --base $Baseline
        if ($LASTEXITCODE) { throw "Replay comparison failed" }
    }
} finally {
    Pop-Location
    $env:JAVA_HOME = $oldJdk
}
