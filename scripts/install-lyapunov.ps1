$ErrorActionPreference = "Stop"

$scriptDir = $PSScriptRoot
$projectRoot = Split-Path $scriptDir -Parent
$jar = Get-ChildItem (Join-Path $projectRoot "target") -Filter "*-all.jar" -File |
    Select-Object -First 1

if (-not $jar) {
    throw "Executable JAR not found. Run .\mvnw.cmd clean package first."
}

$java = Get-Command java -ErrorAction SilentlyContinue
if (-not $java) {
    throw "Java is not available on PATH."
}

$launcher = Join-Path $scriptDir "lyapunov.cmd"
if (-not (Test-Path $launcher)) {
    throw "LYAPUNOV launcher is missing."
}

$userPath = [Environment]::GetEnvironmentVariable("Path", "User")
$entries = @($userPath -split ";" | Where-Object { $_ })

if ($entries -notcontains $scriptDir) {
    $newPath = if ([string]::IsNullOrWhiteSpace($userPath)) {
        $scriptDir
    } else {
        "$userPath;$scriptDir"
    }

    [Environment]::SetEnvironmentVariable("Path", $newPath, "User")
}

if (($env:Path -split ";") -notcontains $scriptDir) {
    $env:Path = "$env:Path;$scriptDir"
}

Write-Host "LYAPUNOV CLI installed successfully." -ForegroundColor Green
Write-Host "Executable: $($jar.FullName)"
Write-Host "Launcher: $launcher"
Write-Host "Run: lyapunov --help"