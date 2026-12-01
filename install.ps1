# waconnect zero-dependency Windows installer
# Installs a static waconnect.exe into %LOCALAPPDATA%\waconnect\bin (no Go, Node, Python, Docker, or CGO).
$ErrorActionPreference = "Stop"

$Repo = if ($env:WACONNECT_REPO) { $env:WACONNECT_REPO } else { "airalabs-hq/waconnect" }
$InstallDir = if ($env:WACONNECT_INSTALL_DIR) { $env:WACONNECT_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA "waconnect\bin" }
New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null

$ZipName = "waconnect_windows_amd64.zip"
$ReleaseUrl = "https://github.com/$Repo/releases/latest/download/$ZipName"
$TmpDir = Join-Path ([System.IO.Path]::GetTempPath()) ("waconnect-" + [guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Force -Path $TmpDir | Out-Null

try {
    $ZipPath = Join-Path $TmpDir $ZipName
    try {
        Invoke-WebRequest -Uri $ReleaseUrl -OutFile $ZipPath -UseBasicParsing
        Expand-Archive -Path $ZipPath -DestinationPath $TmpDir -Force
        $ExeSrc = Join-Path $TmpDir "waconnect.exe"
        if (Test-Path $ExeSrc) {
            Copy-Item -Path $ExeSrc -Destination (Join-Path $InstallDir "waconnect.exe") -Force
            Write-Host "Installed prebuilt binary: $(Join-Path $InstallDir 'waconnect.exe')"
        }
    } catch {
        if (-not (Get-Command go -ErrorAction SilentlyContinue)) {
            throw "Failed to download prebuilt binary ($ReleaseUrl) and 'go' is not installed."
        }
        Write-Host "Building waconnect from source (CGO_ENABLED=0)..."
        $env:CGO_ENABLED = "0"
        $env:GOBIN = $InstallDir
        go install "github.com/$Repo/cmd/waconnect@latest"
        Write-Host "Installed: $(Join-Path $InstallDir 'waconnect.exe')"
    }

    $UserPath = [Environment]::GetEnvironmentVariable("Path", "User")
    if ($UserPath -notlike "*$InstallDir*") {
        $NewPath = if ([string]::IsNullOrWhiteSpace($UserPath)) { $InstallDir } else { "$UserPath;$InstallDir" }
        [Environment]::SetEnvironmentVariable("Path", $NewPath, "User")
        $env:Path = "$env:Path;$InstallDir"
        Write-Host "Added $InstallDir to User PATH."
    }
} finally {
    Remove-Item -Recurse -Force $TmpDir -ErrorAction SilentlyContinue
}
