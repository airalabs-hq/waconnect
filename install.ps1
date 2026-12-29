# waconnect zero-dependency Windows installer
# Installs a static waconnect.exe into %LOCALAPPDATA%\waconnect\bin (no Go, Node, Python, Docker, or CGO).
$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"
try {
    [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
} catch {
    # PowerShell 7+ / modern .NET already negotiates TLS 1.2/1.3 automatically.
}

$Repo = if ($env:WACONNECT_REPO) { $env:WACONNECT_REPO } else { "airalabs-hq/waconnect" }
$InstallDir = if ($env:WACONNECT_INSTALL_DIR) { $env:WACONNECT_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA "waconnect\bin" }
New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null

$Arch = "amd64"
try {
    if ([System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture -eq [System.Runtime.InteropServices.Architecture]::Arm64) {
        $Arch = "arm64"
    }
} catch {
    if ($env:PROCESSOR_ARCHITECTURE -eq "ARM64") { $Arch = "arm64" }
}

$ZipName = "waconnect_windows_$Arch.zip"
$BaseUrl = "https://github.com/$Repo/releases/latest/download"
$ReleaseUrl = "$BaseUrl/$ZipName"
$ChecksumsUrl = "$BaseUrl/checksums.txt"
$TmpDir = Join-Path ([System.IO.Path]::GetTempPath()) ("waconnect-" + [guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Force -Path $TmpDir | Out-Null

function Install-BinaryAtomic($SrcExe, $DestExe) {
    Get-ChildItem -Path (Split-Path -Parent $DestExe) -Filter "waconnect.exe.old*" -ErrorAction SilentlyContinue | ForEach-Object {
        Remove-Item -Force $_.FullName -ErrorAction SilentlyContinue
    }
    $OldExe = "$DestExe.old.$PID"
    if (Test-Path $DestExe) {
        try {
            Move-Item -Path $DestExe -Destination $OldExe -Force
        } catch {
            # If destination cannot be moved, Copy-Item -Force below will report the lock cleanly.
        }
    }
    Copy-Item -Path $SrcExe -Destination $DestExe -Force
    if (Test-Path $OldExe) {
        Remove-Item -Force $OldExe -ErrorAction SilentlyContinue
    }
}

try {
    $ZipPath = Join-Path $TmpDir $ZipName
    $DestExe = Join-Path $InstallDir "waconnect.exe"
    $Downloaded = $false
    try {
        Invoke-WebRequest -Uri $ReleaseUrl -OutFile $ZipPath -UseBasicParsing
        $Downloaded = $true
    } catch {
        $Downloaded = $false
    }

    if ($Downloaded) {
        if ($env:WACONNECT_SKIP_VERIFY -ne "1") {
            $ChecksumsPath = Join-Path $TmpDir "checksums.txt"
            try {
                Invoke-WebRequest -Uri $ChecksumsUrl -OutFile $ChecksumsPath -UseBasicParsing
            } catch {
                throw "Failed to download checksums.txt for SHA-256 verification (set WACONNECT_SKIP_VERIFY=1 to override)."
            }
            $MatchLine = Get-Content $ChecksumsPath | Where-Object { $_ -match "\s+\*?$([regex]::Escape($ZipName))$" } | Select-Object -First 1
            if (-not $MatchLine) {
                throw "No SHA-256 checksum entry found for $ZipName in checksums.txt."
            }
            $ExpectedHash = ($MatchLine -split "\s+")[0].ToLowerInvariant()
            $ActualHash = (Get-FileHash -Path $ZipPath -Algorithm SHA256).Hash.ToLowerInvariant()
            if ($ActualHash -ne $ExpectedHash) {
                throw "SHA-256 checksum mismatch for $ZipName (expected $ExpectedHash, got $ActualHash)."
            }
        }
        Expand-Archive -Path $ZipPath -DestinationPath $TmpDir -Force
        $ExeSrc = Join-Path $TmpDir "waconnect.exe"
        if (-not (Test-Path $ExeSrc)) {
            throw "Downloaded archive $ZipName did not contain waconnect.exe."
        }
        Install-BinaryAtomic $ExeSrc $DestExe
        Write-Host "Installed prebuilt binary ($Arch): $DestExe"
    } else {
        if (-not (Get-Command go -ErrorAction SilentlyContinue)) {
            throw "Failed to download prebuilt binary ($ReleaseUrl) and 'go' is not installed."
        }
        Write-Host "Building waconnect from source (CGO_ENABLED=0)..."
        $env:CGO_ENABLED = "0"
        $env:GOBIN = $TmpDir
        go install -trimpath -ldflags="-s -w" "github.com/$Repo/cmd/waconnect@latest"
        $BuiltExe = Join-Path $TmpDir "waconnect.exe"
        if (-not (Test-Path $BuiltExe)) {
            throw "Source build succeeded but waconnect.exe was not found in $TmpDir."
        }
        Install-BinaryAtomic $BuiltExe $DestExe
        Write-Host "Installed: $DestExe"
    }

    $UserPath = [Environment]::GetEnvironmentVariable("Path", "User")
    $NormInstallDir = [System.IO.Path]::GetFullPath($InstallDir).TrimEnd('\')
    $PathEntries = @()
    if (-not [string]::IsNullOrWhiteSpace($UserPath)) {
        $PathEntries = $UserPath -split ';' | Where-Object { -not [string]::IsNullOrWhiteSpace($_) } | ForEach-Object {
            try { [System.IO.Path]::GetFullPath($_.Trim()).TrimEnd('\') } catch { $_.Trim().TrimEnd('\') }
        }
    }
    $InPath = ($PathEntries | Where-Object { $_.Equals($NormInstallDir, [System.StringComparison]::OrdinalIgnoreCase) }).Count -gt 0
    if (-not $InPath) {
        $NewPath = if ([string]::IsNullOrWhiteSpace($UserPath)) { $InstallDir } else { "$UserPath;$InstallDir" }
        [Environment]::SetEnvironmentVariable("Path", $NewPath, "User")
        Write-Host "Added $InstallDir to User PATH."
    }
    $SessionEntries = @()
    if (-not [string]::IsNullOrWhiteSpace($env:Path)) {
        $SessionEntries = $env:Path -split ';' | Where-Object { -not [string]::IsNullOrWhiteSpace($_) } | ForEach-Object {
            try { [System.IO.Path]::GetFullPath($_.Trim()).TrimEnd('\') } catch { $_.Trim().TrimEnd('\') }
        }
    }
    if (($SessionEntries | Where-Object { $_.Equals($NormInstallDir, [System.StringComparison]::OrdinalIgnoreCase) }).Count -eq 0) {
        $env:Path = "$env:Path;$InstallDir"
    }
    Write-Host "Upgrading? Run 'waconnect restart --all' for direct-HTTP clients (preserves your WhatsApp session)."
} finally {
    Remove-Item -Recurse -Force $TmpDir -ErrorAction SilentlyContinue
}
