# Install prebuilt hrn + hrn-ast for Windows from GitHub Releases.
#
#   irm https://raw.githubusercontent.com/hrn-rs/hrn/main/install.ps1 | iex
#
# Env: HRN_VERSION (tag such as v0.1.2, default latest), HRN_INSTALL_DIR (default
# $env:LOCALAPPDATA\hrn\bin), HRN_NO_MODIFY_PATH=1 to leave the User PATH alone.
# Works on Windows PowerShell 5.1 and PowerShell 7+.

& {
    Set-StrictMode -Version 2.0
    $ErrorActionPreference = 'Stop'
    $ProgressPreference = 'SilentlyContinue'

    $repo = 'hrn-rs/hrn'

    function Fail([string]$msg) {
        throw "hrn-install: $msg"
    }

    if ([Environment]::OSVersion.Platform -ne [PlatformID]::Win32NT) {
        Fail 'install.ps1 is for Windows; use install.sh on Linux and macOS'
    }
    $arch = $env:PROCESSOR_ARCHITEW6432
    if (-not $arch) { $arch = $env:PROCESSOR_ARCHITECTURE }
    if ($arch -ne 'AMD64') {
        Fail "no prebuilt binary for Windows $arch; build from source: https://github.com/$repo#install"
    }
    $target = 'x86_64-pc-windows-msvc'

    $version = if ($env:HRN_VERSION) { $env:HRN_VERSION } else { 'latest' }
    if ($version -cnotmatch '^(latest|v?[0-9][A-Za-z0-9.+-]*)$') {
        Fail "invalid HRN_VERSION: $version"
    }
    if ($version -eq 'latest') {
        $base = "https://github.com/$repo/releases/latest/download"
    } else {
        if (-not $version.StartsWith('v')) { $version = "v$version" }
        $base = "https://github.com/$repo/releases/download/$version"
    }

    $installDir = if ($env:HRN_INSTALL_DIR) {
        $env:HRN_INSTALL_DIR
    } elseif ($env:LOCALAPPDATA) {
        Join-Path $env:LOCALAPPDATA 'hrn\bin'
    } else {
        Fail 'LOCALAPPDATA is not set; set HRN_INSTALL_DIR'
    }
    $installDir = [IO.Path]::GetFullPath($installDir)

    # Windows PowerShell 5.1 may default to TLS 1.0.
    [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12

    $asset = "hrn-$target.zip"
    $tmp = Join-Path ([IO.Path]::GetTempPath()) ("hrn-install-" + [Guid]::NewGuid().ToString('N'))
    New-Item -ItemType Directory -Path $tmp | Out-Null
    try {
        Write-Host "hrn-install: downloading $asset ($version)"
        $zip = Join-Path $tmp $asset
        $sums = Join-Path $tmp 'SHA256SUMS.txt'
        Invoke-WebRequest -UseBasicParsing -Uri "$base/$asset" -OutFile $zip
        Invoke-WebRequest -UseBasicParsing -Uri "$base/SHA256SUMS.txt" -OutFile $sums

        $expected = $null
        foreach ($line in [IO.File]::ReadAllLines($sums)) {
            $parts = $line.Trim() -split '\s+'
            if ($parts.Count -ge 2 -and $parts[1].TrimStart('*') -ceq $asset) {
                $expected = $parts[0].ToLowerInvariant()
                break
            }
        }
        if (-not $expected -or $expected -notmatch '^[0-9a-f]{64}$') {
            Fail "$asset is not listed in SHA256SUMS.txt"
        }
        $actual = (Get-FileHash -Algorithm SHA256 -LiteralPath $zip).Hash.ToLowerInvariant()
        if ($actual -ne $expected) {
            Fail "SHA-256 mismatch for ${asset}: expected $expected, got $actual"
        }
        Write-Host 'hrn-install: SHA-256 verified'

        $unpacked = Join-Path $tmp 'x'
        Expand-Archive -LiteralPath $zip -DestinationPath $unpacked
        New-Item -ItemType Directory -Force -Path $installDir | Out-Null
        foreach ($bin in 'hrn.exe', 'hrn-ast.exe') {
            $src = Join-Path $unpacked $bin
            if (-not (Test-Path -LiteralPath $src -PathType Leaf)) { Fail "$bin missing from $asset" }
            $dst = Join-Path $installDir $bin
            $staged = "$dst.new"
            Copy-Item -LiteralPath $src -Destination $staged -Force
            if (Test-Path -LiteralPath $dst) {
                # A running hrn.exe cannot be overwritten, but it can be renamed.
                $old = "$dst.old"
                Remove-Item -LiteralPath $old -Force -ErrorAction SilentlyContinue
                Move-Item -LiteralPath $dst -Destination $old -Force
            }
            Move-Item -LiteralPath $staged -Destination $dst -Force
        }
    } finally {
        Remove-Item -LiteralPath $tmp -Recurse -Force -ErrorAction SilentlyContinue
    }
    Write-Host "hrn-install: installed to $installDir"

    if ($env:HRN_NO_MODIFY_PATH -eq '1') {
        Write-Host 'hrn-install: HRN_NO_MODIFY_PATH=1, User PATH left unchanged'
    } else {
        if ($installDir.Contains(';')) { Fail "install dir contains ';', refusing to add it to PATH: $installDir" }
        # Read and write the raw registry value: [Environment]::SetEnvironmentVariable would
        # store REG_SZ and expand every %VAR% already in the User PATH.
        $key = [Microsoft.Win32.Registry]::CurrentUser.OpenSubKey('Environment', $true)
        try {
            $userPath = [string]$key.GetValue('Path', '', [Microsoft.Win32.RegistryValueOptions]::DoNotExpandEnvironmentNames)
            $entries = @($userPath.Split(';') | ForEach-Object { [Environment]::ExpandEnvironmentVariables($_).TrimEnd('\') })
            if ($entries -notcontains $installDir.TrimEnd('\')) {
                $newPath = if ($userPath) { $userPath.TrimEnd(';') + ";$installDir" } else { $installDir }
                $key.SetValue('Path', $newPath, [Microsoft.Win32.RegistryValueKind]::ExpandString)
                Add-Type -Namespace HrnInstall -Name Native -MemberDefinition @'
[DllImport("user32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
public static extern IntPtr SendMessageTimeout(IntPtr hWnd, uint Msg, UIntPtr wParam, string lParam, uint fuFlags, uint uTimeout, out UIntPtr lpdwResult);
'@
                $res = [UIntPtr]::Zero
                [void][HrnInstall.Native]::SendMessageTimeout([IntPtr]0xffff, 0x1A, [UIntPtr]::Zero, 'Environment', 2, 5000, [ref]$res)
                Write-Host "hrn-install: added $installDir to the User PATH (open a new terminal to pick it up)"
            }
        } finally {
            $key.Close()
        }
        if (($env:Path.Split(';') | ForEach-Object { $_.TrimEnd('\') }) -notcontains $installDir.TrimEnd('\')) {
            $env:Path = "$env:Path;$installDir"
        }
    }

    & (Join-Path $installDir 'hrn.exe') --version
    if ($LASTEXITCODE -ne 0) { Fail 'hrn --version failed' }
}
