# Dot-source this script to keep PATH and LIB in the current PowerShell session.
param([switch]$UseSystemDllImports)
$ErrorActionPreference = 'Stop'
$repoDir = Split-Path -Parent $PSScriptRoot
$vswhere = Join-Path ${env:ProgramFiles(x86)} 'Microsoft Visual Studio/Installer/vswhere.exe'
if (!(Test-Path -LiteralPath $vswhere)) { throw 'Install Visual Studio C++ build tools first' }
$installation = & $vswhere -latest -products '*' -property installationPath
$msvc = Get-ChildItem -LiteralPath (Join-Path $installation 'VC/Tools/MSVC') -Directory | Where-Object { Test-Path -LiteralPath (Join-Path $_.FullName 'bin/HostX64/x64/link.exe') } | Sort-Object Name -Descending | Select-Object -First 1
if (!$msvc) { throw 'No complete MSVC x64 toolset found' }
$toolsDir = Join-Path $msvc.FullName 'bin/HostX64/x64'
$env:PATH = "$toolsDir;" + $env:PATH
$compilerLibs = Join-Path $msvc.FullName 'lib/x64'
if (!$UseSystemDllImports) {
    $sdkRoot = Join-Path ${env:ProgramFiles(x86)} 'Windows Kits/10/Lib'
    $sdk = Get-ChildItem -LiteralPath $sdkRoot -Directory -ErrorAction SilentlyContinue | Sort-Object Name -Descending | Where-Object { Test-Path -LiteralPath (Join-Path $_.FullName 'um/x64/kernel32.lib') } | Select-Object -First 1
    if (!$sdk) { throw 'Windows SDK libraries missing. Install the SDK, or use -UseSystemDllImports for local x64 validation.' }
    $env:LIB = "$compilerLibs;$(Join-Path $sdk.FullName 'um/x64');$(Join-Path $sdk.FullName 'ucrt/x64')"
} else {
    # Local validation fallback when the SDK is unavailable: construct x64 import
    # libraries from this machine's DLL exports. All artifacts stay under target/.
    $localLibs = Join-Path $repoDir 'target/win-sdk'
    New-Item -ItemType Directory -Force -Path $localLibs | Out-Null
    foreach ($dll in @('kernel32','ntdll','userenv','ws2_32','dbghelp','ucrtbase','advapi32','bcrypt','iphlpapi','psapi')) {
        $dllPath = Join-Path $env:WINDIR "System32/$dll.dll"
        $exports = & "$toolsDir/dumpbin.exe" /exports $dllPath
        if ($LASTEXITCODE -ne 0) { throw "Cannot inspect $dllPath" }
        $names = $exports | ForEach-Object {
            if ($_ -match '^\s+\d+\s+[0-9A-F]+\s+(?:[0-9A-F]{8}\s+)?([^\s=]+)') { $Matches[1] }
        }
        $libName = if ($dll -eq 'ucrtbase') { 'ucrt' } else { $dll }
        $defPath = Join-Path $localLibs "$libName.def"
        $libPath = Join-Path $localLibs "$libName.lib"
        Set-Content -LiteralPath $defPath -Encoding ascii -Value ("LIBRARY $dll.dll`r`nEXPORTS`r`n" + ($names -join "`r`n"))
        & "$toolsDir/lib.exe" /nologo /machine:x64 "/def:$defPath" "/out:$libPath" | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Cannot build $libName import library" }
    }
    $env:LIB = "$localLibs;$compilerLibs"
}
Write-Host 'MSVC x64 environment ready in this PowerShell session.'
