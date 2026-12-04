# Organization: Data in Peta
# Author: Arpana Shrivastva
# Runs the file operations of one matrix case on a Windows client through
# its mounted drive and prints key=value results.
param(
    [string]$Root,            # e.g. R:\matrix-171500\enc-enc\laptop
    [int]$SizeMiB = 16,
    [string]$ReadFile = ''    # another client's file to read back, optional
)
$ErrorActionPreference = 'Stop'
function Sha($p) { (Get-FileHash -Algorithm SHA256 $p).Hash.ToLower() }
try {
    New-Item -ItemType Directory -Force -Path "$Root\a\b\c" | Out-Null
    Set-Content -NoNewline -Path "$Root\a\b\c\small.txt" -Value "small from $env:COMPUTERNAME"
    "small=" + (Sha "$Root\a\b\c\small.txt")
    $tmp = Join-Path $env:TEMP ("st-matrix-" + [guid]::NewGuid() + ".bin")
    $buf = New-Object byte[] ($SizeMiB * 1MB); (New-Object Random).NextBytes($buf)
    [IO.File]::WriteAllBytes($tmp, $buf)
    "big_local=" + (Sha $tmp)
    $sw = [Diagnostics.Stopwatch]::StartNew()
    Copy-Item $tmp "$Root\big.bin"
    "write_mbps={0:N2}" -f ($SizeMiB / $sw.Elapsed.TotalSeconds)
    $sw.Restart()
    "big_remote=" + (Sha "$Root\big.bin")
    "read_mbps={0:N2}" -f ($SizeMiB / $sw.Elapsed.TotalSeconds)
    Remove-Item $tmp
    Set-Content -NoNewline -Path "$Root\over.txt" -Value 'first'
    Set-Content -NoNewline -Path "$Root\over.txt" -Value 'second version'
    "over=" + (Sha "$Root\over.txt")
    Set-Content -NoNewline -Path "$Root\move.txt" -Value 'moved'
    Rename-Item "$Root\move.txt" 'moved.txt'
    Set-Content -NoNewline -Path "$Root\gone.txt" -Value 'deleted'
    Remove-Item "$Root\gone.txt"
    if ($ReadFile -ne '') { "cross=" + (Sha $ReadFile) }
    "status=ok"
} catch {
    "status=error " + $_.Exception.Message
}
