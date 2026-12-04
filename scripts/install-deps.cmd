@echo off
rem Organization: Data in Peta
rem Author: Arpana Shrivastva
rem Installs WinFsp, needed by client.exe to show storages as drives, from
rem the installer next to this script (no internet needed). Run as Administrator.
setlocal
cd /d "%~dp0"

reg query "HKLM\SOFTWARE\WOW6432Node\WinFsp" /v InstallDir >nul 2>&1
if %errorlevel%==0 (
  echo WinFsp is already installed.
  exit /b 0
)

net session >nul 2>&1
if not %errorlevel%==0 (
  echo Run this script as Administrator.
  exit /b 1
)

for %%f in (deps\winfsp-*.msi) do set MSI=%%f
if not defined MSI (
  echo WinFsp installer not found in deps\
  exit /b 1
)

echo Installing %MSI% ...
msiexec /i "%MSI%" /qn /norestart INSTALLLEVEL=1000
if not %errorlevel%==0 (
  echo WinFsp installation failed with code %errorlevel%.
  exit /b %errorlevel%
)
echo WinFsp installed.
