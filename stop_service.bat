@echo off
setlocal
chcp 65001 >nul

set "PORT=58000"

echo [info] Stopping service on port %PORT%...
powershell -NoProfile -ExecutionPolicy Bypass -Command "$port = [int]$env:PORT; $listeners = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue; if (-not $listeners) { Write-Host ('No listener found on port {0}.' -f $port); exit 0 }; $processIds = $listeners | Select-Object -ExpandProperty OwningProcess -Unique; $stopped = 0; foreach ($processId in $processIds) { $proc = Get-CimInstance Win32_Process -Filter ('ProcessId=' + $processId) -ErrorAction SilentlyContinue; $name = if ($proc) { $proc.Name } else { '' }; $cmd = if ($proc) { $proc.CommandLine } else { '' }; if ($name -notmatch 'python' -and $cmd -notmatch 'app\.server') { Write-Host ('Skipping PID {0}; it does not look like this service.' -f $processId); continue }; Write-Host ('Stopping PID {0}: {1}' -f $processId, $cmd); Stop-Process -Id $processId -Force -ErrorAction Stop; $stopped++ }; if ($stopped -eq 0) { Write-Host 'Nothing was stopped.' } else { Write-Host ('Stopped {0} process(es).' -f $stopped) }"
if errorlevel 1 (
    echo [error] Stop failed.
    pause
    exit /b 1
)

echo [info] Done.
timeout /t 2 >nul
exit /b 0
