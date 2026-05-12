@echo off
setlocal
chcp 65001 >nul

if /I "%~1"=="runserver" goto runserver

set "ROOT=%~dp0"
set "APP_DIR=%ROOT%cart_service"
set "HOST=127.0.0.1"
set "PORT=58000"
set "URL=http://%HOST%:%PORT%/"
set "HEALTH_URL=http://%HOST%:%PORT%/healthz"

if not exist "%APP_DIR%\app\server.py" (
    echo [error] Cannot find app\server.py under "%APP_DIR%".
    pause
    exit /b 1
)

where python >nul 2>nul
if errorlevel 1 (
    echo [error] Python was not found. Please install Python and try again.
    pause
    exit /b 1
)

call :health_once
if not errorlevel 1 (
    echo [info] Service is already running on %URL%.
    start "" "%URL%"
    exit /b 0
)

echo [info] Checking Python dependencies...
python -c "import importlib.metadata as m; [m.version(x) for x in ('fastapi','uvicorn','selenium','ddddocr','Pillow','lark-oapi','python-dotenv')]" >nul 2>nul
if errorlevel 1 (
    echo [info] Installing missing Python dependencies. This may take a few minutes...
    pushd "%APP_DIR%"
    python -m pip install -r requirements.txt
    if errorlevel 1 (
        popd
        echo [error] Dependency installation failed.
        pause
        exit /b 1
    )
    popd
)

echo [info] Starting service console...
start "Construction Service Console" "%~f0" runserver

echo [info] Waiting for service health check...
call :wait_health
if errorlevel 1 (
    echo [error] Service did not respond on %HEALTH_URL%.
    echo [hint] Please check the service console window for details.
    pause
    exit /b 1
)

echo [info] Opening front page: %URL%
start "" "%URL%"
echo [info] Ready. The service console window shows runtime logs.
timeout /t 3 >nul
exit /b 0

:health_once
powershell -NoProfile -ExecutionPolicy Bypass -Command "$url = $env:HEALTH_URL; try { $r = Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 2; if ($r.StatusCode -eq 200) { exit 0 } } catch { }; exit 1"
exit /b %ERRORLEVEL%

:wait_health
powershell -NoProfile -ExecutionPolicy Bypass -Command "$url = $env:HEALTH_URL; for ($i = 0; $i -lt 45; $i++) { try { $r = Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 2; if ($r.StatusCode -eq 200) { exit 0 } } catch { }; Start-Sleep -Seconds 1 }; exit 1"
exit /b %ERRORLEVEL%

:runserver
chcp 65001 >nul
cd /d "%~dp0cart_service"
set "HOST=127.0.0.1"
set "PORT=58000"
set "LOG_LEVEL=INFO"
set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"
echo [service] Starting construction management service on http://%HOST%:%PORT%/
echo [service] Keep this window open to watch runtime logs.
echo.
python -m app.server
echo.
echo [service] Service process ended. You can review messages above.
pause
exit /b 0
