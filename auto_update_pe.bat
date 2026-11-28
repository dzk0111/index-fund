@echo off
chcp 65001 >nul

cd /d "%~dp0"

set PYTHON=C:\Users\dzk01\.workbuddy\binaries\python\envs\default\Scripts\python.exe
set LOGFILE=%~dp0auto_update.log
set PYTHONIOENCODING=utf-8

echo. >> "%LOGFILE%"
echo ======================================== >> "%LOGFILE%"
echo   PE Data Auto Update + Push >> "%LOGFILE%"
echo   %date% %time% >> "%LOGFILE%"
echo ======================================== >> "%LOGFILE%"

echo.
echo ========================================
echo   PE Data Auto Update + Push
echo   %date% %time%
echo ========================================

echo.
echo [0/4] Checking trading day...
echo [0/4] Checking trading day... >> "%LOGFILE%"
"%PYTHON%" ..\check_trading_day.py >> "%LOGFILE%" 2>&1
set CHECK_RESULT=%errorlevel%
if %CHECK_RESULT% equ 2 (
    echo [FATAL] 环境异常：akshare 等依赖缺失，更新已中止！请检查 PYTHON 路径设置。
    echo [FATAL] 环境异常：akshare 等依赖缺失，更新已中止！ >> "%LOGFILE%"
    exit /b 2
)
if %CHECK_RESULT% neq 0 (
    echo Today is not a trading day. Exit normally.
    echo Today is not a trading day. Exit normally. >> "%LOGFILE%"
    exit /b 0
)

echo.
echo [1/4] Fetching PE data...
echo [1/4] Fetching PE data... >> "%LOGFILE%"
"%PYTHON%" fetch_pe_data.py >> "%LOGFILE%" 2>&1
set FETCH_RESULT=%errorlevel%
if %FETCH_RESULT% equ 2 (
    echo [FATAL] PE 抓取失败（环境异常），中止更新！
    echo [FATAL] PE fetch env error >> "%LOGFILE%"
    exit /b 2
)
echo PE fetch done (errorlevel=%FETCH_RESULT%), continuing to push... >> "%LOGFILE%"

echo.
echo [2/4] Fetching Danjuan PB/ROE data...
echo [2/4] Fetching Danjuan PB/ROE data... >> "%LOGFILE%"
"%PYTHON%" ..\fetch_danjuan_data.py --output "%~dp0index_config.json" >> "%LOGFILE%" 2>&1
if %errorlevel% neq 0 (
    echo Danjuan fetch FAILED! Continuing with existing PB/ROE data.
    echo Danjuan fetch FAILED, continuing. >> "%LOGFILE%"
)

echo.
echo [3/4] Fetching 创业板指 (399006) data...
echo [3/4] Fetching 创业板指 data... >> "%LOGFILE%"
"%PYTHON%" fetch_cyb_data.py >> "%LOGFILE%" 2>&1
if %errorlevel% neq 0 (
    echo 创业板指 fetch FAILED! Continuing with existing data.
    echo 创业板指 fetch FAILED, continuing. >> "%LOGFILE%"
)

echo.
echo [4/4] Pushing to GitHub...
echo [4/4] Pushing to GitHub... >> "%LOGFILE%"
"%PYTHON%" push_to_github.py >> "%LOGFILE%" 2>&1
set PUSH_RESULT=%errorlevel%

if %PUSH_RESULT% neq 0 (
    echo Push FAILED (exit %PUSH_RESULT%).
    echo Push FAILED (exit %PUSH_RESULT%). >> "%LOGFILE%"
    exit /b 2
) else (
    echo Push succeeded.
    echo Push succeeded. >> "%LOGFILE%"
)

echo.
echo ========================================
echo   Done! %date% %time%
echo ========================================
echo Done! %date% %time% >> "%LOGFILE%"

exit /b 0
