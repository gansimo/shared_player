@echo off
setlocal
if "%~1"=="" (
  echo Drag and drop an .mkv movie file onto fix-mkv.bat to convert it for SyncWatch.
  echo ^(Copies video untouched for original quality and converts AC3/DTS audio to AAC stereo^)
  pause
  exit /b 1
)

set "INPUT=%~1"
set "OUTPUT=%~dpn1_syncwatch.mp4"

echo.
echo Input:  "%INPUT%"
echo Output: "%OUTPUT%"
echo.

set "VCODEC="
for /f "delims=" %%i in ('ffprobe -v error -select_streams v:0 -show_entries stream^=codec_name -of default^=nw^=1:nk^=1 "%INPUT%" 2^>nul') do set "VCODEC=%%i"
echo Detected video codec: %VCODEC%

set "VTAG="
if /i "%VCODEC%"=="hevc" set "VTAG=-tag:v hvc1"

echo Remuxing video untouched and converting audio to stereo AAC...
echo.

ffmpeg -y -i "%INPUT%" -map 0:v:0 -map 0:a:0? -c:v copy %VTAG% -c:a aac -ac 2 -b:a 192k -movflags +faststart "%OUTPUT%"

if %ERRORLEVEL% EQU 0 (
  echo.
  echo Done! Load "%OUTPUT%" in SyncWatch for full original quality and working sound.
) else (
  echo.
  echo Conversion failed. Make sure ffmpeg is installed and the input is a valid video file.
)
echo.
pause
