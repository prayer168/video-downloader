@echo off
echo ============================================
echo  Video Downloader - Build Script
echo ============================================
echo.

echo [1/3] Installing dependencies...
pip install -r requirements.txt
pip install pyinstaller

echo.
echo [2/3] Building executable...
pyinstaller ^
  --onefile ^
  --noconsole ^
  --name "VideoDownloader" ^
  --add-data "static;static" ^
  main.py

echo.
echo [3/3] Done!
echo Output: dist\VideoDownloader.exe
echo.
echo NOTE: FFmpeg is required for MP3 conversion and video merging.
echo Download from: https://ffmpeg.org/download.html
echo Place ffmpeg.exe in the same folder as VideoDownloader.exe
echo.
pause
