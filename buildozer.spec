[app]
title = MTF Screener
package.name = mtfscreener
package.domain = org.local
source.dir = .
source.include_exts = py
version = 0.1
requirements = python3,kivy,pyjnius,android
orientation = portrait
fullscreen = 0

services = server:service.py:foreground:sticky

android.permissions = INTERNET,FOREGROUND_SERVICE,FOREGROUND_SERVICE_DATA_SYNC,WAKE_LOCK,POST_NOTIFICATIONS,REQUEST_IGNORE_BATTERY_OPTIMIZATIONS
android.api = 33
android.minapi = 24
android.archs = arm64-v8a
android.accept_sdk_license = True

[buildozer]
log_level = 2
warn_on_root = 1
