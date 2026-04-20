@echo off
go build -ldflags="-H windowsgui -s -w" -trimpath -o bwatcher.exe
