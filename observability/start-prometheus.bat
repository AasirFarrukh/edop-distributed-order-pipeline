@echo off
echo Starting Prometheus for EDOP...
cd /d "C:\Users\aasir\OneDrive\Desktop\Quantumronics\PKI Task 3"
C:\prometheus\prometheus.exe --config.file=observability\prometheus\prometheus.yml
pause
