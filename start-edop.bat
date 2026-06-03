@echo off
echo ============================================================
echo  EDOP — Enterprise Distributed Order Pipeline
echo  Starting all services...
echo ============================================================
echo.

set ROOT=C:\Users\aasir\OneDrive\Desktop\Quantumronics\PKI Task 3

echo [1/7] Starting API Gateway        (port 3100)...
start "API Gateway"          cmd /k "cd /d "%ROOT%\api-gateway"          && npm start"

echo [2/7] Starting Order Service      (port 3001)...
start "Order Service"        cmd /k "cd /d "%ROOT%\order-service"        && npm start"

echo [3/7] Starting Inventory Service  (port 3002)...
start "Inventory Service"    cmd /k "cd /d "%ROOT%\inventory-service"    && npm start"

echo [4/7] Starting Payment Service    (port 3003)...
start "Payment Service"      cmd /k "cd /d "%ROOT%\payment-service"      && npm start"

echo [5/7] Starting Notification Service (port 3004)...
start "Notification Service" cmd /k "cd /d "%ROOT%\notification-service" && npm start"

echo [6/7] Starting Search Service     (port 3005)...
start "Search Service"       cmd /k "cd /d "%ROOT%\search-service"       && npm start"

echo [7/7] Starting Prometheus         (port 9090)...
start "Prometheus"           cmd /k "cd /d "%ROOT%" && C:\prometheus\prometheus.exe --config.file=observability\prometheus\prometheus.yml"

echo.
echo ============================================================
echo  All services launched in separate windows.
echo  Grafana:    http://localhost:3000
echo  Prometheus: http://localhost:9090
echo ============================================================
pause
