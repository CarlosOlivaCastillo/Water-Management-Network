# =============================================================================
# 1_LAB_ESTACIONES.ps1 - ORDENADOR DE ESTACIONES DE RIEGO (WM_WS) + MODO LOCAL
# =============================================================================
$host.UI.RawUI.WindowTitle = "PANEL CONTROL ESTACIONES (PC LAB)"
$projectDir = $PSScriptRoot
if (-not $projectDir) { $projectDir = (Get-Location).Path }
# Clases compiladas por build.ps1 (out\<modulo>) + librerias de lib\. Requiere JDK 17.
$cp = "out/central;out/ws;out/fo;out/registry;lib/*"
if (-not (Test-Path (Join-Path $projectDir "out"))) {
    Write-Host "No existe out\: compilando con build.ps1..." -ForegroundColor Yellow
    & (Join-Path $projectDir "build.ps1")
}

Clear-Host
Write-Host "=================================================================" -ForegroundColor Cyan
Write-Host "   ORDENADOR DE ESTACIONES DE RIEGO (WM_WS_M y WM_WS_E)          " -ForegroundColor Cyan
Write-Host "=================================================================" -ForegroundColor Cyan

$IpAws = Read-Host "Introduce la IP de Amazon AWS (o pulsa ENTER para probar en LOCALHOST)"
if ([string]::IsNullOrWhiteSpace($IpAws)) {
    $IpAws = "localhost"
} else {
    $IpAws = $IpAws.Trim()
}

function Lanzar-CentralLocal() {
    $titulo = "[CENTRAL WM_CENTRAL] - SERVIDOR CENTRAL (8080) Y API (8081)"
    $cmd = "`$host.UI.RawUI.WindowTitle = '$titulo'; Write-Host '================================================' -ForegroundColor Cyan; Write-Host '   $titulo' -ForegroundColor Cyan; Write-Host '   Panel: http://localhost:3000' -ForegroundColor Yellow; Write-Host '================================================' -ForegroundColor Cyan; java -cp '$cp' WM_Central 8080 localhost 9092"
    Start-Process powershell -WorkingDirectory $projectDir -ArgumentList "-NoExit", "-Command", $cmd
}

function Lanzar-RegistryLocal() {
    $titulo = "[REGISTRY WM_REGISTRY] - API REST HTTPS (8090)"
    if (-not (Test-Path (Join-Path $projectDir "certs\wm-keystore.p12"))) {
        Write-Host "-> No hay certificados: generando con certs\generar.ps1..." -ForegroundColor Yellow
        & (Join-Path $projectDir "certs\generar.ps1")
    }
    $cmd = "`$host.UI.RawUI.WindowTitle = '$titulo'; java -cp '$cp' WM_Registry 8090 watermanagement.db"
    Start-Process powershell -WorkingDirectory $projectDir -ArgumentList "-NoExit", "-Command", $cmd
}

function Lanzar-Monitor($idWS, $puertoLocal) {
    $titulo = "[MONITOR $idWS] - Puerto $puertoLocal"
    $cmd = "`$host.UI.RawUI.WindowTitle = '$titulo'; Write-Host '================================================' -ForegroundColor Yellow; Write-Host '   $titulo' -ForegroundColor Yellow; Write-Host '================================================' -ForegroundColor Yellow; java -cp '$cp' WM_WS_M $puertoLocal $IpAws 8080 $idWS"
    Start-Process powershell -WorkingDirectory $projectDir -ArgumentList "-NoExit", "-Command", $cmd
}

function Lanzar-Engine($idWS, $puertoLocal) {
    $titulo = "[ENGINE $idWS] - PULSA ENTER PARA FUGA"
    $cmd = "`$host.UI.RawUI.WindowTitle = '$titulo'; Write-Host '================================================' -ForegroundColor Green; Write-Host '   $titulo' -ForegroundColor Green; Write-Host '================================================' -ForegroundColor Green; java -cp '$cp' WM_WS_E $IpAws 9092 localhost $puertoLocal"
    Start-Process powershell -WorkingDirectory $projectDir -ArgumentList "-NoExit", "-Command", $cmd
}

if ($IpAws -eq "localhost" -or $IpAws -eq "127.0.0.1") {
    Write-Host "`n[MODO LOCALHOST DETECTADO]" -ForegroundColor Yellow
    $kafkaOk = $false
    try {
        $tcp = New-Object System.Net.Sockets.TcpClient
        $ar = $tcp.BeginConnect("127.0.0.1", 9092, $null, $null)
        if ($ar.AsyncWaitHandle.WaitOne(800, $false) -and $tcp.Connected) {
            $kafkaOk = $true
        }
        $tcp.Close()
    } catch {}

    if (-not $kafkaOk) {
        Write-Host "-> Kafka local (puerto 9092) no detectado. Intentando levantar contenedor 'broker' con Docker..." -ForegroundColor Yellow
        docker compose up -d broker 2>$null
        Start-Sleep -Seconds 3
    }

    $centralOk = $false
    try {
        $tcp2 = New-Object System.Net.Sockets.TcpClient
        $ar2 = $tcp2.BeginConnect("127.0.0.1", 8080, $null, $null)
        if ($ar2.AsyncWaitHandle.WaitOne(800, $false) -and $tcp2.Connected) {
            $centralOk = $true
        }
        $tcp2.Close()
    } catch {}

    if (-not $centralOk) {
        Write-Host "-> Lanzando ventana de WM_Central en localhost (Puerto TCP 8080 / API 8081)..." -ForegroundColor Cyan
        Lanzar-CentralLocal
        Start-Sleep -Seconds 2
    } else {
        Write-Host "-> WM_Central ya esta escuchando en localhost:8080." -ForegroundColor Green
    }

    $registryOk = $false
    try {
        $tcp3 = New-Object System.Net.Sockets.TcpClient
        $ar3 = $tcp3.BeginConnect("127.0.0.1", 8090, $null, $null)
        if ($ar3.AsyncWaitHandle.WaitOne(800, $false) -and $tcp3.Connected) { $registryOk = $true }
        $tcp3.Close()
    } catch {}
    if (-not $registryOk) {
        Write-Host "-> Lanzando ventana de WM_Registry en localhost (HTTPS 8090)..." -ForegroundColor Cyan
        Lanzar-RegistryLocal
        Start-Sleep -Seconds 2
    }
} elseif (-not (Test-Path (Join-Path $projectDir "certs\wm-truststore.p12"))) {
    Write-Host "`n[AVISO] Falta certs\wm-truststore.p12: copialo desde el servidor (lo crea certs/generar.sh <IP>)." -ForegroundColor Red
    Write-Host "        Sin el, los Monitores no pueden hablar por HTTPS con el Registry." -ForegroundColor Red
}

Write-Host "`n[R2] En la ventana de cada MONITOR: 1 = Alta en Registry, 3 = Autenticar en Central, 2 = Baja." -ForegroundColor Yellow

if ($IpAws -eq "localhost" -or $IpAws -eq "127.0.0.1") {
    # El panel es el Front en Node (#22). En local se levanta en Docker y habla con el Central de este PC.
    Write-Host "-> Levantando el Front (panel web) en Docker, puerto 3000..." -ForegroundColor Cyan
    docker rm -f wm_front_local 2>$null | Out-Null
    docker build -q -f Front/Dockerfile -t wm-front . | Out-Null
    docker run -d --name wm_front_local -p 3000:3000 --add-host host.docker.internal:host-gateway -e API_CENTRAL_URL=http://host.docker.internal:8081 wm-front | Out-Null
}
Write-Host "`n-> Abriendo el Panel Web (Front) en http://${IpAws}:3000 ..." -ForegroundColor Cyan
Start-Process "http://${IpAws}:3000"

Write-Host "-> Lanzando Estacion WS_01 (Puerto 5001)..." -ForegroundColor Green
Lanzar-Monitor "WS_01" 5001
Start-Sleep -Seconds 1
Lanzar-Engine "WS_01" 5001

Start-Sleep -Seconds 1
Write-Host "-> Lanzando Estacion WS_02 (Puerto 5002)..." -ForegroundColor Green
Lanzar-Monitor "WS_02" 5002
Start-Sleep -Seconds 1
Lanzar-Engine "WS_02" 5002

while ($true) {
    Write-Host "`n=================================================================" -ForegroundColor Cyan
    Write-Host "   ACCIONES RAPIDAS PARA LA CORRECCION (Conectado a $IpAws)" -ForegroundColor Cyan
    Write-Host "=================================================================" -ForegroundColor Cyan
    Write-Host "  1 : Desplegar nueva estacion WS_03 (Puerto 5003)" -ForegroundColor White
    Write-Host "  2 : Lanzar estacion nueva WS_99 sin dar de alta (no conecta hasta la opcion 1 de su menu)" -ForegroundColor Yellow
    Write-Host "  3 : Reabrir SOLO un Monitor caido (ej. tras cerrarlo con Ctrl+C)" -ForegroundColor White
    Write-Host "  4 : Reabrir SOLO un Engine caido  (ej. tras cerrarlo con Ctrl+C)" -ForegroundColor White
    Write-Host "  5 : Desplegar otra estacion personalizada (WS_04, WS_05...)" -ForegroundColor White
    if ($IpAws -eq "localhost" -or $IpAws -eq "127.0.0.1") {
        Write-Host "  6 : Reabrir WM_Central local (si lo cerraste con Ctrl+C)" -ForegroundColor Cyan
    }
    Write-Host "  0 : Salir de este menu" -ForegroundColor Gray
    Write-Host "=================================================================" -ForegroundColor Cyan

    $op = Read-Host "Selecciona opcion"
    if ($op -eq "1") {
        Lanzar-Monitor "WS_03" 5003
        Start-Sleep -Seconds 1
        Lanzar-Engine "WS_03" 5003
    } elseif ($op -eq "2") {
        Lanzar-Monitor "WS_99" 5099
    } elseif ($op -eq "3") {
        $ws = Read-Host "ID de la estacion cuyo Monitor quieres reabrir (ej. WS_01)"
        $puerto = Read-Host "Puerto local de esa estacion (5001 para WS_01, 5002 para WS_02, 5003 para WS_03)"
        Lanzar-Monitor $ws.Trim() $puerto.Trim()
    } elseif ($op -eq "4") {
        $ws = Read-Host "ID de la estacion cuyo Engine quieres reabrir (ej. WS_01)"
        $puerto = Read-Host "Puerto local de esa estacion (5001 para WS_01, 5002 para WS_02, 5003 para WS_03)"
        Lanzar-Engine $ws.Trim() $puerto.Trim()
    } elseif ($op -eq "5") {
        $ws = Read-Host "ID de la estacion (ej. WS_04)"
        $puerto = Read-Host "Puerto local libre (ej. 5004)"
        Lanzar-Monitor $ws.Trim() $puerto.Trim()
        Start-Sleep -Seconds 1
        Lanzar-Engine $ws.Trim() $puerto.Trim()
    } elseif ($op -eq "6" -and ($IpAws -eq "localhost" -or $IpAws -eq "127.0.0.1")) {
        Lanzar-CentralLocal
    } elseif ($op -eq "0") {
        break
    }
}
