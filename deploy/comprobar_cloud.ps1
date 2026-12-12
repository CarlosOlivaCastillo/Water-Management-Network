# Comprueba desde un PC del laboratorio (Windows) que la parte Cloud (#29) responde y dice qué falla.
# (Guardado en UTF-8 con BOM: así PowerShell 5.1 del laboratorio lee bien las tildes)
#   powershell -ExecutionPolicy Bypass -File .\deploy\comprobar_cloud.ps1 <IP_CLOUD> [-Kafka]
# Necesita certs\wm-cert.pem copiado del servidor (scp). Usa curl.exe (viene con Windows 10/11).
# Con -Kafka pide la lista de topics con un contenedor apache/kafka (comprueba la IP que anuncia el broker).
# Si están definidas, usa $env:TRUSTSTORE_PASS (abre certs\wm-truststore.p12 con keytool) y $env:REGISTRY_API_KEY.
param(
    [Parameter(Mandatory = $true, Position = 0)][string]$IP,
    [switch]$Kafka
)
Set-Location (Join-Path $PSScriptRoot "..")
$pem = "certs\wm-cert.pem"
$script:ok = 0; $script:ko = 0

function Bien($m) { Write-Host "  [OK] $m" -ForegroundColor Green; $script:ok++ }
function Mal($m)  { Write-Host "  [FALLO] $m" -ForegroundColor Red; $script:ko++ }
function Nota($m) { Write-Host "  [i] $m" -ForegroundColor Yellow }

# --ssl-no-revoke: con Schannel, un certificado autofirmado no tiene lista de revocación y curl fallaría
function Codigo { param([string[]]$extra)
    $c = & curl.exe -s -m 6 --ssl-no-revoke -o NUL -w "%{http_code}" @extra 2>$null
    if (-not $c) { "000" } else { $c }
}

function Puerto($p) {
    $tcp = New-Object System.Net.Sockets.TcpClient
    try {
        $intento = $tcp.BeginConnect($IP, $p, $null, $null)
        return ($intento.AsyncWaitHandle.WaitOne(4000) -and $tcp.Connected)
    } catch { return $false } finally { $tcp.Close() }
}

Write-Host "== Comprobando la parte Cloud en $IP"

# Sin TCP: Security Group o contenedor parado
foreach ($p in 3000, 8081, 8090, 8080, 9092) {
    if (Puerto $p) { Bien "puerto $p abierto" } else { Mal "puerto $p cerrado: ¿regla en el Security Group? ¿contenedor parado?" }
}

$c = Codigo @("http://${IP}:3000/")
if ($c -eq "200") { Bien "Front (panel web) http://${IP}:3000 -> $c" } else { Mal "Front http://${IP}:3000 -> $c (esperado 200)" }

$c = Codigo @("http://${IP}:8081/api/estaciones")
if ($c -eq "200") { Bien "API_Central /api/estaciones -> $c" } else { Mal "API_Central /api/estaciones -> $c (esperado 200)" }

$c = Codigo @("http://${IP}:3000/api/estaciones")
if ($c -eq "200") { Bien "Front -> API_Central (proxy /api) -> $c" } else { Mal "el Front no llega a API_Central -> $c" }

# Registry: solo HTTPS y con nuestro certificado (#15)
if (-not (Test-Path $pem)) {
    Mal "falta $pem : cópialo del servidor (scp -i labsuser.pem ubuntu@${IP}:<repo>/certs/wm-cert.pem certs\)"
} else {
    $c = Codigo @("--cacert", $pem, "https://${IP}:8090/registry/ws/WS_COMPROBACION")
    if ($c -ne "000") {
        Bien "Registry HTTPS :8090 con $pem -> $c (404 = no existe esa WS, es lo normal)"
    } elseif ((Codigo @("-k", "https://${IP}:8090/registry/ws/WS_COMPROBACION")) -ne "000") {
        Mal "Registry responde, pero NO con el certificado de $pem (certificado viejo u otra IP): copia el nuevo"
    } else {
        Mal "Registry no responde por HTTPS en :8090"
    }
    # Alta sin clave: con REGISTRY_API_KEY en el servidor tiene que dar 401
    $c = Codigo @("--cacert", $pem, "-X", "POST", "-H", "Content-Type: application/json", "-d", "{}", "https://${IP}:8090/registry/ws")
    if ($c -eq "401") { Bien "alta sin X-Api-Key rechazada (401): altas protegidas" }
    else { Nota "alta sin X-Api-Key -> $c (con REGISTRY_API_KEY en el servidor debería ser 401)" }
}

if (Test-Path "certs\wm-truststore.p12") {
    if ($env:TRUSTSTORE_PASS -and (Get-Command keytool -ErrorAction SilentlyContinue)) {
        & keytool -list -keystore certs\wm-truststore.p12 -storetype PKCS12 -storepass $env:TRUSTSTORE_PASS *> $null
        if ($LASTEXITCODE -eq 0) { Bien "certs\wm-truststore.p12 se abre con TRUSTSTORE_PASS" }
        else { Mal "certs\wm-truststore.p12 NO se abre con TRUSTSTORE_PASS (el Monitor fallará): copia la del .env del servidor" }
    } else {
        Nota "certs\wm-truststore.p12 está; define `$env:TRUSTSTORE_PASS (y ten keytool) para comprobar su contraseña"
    }
} else {
    Mal "falta certs\wm-truststore.p12 (los Monitores lo necesitan para el TLS)"
}
if (-not $env:REGISTRY_API_KEY) { Nota "REGISTRY_API_KEY no está definida en este PC: el Monitor no podrá dar altas" }

if ($Kafka) {
    if (Get-Command docker -ErrorAction SilentlyContinue) {
        # Si el broker anuncia otra IP (IP_PUBLICA_CLOUD mal en el .env), aquí falla aunque el puerto esté abierto
        & docker run --rm apache/kafka:3.7.0 /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${IP}:9092" --list *> $null
        if ($LASTEXITCODE -eq 0) { Bien "Kafka responde a un cliente real (anuncia bien su dirección)" }
        else { Mal "Kafka no atiende a un cliente: revisa IP_PUBLICA_CLOUD en el .env del servidor" }
    } else { Nota "-Kafka necesita Docker en este PC" }
}

Write-Host "== Resultado: $($script:ok) bien, $($script:ko) fallos"
if ($script:ko -gt 0) { exit 1 }
