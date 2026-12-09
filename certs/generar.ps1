# Genera el certificado autofirmado de la práctica (D4). Igual que generar.sh, para Windows.
#   powershell -ExecutionPolicy Bypass -File .\certs\generar.ps1                 -> localhost y nombres de Docker
#   powershell -ExecutionPolicy Bypass -File .\certs\generar.ps1 172.20.43.100   -> además, para esa IP
# wm-keystore.p12 = servidor (no se sube a GitHub) · wm-truststore.p12 y wm-cert.pem = clientes
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
$claveKs = if ($env:KEYSTORE_PASS) { $env:KEYSTORE_PASS } else { "watermanagement" }
$claveTs = if ($env:TRUSTSTORE_PASS) { $env:TRUSTSTORE_PASS } else { "watermanagement" }

$san = "dns:localhost,dns:registry,dns:central,ip:127.0.0.1"
foreach ($h in $args) {
    if ($h -match '^\d+\.\d+\.\d+\.\d+$') { $san += ",ip:$h" } else { $san += ",dns:$h" }
}

Remove-Item -ErrorAction SilentlyContinue wm-keystore.p12, wm-truststore.p12, wm-cert.pem
& keytool -genkeypair -alias wm -keyalg RSA -keysize 2048 -validity 365 `
    -dname "CN=WaterManagement, OU=Sistemas Distribuidos, O=UA, C=ES" -ext "SAN=$san" `
    -storetype PKCS12 -keystore wm-keystore.p12 -storepass $claveKs
& keytool -exportcert -alias wm -keystore wm-keystore.p12 -storepass $claveKs -rfc -file wm-cert.pem
& keytool -importcert -alias wm -file wm-cert.pem -noprompt `
    -storetype PKCS12 -keystore wm-truststore.p12 -storepass $claveTs
Write-Host "OK -> certs\wm-keystore.p12 (servidor), certs\wm-truststore.p12 y certs\wm-cert.pem (clientes)" -ForegroundColor Green
Write-Host "Valido para: $san"
