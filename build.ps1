# Compila cada módulo (sus fuentes + common/) en out\<modulo> con Java 17.
# Uso: powershell -ExecutionPolicy Bypass -File .\build.ps1   Requiere JDK 17 o superior (javac).
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
if (Test-Path out) { Remove-Item -Recurse -Force out }

function Compilar($salida, $modulo) {
    Write-Host ">> Compilando $modulo -> out\$salida"
    $fuentes = Get-ChildItem common\*.java, "$modulo\*.java" | ForEach-Object { $_.FullName }
    & javac --release 17 -encoding UTF-8 -cp "lib/*" -d "out\$salida" $fuentes
    if ($LASTEXITCODE -ne 0) { throw "Fallo al compilar $modulo" }
}

Compilar central WM_Central
Compilar ws      WM_WS
Compilar fo      WM_FO
Compilar registry WM_Registry
Write-Host "OK -> out\central out\ws out\fo out\registry" -ForegroundColor Green
