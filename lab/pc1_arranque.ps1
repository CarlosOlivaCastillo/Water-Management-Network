# =============================================================================
# lab/pc1_arranque.ps1 - Arranca de golpe 3 estaciones (WS_01, WS_02 y WS_03) en este PC - WINDOWS
#
# Uso: doble clic en lab\pc1_arranque.bat, o desde la carpeta del repo:
#      powershell -ExecutionPolicy Bypass -File lab\pc1_arranque.ps1          -> WS_01, WS_02 y WS_03
#      powershell -ExecutionPolicy Bypass -File lab\pc1_arranque.ps1 4 5 6    -> las que digas
#
# Cada estación = Monitor + Engine. Si este PC no tiene el token de la estación, se libera su id
# en el Registry (baja con la clave de administración) y el Monitor se da de alta y se autentica solo.
# Después abre una ventana por cada Monitor y cada Engine. Para todo lo demás: lab\pc1_menu.bat
# =============================================================================
. (Join-Path $PSScriptRoot 'comun.ps1')
Cargar-Config

Titulo "PC1 - Arranque de estaciones contra AWS ($IpAws)"
if (-not (Comprobar-Pc1)) {
    Aviso 'Falta configuración: te la pido ahora (se guarda en lab\lab.env).'
    Configurar 'pc1'
    if (-not (Comprobar-Pc1)) { Fallo 'Sigue faltando algo: revisa los mensajes de arriba.'; [void](Read-Host 'ENTER para salir'); exit 1 }
}
if (-not (Docker-Ok)) { Fallo 'Docker no responde: abre Docker Desktop y vuelve a lanzar el script.'; [void](Read-Host 'ENTER para salir'); exit 1 }

$nums = if ($args.Count -gt 0) { @($args | ForEach-Object { [int]("$_" -replace '[^0-9]', '') }) } else { @(1, 2, 3) }
foreach ($n in $nums) { Arrancar-Estacion $n }

Titulo 'Ventanas'
foreach ($n in $nums) { Ventana-Monitor $n; Ventana-Engine $n }

Titulo 'Estado'
Tabla-Estaciones
Write-Host ''
Info "Panel: $UrlPanel      Menú completo: lab\pc1_menu.bat"
[void](Read-Host 'ENTER para cerrar')
