# =============================================================================
# lab/pc2_arranque.ps1 - Arranca de golpe los 2 operarios (FO_01 y FO_02) en este PC - WINDOWS
#
# Uso: doble clic en lab\pc2_arranque.bat, o desde la carpeta del repo:
#      powershell -ExecutionPolicy Bypass -File lab\pc2_arranque.ps1
#
# Abre una ventana por operario. Si hay API key de OpenWeather configurada, ofrece levantar
# también WM_W. Para todo lo demás: lab\pc2_menu.bat
# =============================================================================
. (Join-Path $PSScriptRoot 'comun.ps1')
Cargar-Config

Titulo "PC2 - Arranque de operarios contra AWS ($IpAws)"
if (-not (Docker-Ok)) { Fallo 'Docker no responde: abre Docker Desktop y vuelve a lanzar el script.'; [void](Read-Host 'ENTER para salir'); exit 1 }
if (-not (Probar-Puerto $IpAws 9092)) { Aviso "Kafka ($IpAws`:9092) no acepta conexiones: los operarios no podrán pedir riegos." }

if ((Levantar-Fo 1) -and (Levantar-Fo 2)) {
    Ventana-Fo 1
    Ventana-Fo 2
}

if ($Cfg.OPENWEATHER_API_KEY -and (Confirmar '¿Levanto también WM_W (clima)?')) {
    if (Levantar-W) { Ventana-Contenedor 'wm_w' 'WM_W (clima)' $ChuletaW }
}

Titulo 'Estado'
Tabla-Pc2
Write-Host ''
Info 'En la ventana de un operario escribe LISTAR y luego, por ejemplo, WS_01#15.'
Info "Panel: $UrlPanel      Menú completo: lab\pc2_menu.bat"
[void](Read-Host 'ENTER para cerrar')
