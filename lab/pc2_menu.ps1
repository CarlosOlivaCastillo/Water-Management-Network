# =============================================================================
# lab/pc2_menu.ps1 - Menú del PC2: OPERARIOS (WM_FO) y CLIMA (WM_W) - WINDOWS
#
# Uso: doble clic en lab\pc2_menu.bat, o desde la carpeta del repo:
#      powershell -ExecutionPolicy Bypass -File lab\pc2_menu.ps1
#
# Levanta, abre en ventanas nuevas y tira operarios y WM_W, lanza riegos y lotes, cambia la
# API key de OpenWeather y trae las mismas pruebas del Registry y de la nube que el PC1.
# La primera vez: opción k (IP de AWS y API key de OpenWeather) y opción c (comprobar).
# =============================================================================
. (Join-Path $PSScriptRoot 'comun.ps1')
Cargar-Config

function Cabecera {
    Clear-Host
    Write-Host '== PC2 - OPERARIOS (WM_FO) + CLIMA (WM_W) =====================================' -ForegroundColor Cyan
    Write-Host "   AWS $IpAws - este PC $IpLocal - panel $UrlPanel"
    if (-not $Cfg.OPENWEATHER_API_KEY) { Aviso '  Falta la API key de OpenWeather (opción k): sin ella WM_W no arranca' }
    Tabla-Pc2
    Leer-EstadoCentral
    if ($script:EstCentral.Count -gt 0) {
        Write-Host ''; Write-Host '  ESTACIONES EN CENTRAL: ' -NoNewline -ForegroundColor White
        foreach ($ws in ($script:EstCentral.Keys | Sort-Object)) { Write-Host "$ws $($script:EstCentral[$ws].estado)   " -NoNewline }
        Write-Host ''
    } else { Aviso '  API_Central no responde: no sé el estado de las estaciones' }
}

$Menu = @'

  OPERARIOS (WM_FO)
   1) Arrancar los 2 operarios (FO_01 y FO_02) y abrir sus ventanas
   2) Levantar un operario (cualquier FO_n)
   3) Abrir la ventana de un operario   (LISTAR - WS_01#15 - STOP#WS_01 - FILE#tareas.txt - AYUDA)
   4) Tirar un operario
   5) Lanzar un operario que ejecuta tareas.txt por lotes (ventana nueva)
   6) Riego rápido: un operario de un solo uso pide una estación durante N segundos
  CLIMA (WM_W)
   7) Levantar WM_W
   8) Abrir la ventana de WM_W   (1 ver clima - 2 cambiar ciudad en caliente - 3 recargar - 4 ciudades de prueba)
   9) Tirar WM_W
   o) Cambiar la API key de OpenWeather (recrea WM_W)
   v) Probar la API key de OpenWeather directamente
  PRUEBAS Y CONSULTAS
   e) Estaciones según Central (API)    a) Auditoría    l) Clima y alertas por estación
   r) Registry: demo de la API, ataques simulados y certificados
   n) Nube (AWS por SSH): consola de Central, tirar Registry/Front/Kafka, logs, Kafka en directo
   p) Abrir el panel web
  AJUSTES
   c) Comprobar que está todo listo     k) Configurar IP y claves
   b) Reconstruir las imágenes del FO y de WM_W
   x) Borrar todo lo de este PC (operarios y WM_W)
   0) Salir (lo que esté en marcha sigue en marcha)
'@

while ($true) {
    Cabecera
    Write-Host $Menu
    $op = Read-Host 'Opción'
    $pausar = $true
    switch -regex ($op) {
        '^1$' { if ((Levantar-Fo 1) -and (Levantar-Fo 2)) { Ventana-Fo 1; Ventana-Fo 2 } }
        '^2$' { $n = Pedir-Num '¿Qué operario? (1 = FO_01)' 3; if ($n) { [void](Levantar-Fo $n); if (Confirmar '¿Abro su ventana?') { Ventana-Fo $n } } }
        '^3$' { $n = Pedir-Num '¿Qué operario? (1 = FO_01)' 1; if ($n) { Ventana-Fo $n } }
        '^4$' {
            $n = Pedir-Num '¿Qué operario? (1 = FO_01)' 1
            if ($n) {
                Tirar (Nombre-Fo $n) (Id-Fo $n)
                Info 'Si tenía un riego en marcha, la estación sigue regando hasta que acabe o la pare otro operario o Central.'
            }
        }
        '^5$' {
            $n = Pedir-Num '¿Con qué operario? (5 = FO_05)' 5
            if ($n) {
                $ordenes = @(Get-Content $Tareas | Where-Object { $_ -match '^[^#\s]' }).Count
                Info "tareas.txt: $ordenes órdenes; entre una y otra el FO espera 4 s."
                Fo-UnUso $n "LOTES $(Id-Fo $n) (tareas.txt)" @('tareas.txt')
            }
        }
        '^6$' {
            $ws = Pedir-Num '¿Qué estación? (1 = WS_01)' 1
            $s  = if ($ws) { Pedir-Num '¿Cuántos segundos?' 15 }
            $n  = if ($s)  { Pedir-Num '¿Con qué operario? (6 = FO_06)' 6 }
            if ($n) { Fo-UnUso $n "RIEGO $(Id-Ws $ws) $s s ($(Id-Fo $n))" @((Id-Ws $ws), "$s") }
        }
        '^7$' { if ((Levantar-W) -and (Confirmar '¿Abro su ventana?')) { Ventana-Contenedor 'wm_w' 'WM_W (clima)' $ChuletaW } }
        '^8$' { Ventana-Contenedor 'wm_w' 'WM_W (clima)' $ChuletaW }
        '^9$' { Tirar 'wm_w' 'WM_W'; Info 'Sin WM_W no llegan alertas de clima nuevas, pero el riego sigue funcionando.' }
        '^[oO]$' { Cambiar-KeyOpenWeather }
        '^[vV]$' { Probar-OpenWeather }
        '^[eE]$' { Ver-EstacionesCentral }
        '^[aA]$' { Ver-Auditoria 20 }
        '^[lL]$' { Ver-Clima }
        '^[rR]$' { Menu-Registry; $pausar = $false }
        '^[nN]$' { Menu-Nube; $pausar = $false }
        '^[pP]$' { Abrir-Panel }
        '^[cC]$' {
            Titulo 'Comprobaciones'
            Comprobar-Comun
            Probar-OpenWeather
            foreach ($img in @($ImgFo, $ImgW)) {
                & docker image inspect $img *> $null
                if ($LASTEXITCODE -eq 0) { Ok "Imagen $img construida" } else { Aviso "Falta la imagen $img (se construye sola al levantar, o con b)" }
            }
        }
        '^[kK]$' { Configurar 'pc2' }
        '^[bB]$' { if (Construir 'fo') { [void](Construir 'w') } }
        '^[xX]$' { Tirar-TodoPc2 }
        '^(0|q|Q)$' { Write-Host 'Hasta luego (vuelve con lab\pc2_menu.bat).'; exit 0 }
        '^$' { $pausar = $false }
        default { Fallo 'Opción no válida' }
    }
    if ($pausar) { Pausa }
}
