# =============================================================================
# lab/pc1_menu.ps1 - Menú del PC1: ESTACIONES (WM_WS_M Monitor + WM_WS_E Engine) - WINDOWS
#
# Uso: doble clic en lab\pc1_menu.bat, o desde la carpeta del repo:
#      powershell -ExecutionPolicy Bypass -File lab\pc1_menu.ps1
#
# Levanta, abre en ventanas nuevas y tira Monitores y Engines uno a uno, y trae pruebas
# del Registry (incluidos ataques simulados), de la auditoría y de la nube (por SSH).
# La primera vez: opción k (IP de AWS y claves) y opción c (comprobar que está todo listo).
# Las estaciones siguen en marcha aunque cierres el menú.
# =============================================================================
. (Join-Path $PSScriptRoot 'comun.ps1')
Cargar-Config

function Cabecera {
    Clear-Host
    Write-Host '== PC1 - ESTACIONES (Monitor + Engine) ========================================' -ForegroundColor Cyan
    Write-Host "   AWS $IpAws - este PC $IpLocal - panel $UrlPanel"
    [void](Comprobar-Pc1)
    Tabla-Estaciones
}

$Menu = @'

  LEVANTAR
   1) Arrancar estaciones completas (Monitor + Engine, con alta y autenticación automáticas)
   2) Levantar solo el MONITOR de una estación (el alta la haces tú desde su ventana: 1 y 3)
   3) Levantar el ENGINE de una estación
  VENTANAS
   4) Abrir la ventana del MONITOR de una estación   (1 alta - 2 baja - 3 autenticar - 4 renovar token)
   5) Abrir la ventana del ENGINE de una estación    (ENTER fuga - 2 riego - 3 parar - 4 corromper clave - 5 restaurar)
   6) Ver los últimos mensajes de una estación (logs del Monitor y del Engine)
  TIRAR (pruebas de caída)
   7) Tirar el MONITOR de una estación
   8) Tirar el ENGINE de una estación
   9) Tirar una estación entera
   x) Borrar TODAS las estaciones de este PC
  PRUEBAS Y CONSULTAS
   e) Estaciones según Central (API)        a) Últimas entradas de la auditoría
   r) Registry: demo de la API, ataques simulados y certificados
   n) Nube (AWS por SSH): consola de Central, tirar Registry/Front/Kafka, logs, Kafka en directo
   p) Abrir el panel web
  AJUSTES
   c) Comprobar que está todo listo         k) Configurar IP y claves
   b) Reconstruir las imágenes del Monitor y el Engine
   0) Salir (las estaciones siguen en marcha)
'@

while ($true) {
    Cabecera
    Write-Host $Menu
    $op = Read-Host 'Opción'
    $pausar = $true
    switch -regex ($op) {
        '^1$' {
            $lista = Preguntar '¿Qué estaciones? (números separados por espacios)' '1 2 3'
            $nums = @(($lista -split '[^0-9]+') | Where-Object { $_ } | ForEach-Object { [int]$_ })
            foreach ($n in $nums) { Arrancar-Estacion $n }
            if (Confirmar '¿Abro las ventanas de sus Monitores y Engines?') { foreach ($n in $nums) { Ventana-Monitor $n; Ventana-Engine $n } }
        }
        '^2$' {
            $n = Pedir-Num '¿Qué estación? (1 = WS_01)' 1
            if ($n) {
                [void](Levantar-Monitor $n)
                Info "Si $(Id-Ws $n) ya existe en el Registry, su alta dará 409: en su ventana pulsa 2 (Baja), 1 (Alta) y 3 (Autenticar)."
                Info 'O libérala antes desde r -> 3, y en su ventana basta con 1 y 3.'
                if (Confirmar '¿Abro su ventana?') { Ventana-Monitor $n }
            }
        }
        '^3$' { $n = Pedir-Num '¿Qué estación? (1 = WS_01)' 1; if ($n) { [void](Levantar-Engine $n); if (Confirmar '¿Abro su ventana?') { Ventana-Engine $n } } }
        '^4$' { $n = Pedir-Num '¿El Monitor de qué estación? (1 = WS_01)' 1; if ($n) { Ventana-Monitor $n } }
        '^5$' { $n = Pedir-Num '¿El Engine de qué estación? (1 = WS_01)' 1; if ($n) { Ventana-Engine $n } }
        '^6$' {
            $n = Pedir-Num '¿Qué estación? (1 = WS_01)' 1
            if ($n) {
                Titulo "Monitor $(Id-Ws $n)"; Dk-Texto @('logs', '--tail', '15', (Nombre-Monitor $n)) | Out-Host
                Titulo "Engine $(Id-Ws $n)";  Dk-Texto @('logs', '--tail', '15', (Nombre-Engine $n)) | Out-Host
            }
        }
        '^7$' {
            $n = Pedir-Num '¿El Monitor de qué estación? (1 = WS_01)' 1
            if ($n) {
                Tirar (Nombre-Monitor $n) "Monitor de $(Id-Ws $n)"
                Info 'Central pierde su conexión: en el panel la estación pasa a DESCONECTADA (y su Engine se pone en AVERIADA).'
                Info 'Al levantarlo otra vez (opción 2) se autentica solo con su token guardado.'
            }
        }
        '^8$' {
            $n = Pedir-Num '¿El Engine de qué estación? (1 = WS_01)' 1
            if ($n) {
                Tirar (Nombre-Engine $n) "Engine de $(Id-Ws $n)"
                Info 'Su Monitor pierde la conexión con él y avisa a Central: en el panel la estación sale como FUGA.'
                Info 'Al levantarlo otra vez (opción 3) se reconecta, recibe la clave y vuelve a DISPONIBLE.'
            }
        }
        '^9$' { $n = Pedir-Num '¿Qué estación? (1 = WS_01)' 1; if ($n) { Tirar (Nombre-Engine $n) "Engine de $(Id-Ws $n)"; Tirar (Nombre-Monitor $n) "Monitor de $(Id-Ws $n)" } }
        '^[xX]$' { Tirar-TodasEstaciones }
        '^[eE]$' { Ver-EstacionesCentral }
        '^[aA]$' { Ver-Auditoria 20 }
        '^[rR]$' { Menu-Registry; $pausar = $false }
        '^[nN]$' { Menu-Nube; $pausar = $false }
        '^[pP]$' { Abrir-Panel }
        '^[cC]$' {
            Titulo 'Comprobaciones'
            Comprobar-Comun
            if (Comprobar-Pc1) { Ok 'Truststore y claves de este PC presentes' }
            if ((Test-Path $TrustStore) -and $Cfg.TRUSTSTORE_PASS) {
                [void](Dk-Texto @('run', '--rm', '-v', ($TrustStore + ':/t.p12:ro'), $ImgJre, 'keytool', '-list', '-keystore', '/t.p12', '-storepass', $Cfg.TRUSTSTORE_PASS))
                if ($LASTEXITCODE -eq 0) { Ok 'TRUSTSTORE_PASS abre el truststore' } else { Fallo 'TRUSTSTORE_PASS no abre certs\wm-truststore.p12' }
            }
            foreach ($img in @($ImgMonitor, $ImgEngine)) {
                & docker image inspect $img *> $null
                if ($LASTEXITCODE -eq 0) { Ok "Imagen $img construida" } else { Aviso "Falta la imagen $img (se construye sola al levantar, o con b)" }
            }
        }
        '^[kK]$' { Configurar 'pc1' }
        '^[bB]$' { if (Construir 'monitor') { [void](Construir 'engine') } }
        '^(0|q|Q)$' { Write-Host 'Hasta luego. Las estaciones siguen en marcha (vuelve con lab\pc1_menu.bat).'; exit 0 }
        '^$' { $pausar = $false }
        default { Fallo 'Opción no válida' }
    }
    if ($pausar) { Pausa }
}
