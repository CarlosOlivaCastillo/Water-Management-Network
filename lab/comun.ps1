# =============================================================================
# lab/comun.ps1 - Funciones comunes de los scripts del laboratorio (Release 2) - WINDOWS
#
# No se ejecuta solo: lo cargan pc1_*.ps1 y pc2_*.ps1 (". $PSScriptRoot\comun.ps1").
#
#   PC1 = estaciones  (WM_WS_M Monitor + WM_WS_E Engine)
#   PC2 = operarios   (WM_FO) + clima (WM_W)
#   La parte Cloud (Central, API_Central, Registry, Kafka, Front, BD) ya está en AWS.
#
# Configuración: lab\lab.env (NO se sube a GitHub). Se crea desde el menú (opción k)
# o copiando lab\lab.env.ejemplo. Si una variable ya está definida en el entorno, manda esa.
# Funciona con Windows PowerShell 5.1 (el de serie) y con PowerShell 7.
# =============================================================================

$ErrorActionPreference = 'Continue'
try { [Console]::OutputEncoding = [System.Text.Encoding]::UTF8 } catch {}
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

$LabDir   = $PSScriptRoot
$RepoDir  = Split-Path $LabDir -Parent
$Config   = Join-Path $LabDir 'lab.env'

$RedLab     = 'wm-lab'                 # red Docker donde cada Monitor y su Engine se ven por nombre
$VolCred    = 'wm-lab-cred'            # tokens de los Monitores: sobreviven a tirar y volver a levantar
$ImgMonitor = 'wm-monitor:latest'
$ImgEngine  = 'wm-engine:latest'
$ImgFo      = 'wm-fo:latest'
$ImgW       = 'wm-w:latest'
$ImgJre     = 'eclipse-temurin:17-jre-alpine'   # trae keytool: sirve para mirar certificados sin instalar Java
$TrustStore = Join-Path $RepoDir 'certs\wm-truststore.p12'
$CertPem    = Join-Path $RepoDir 'certs\wm-cert.pem'
$NumWs      = 6
$Ubicaciones = @('', 'Parque Central - Norte', 'Parque Central - Sur', 'Jardines del Prado',
                 'Av. de las Palmeras', 'Plaza Mayor', 'Parque Fluvial Este')
$ClavesConfig = @('IP_AWS', 'IP_LOCAL', 'REGISTRY_API_KEY', 'TRUSTSTORE_PASS', 'OPENWEATHER_API_KEY', 'PEM_AWS')
$Cfg = @{}

# ---------------------------------------------------------------- pantalla
function Ok($t)     { Write-Host '[OK] ' -ForegroundColor Green -NoNewline; Write-Host $t }
function Aviso($t)  { Write-Host '[!]  ' -ForegroundColor Yellow -NoNewline; Write-Host $t }
function Fallo($t)  { Write-Host '[X]  ' -ForegroundColor Red -NoNewline; Write-Host $t }
function Info($t)   { Write-Host '-->  ' -ForegroundColor Cyan -NoNewline; Write-Host $t }
function Titulo($t) { Write-Host ''; Write-Host "== $t ==" -ForegroundColor White }
function Pausa      { Write-Host ''; [void](Read-Host 'Pulsa ENTER para volver al menú') }
function Confirmar($t) { $r = Read-Host "$t (s/N)"; return ($r -match '^[sSyY]') }
function Preguntar($t, $def) {
    $r = Read-Host $(if ($def) { "$t [$def]" } else { $t })
    if ([string]::IsNullOrWhiteSpace($r)) { return $def } else { return $r.Trim() }
}
# Pedir-Num "texto" defecto -> número 1..99 (acepta 1, 01, WS_01, FO_02...) o $null
function Pedir-Num($t, $def = 1) {
    $r = Read-Host "$t [$def]"
    if ([string]::IsNullOrWhiteSpace($r)) { $r = "$def" }
    $r = $r -replace '[^0-9]', ''
    if (-not $r -or [int]$r -lt 1 -or [int]$r -gt 99) { Fallo 'Número no válido'; return $null }
    return [int]$r
}
function Enmascarar($s) {
    if ([string]::IsNullOrEmpty($s)) { return '(sin definir)' }
    return ('{0}... ({1} caracteres)' -f $s.Substring(0, [Math]::Min(4, $s.Length)), $s.Length)
}

# ---------------------------------------------------------------- docker
# Ejecuta docker y devuelve su salida (stdout + stderr juntos, como texto). $LASTEXITCODE queda con su código.
function Dk-Texto([string[]]$a) {
    $salida = & docker @a 2>&1 | ForEach-Object { "$_" }
    return ($salida -join "`n")
}
function Docker-Ok { & docker info *> $null; return ($LASTEXITCODE -eq 0) }

function Estado-Cont($nombre) {   # running | exited | created | restarting | ... | none (no existe)
    $s = & docker inspect -f '{{.State.Status}}' $nombre 2>$null
    if ($LASTEXITCODE -eq 0 -and $s) { return ("$s").Trim() } else { return 'none' }
}
function Esta-EnMarcha($nombre) { return ((Estado-Cont $nombre) -in @('running', 'restarting')) }

function Marca-Estado($estado, [int]$ancho = 0) {
    switch ($estado) {
        'running'    { $t = '* en marcha';  $c = 'Green' }
        'restarting' { $t = '~ reiniciando'; $c = 'Yellow' }
        'none'       { $t = '-';            $c = 'DarkGray' }
        default      { $t = 'o parado';     $c = 'Yellow' }
    }
    Write-Host ($t.PadRight($ancho)) -ForegroundColor $c -NoNewline
}

function Asegurar-Red {
    & docker network inspect $RedLab *> $null
    if ($LASTEXITCODE -ne 0) { & docker network create $RedLab | Out-Null }
}

function Datos-Imagen($que) {
    switch ($que) {
        'monitor' { return @($ImgMonitor, 'WM_WS\Dockerfile.monitor') }
        'engine'  { return @($ImgEngine,  'WM_WS\Dockerfile.engine') }
        'fo'      { return @($ImgFo,      'WM_FO\Dockerfile') }
        'w'       { return @($ImgW,       'WM_W\Dockerfile') }
    }
}
function Construir($que) {
    $img, $df = Datos-Imagen $que
    Info "Construyendo $img (la primera vez tarda unos minutos)..."
    & docker build -t $img -f (Join-Path $RepoDir $df) $RepoDir | Out-Host
    if ($LASTEXITCODE -eq 0) { Ok "Imagen $img lista"; return $true }
    Fallo "No se pudo construir $img"; return $false
}
function Asegurar-Imagen($que) {
    $img, $df = Datos-Imagen $que
    & docker image inspect $img *> $null
    if ($LASTEXITCODE -eq 0) { return $true }
    return (Construir $que)
}

# ---------------------------------------------------------------- configuración
function Detectar-IpLocal {
    # Truco: un socket UDP "conectado" a una IP de Internet dice qué IP local usaría (no envía nada)
    try {
        $u = New-Object System.Net.Sockets.UdpClient
        $u.Connect('1.1.1.1', 53)
        $ip = $u.Client.LocalEndPoint.Address.ToString()
        $u.Close()
        return $ip
    } catch { return '' }
}

function Cargar-Config {
    foreach ($k in $ClavesConfig) { $Cfg[$k] = [Environment]::GetEnvironmentVariable($k) }
    if (Test-Path $Config) {
        foreach ($linea in Get-Content $Config -Encoding UTF8) {
            if ($linea -match '^\s*#' -or $linea -notmatch '=') { continue }
            $k, $v = $linea -split '=', 2
            $k = $k.Trim(); $v = $v.Trim().Trim('"')
            if ($ClavesConfig -contains $k -and [string]::IsNullOrEmpty($Cfg[$k])) { $Cfg[$k] = $v }
        }
    }
    if ([string]::IsNullOrEmpty($Cfg.IP_AWS))   { $Cfg.IP_AWS = '3.232.238.221' }
    if ([string]::IsNullOrEmpty($Cfg.IP_LOCAL)) { $Cfg.IP_LOCAL = Detectar-IpLocal }
    Aplicar-Config
}

function Aplicar-Config {
    $script:IpAws    = $Cfg.IP_AWS
    $script:IpLocal  = $Cfg.IP_LOCAL
    $script:UrlApi   = "http://$($Cfg.IP_AWS):8081/api"
    $script:UrlReg   = "https://$($Cfg.IP_AWS):8090/registry/ws"
    $script:UrlPanel = "http://$($Cfg.IP_AWS):3000"
    $script:ApiCentralUrl = "http://$($Cfg.IP_AWS):8081"
}

function Guardar-Config {
    $lineas = @('# Configuración del laboratorio. NO se sube a GitHub (.gitignore). Se edita desde el menú (opción k).')
    foreach ($k in $ClavesConfig) { if (-not [string]::IsNullOrEmpty($Cfg[$k])) { $lineas += "$k=$($Cfg[$k])" } }
    [System.IO.File]::WriteAllLines($Config, [string[]]$lineas, (New-Object System.Text.UTF8Encoding $false))
    Ok 'Guardado en lab\lab.env (solo en este PC)'
}

function Leer-Secreto($clave, $texto) {
    $r = Read-Host "$texto [ahora: $(Enmascarar $Cfg[$clave])]"
    if (-not [string]::IsNullOrWhiteSpace($r)) { $Cfg[$clave] = $r.Trim() }
}

function Configurar($rol) {
    Titulo 'Configuración (se guarda en lab\lab.env, que no se sube a GitHub)'
    Write-Host 'ENTER deja el valor actual. Las claves están en AWS_LABORATORIO.md (fuera del repo).'
    $Cfg.IP_AWS   = Preguntar 'IP de AWS' $Cfg.IP_AWS
    $Cfg.IP_LOCAL = Preguntar 'IP de este PC (sale en la auditoría)' $Cfg.IP_LOCAL
    if ($rol -eq 'pc1') {
        Leer-Secreto 'REGISTRY_API_KEY' 'Clave de alta del Registry (REGISTRY_API_KEY)'
        Leer-Secreto 'TRUSTSTORE_PASS' 'Contraseña del truststore (TRUSTSTORE_PASS)'
    } else {
        Leer-Secreto 'OPENWEATHER_API_KEY' 'API key de OpenWeather'
        Leer-Secreto 'REGISTRY_API_KEY' 'Clave de alta del Registry (opcional: solo para las pruebas del Registry)'
    }
    $Cfg.PEM_AWS = Preguntar 'Ruta de labsuser.pem (opcional: menú Nube por SSH)' $Cfg.PEM_AWS
    Aplicar-Config
    Guardar-Config
}

# ---------------------------------------------------------------- ventanas
# Abrir-Ventana "título" "comandos de PowerShell" -> ventana nueva de PowerShell con eso
function Abrir-Ventana($titulo, $comandos) {
    $codigo = @"
`$host.UI.RawUI.WindowTitle = '$($titulo -replace "'", "''")'
try { [Console]::OutputEncoding = [System.Text.Encoding]::UTF8 } catch {}
Write-Host '=== $($titulo -replace "'", "''") ===' -ForegroundColor Cyan
$comandos
Write-Host ''
[void](Read-Host 'Pulsa ENTER para cerrar esta ventana')
"@
    $codificado = [Convert]::ToBase64String([System.Text.Encoding]::Unicode.GetBytes($codigo))
    Start-Process powershell -ArgumentList @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-EncodedCommand', $codificado) | Out-Null
    Ok "Abierta la ventana «$titulo»"
}

# Ventana-Contenedor contenedor "título" "chuleta de su menú"
function Ventana-Contenedor($nom, $tit, $chuleta) {
    if (-not (Esta-EnMarcha $nom)) { Fallo "$nom no está en marcha: levántalo primero"; return }
    $c = @"
Write-Host '$($chuleta -replace "'", "''")' -ForegroundColor Yellow
Write-Host 'Para salir SIN pararlo: cierra la ventana, o Ctrl+P y luego Ctrl+Q. NO pulses Ctrl+C (lo para).' -ForegroundColor Yellow
Write-Host '----------------------------------------------------------------------------------'
cmd /c "docker logs --tail 25 $nom 2>&1"
docker attach --sig-proxy=false $nom
"@
    Abrir-Ventana $tit $c
}

function Abrir-Panel { Info "Panel: $UrlPanel"; Start-Process $UrlPanel }

# ---------------------------------------------------------------- API_Central (HTTP :8081)
function Api-Get($ruta, [int]$seg = 5) {
    try { return Invoke-RestMethod -Uri "$UrlApi/$ruta" -TimeoutSec $seg -UseBasicParsing } catch { return $null }
}

function Leer-EstadoCentral {
    $script:EstCentral = @{}
    $lista = Api-Get 'estaciones' 3
    if ($lista) { foreach ($e in @($lista)) { $script:EstCentral[$e.idWS] = $e } }
}

function Marca-Central($ws) {
    $e = $script:EstCentral[$ws]
    if (-not $e) { Write-Host 'no registrada' -ForegroundColor DarkGray -NoNewline; return }
    $color = switch ($e.estado) { 'DISPONIBLE' { 'Green' } 'REGANDO' { 'Cyan' } 'DESCONECTADA' { 'DarkGray' } default { 'Red' } }
    Write-Host ("{0,-17}" -f $e.estado) -ForegroundColor $color -NoNewline
    Write-Host (' token {0}  clave AES {1}' -f $(if ($e.tieneToken) { 'si' } else { 'no' }), $(if ($e.tieneClave) { 'si' } else { 'no' })) -NoNewline
    if ($e.errorCifrado) { Write-Host '  !! mensajes ininteligibles' -ForegroundColor Red -NoNewline }
}

function Ver-EstacionesCentral {
    Titulo "Estaciones según Central (GET $UrlApi/estaciones)"
    $lista = Api-Get 'estaciones'
    if (-not $lista) { Fallo "API_Central no responde ($UrlApi)"; return }
    @($lista) | Select-Object idWS, estado, ubicacion, ciudad, operador,
        @{ n = 'token'; e = { if ($_.tieneToken) { 'sí' } else { 'no' } } },
        @{ n = 'claveAES'; e = { if ($_.tieneClave) { 'sí' } else { 'no' } } } | Format-Table -AutoSize | Out-Host
}

function Ver-Auditoria([int]$n = 15) {
    Titulo "Últimas $n entradas de la auditoría (GET $UrlApi/auditoria?limit=$n)"
    $lista = Api-Get "auditoria?limit=$n"
    if (-not $lista) { Fallo 'API_Central no responde'; return }
    @($lista) | Select-Object timestamp, actor, origen_ip, accion, resultado, detalle | Format-Table -AutoSize -Wrap | Out-Host
}

function Ver-Clima {
    Titulo "Clima y alertas por estación (GET $UrlApi/clima)"
    $lista = Api-Get 'clima'
    if ($lista) { @($lista) | Format-Table -AutoSize | Out-Host }
    $e = Api-Get 'clima/estado'
    Write-Host "  Estado de WM_W según Central: disponible=$($e.disponible) motivo=$($e.motivo)"
}

# ---------------------------------------------------------------- HTTPS con nuestro certificado
# El Registry usa un certificado autofirmado. Igual que el truststore de los Monitores, aquí solo se
# acepta ESE certificado (se compara con certs\wm-cert.pem byte a byte). Con -SinCA se usa la
# validación normal de Windows, que lo rechaza por autofirmado.
if (-not ('WmPin' -as [type])) {
    Add-Type -TypeDefinition @'
using System;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
public static class WmPin {
    public static byte[] Esperado;
    public static bool SoloNuestro = true;
    public static bool Validar(object s, X509Certificate c, X509Chain ch, SslPolicyErrors e) {
        if (!SoloNuestro) return e == SslPolicyErrors.None;
        if (Esperado == null || c == null) return false;
        byte[] r = c.GetRawCertData();
        if (r.Length != Esperado.Length) return false;
        for (int i = 0; i < r.Length; i++) if (r[i] != Esperado[i]) return false;
        return true;
    }
}
'@
}
$script:CallbackPin = [System.Delegate]::CreateDelegate([System.Net.Security.RemoteCertificateValidationCallback], [WmPin].GetMethod('Validar'))
# PowerShell 5.1 (.NET Framework) puede no ofrecer TLS 1.2 por defecto; el Registry acepta TLS 1.2 y 1.3.
if ($PSVersionTable.PSVersion.Major -le 5) {
    [System.Net.ServicePointManager]::SecurityProtocol = [System.Net.SecurityProtocolType]::Tls12
}

function Asegurar-Pem {
    if (-not (Test-Path $CertPem)) {
        if ((Test-Path $TrustStore) -and $Cfg.TRUSTSTORE_PASS) {
            $pem = Dk-Texto @('run', '--rm', '-v', ($TrustStore + ':/t.p12:ro'), $ImgJre, 'keytool', '-exportcert', '-rfc',
                              '-alias', 'wm', '-keystore', '/t.p12', '-storepass', $Cfg.TRUSTSTORE_PASS)
            if ($pem -match '-----BEGIN CERTIFICATE-----[\s\S]*-----END CERTIFICATE-----') {
                [System.IO.File]::WriteAllText($CertPem, $Matches[0] + "`n")
                Ok 'He sacado certs\wm-cert.pem del truststore'
            }
        }
    }
    if (-not (Test-Path $CertPem)) { Fallo 'Falta certs\wm-cert.pem: cópialo a la carpeta certs\ junto con el truststore'; return $false }
    $b64 = ((Get-Content $CertPem -Raw) -replace '-----[A-Z ]+-----', '') -replace '\s', ''
    [WmPin]::Esperado = [Convert]::FromBase64String($b64)
    return $true
}

# Invoke-Http metodo url @{cabeceras} 'cuerpo' [-SinCA] -> @{ Codigo = '200'; Cuerpo = '...' }
function Invoke-Http($metodo, $url, $cabeceras = @{}, $cuerpo = $null, [switch]$SinCA) {
    [WmPin]::SoloNuestro = -not $SinCA
    try {
        $req = [System.Net.HttpWebRequest]::Create($url)
        $req.Method = $metodo
        $req.Timeout = 10000; $req.ReadWriteTimeout = 10000
        if ($url.StartsWith('https')) { $req.ServerCertificateValidationCallback = $script:CallbackPin }
        foreach ($k in $cabeceras.Keys) {
            if ($k -eq 'Content-Type') { $req.ContentType = $cabeceras[$k] } else { $req.Headers.Add($k, $cabeceras[$k]) }
        }
        if ($null -ne $cuerpo) {
            $bytes = [System.Text.Encoding]::UTF8.GetBytes($cuerpo)
            $req.ContentLength = $bytes.Length
            $s = $req.GetRequestStream(); $s.Write($bytes, 0, $bytes.Length); $s.Close()
        } elseif ($metodo -in @('POST', 'PUT')) { $req.ContentLength = 0 }
        $resp = $req.GetResponse()
    } catch {
        $ex = $_.Exception
        while ($ex -and -not ($ex -is [System.Net.WebException])) { $ex = $ex.InnerException }
        if ($ex -and $ex.Response) { $resp = $ex.Response }
        else {
            $msg = if ($ex) { $ex.Message } else { $_.Exception.Message }
            if ($ex -and $ex.InnerException) { $msg += ' (' + $ex.InnerException.Message + ')' }
            return @{ Codigo = '000'; Cuerpo = $msg }
        }
    }
    $codigo = [int]$resp.StatusCode
    $sr = New-Object System.IO.StreamReader($resp.GetResponseStream(), [System.Text.Encoding]::UTF8)
    $texto = $sr.ReadToEnd(); $sr.Close(); $resp.Close()
    return @{ Codigo = "$codigo"; Cuerpo = $texto }
}

# Peticion "qué se prueba" "esperado" metodo url @{cabeceras} 'cuerpo' [-SinCA]
# Enseña el curl equivalente (como harías con Postman), la respuesta y si es lo esperado.
function Peticion($desc, $esperado, $metodo, $url, $cabeceras = @{}, $cuerpo = $null, [switch]$SinCA) {
    Write-Host ''; Write-Host "> $desc" -ForegroundColor White
    $m = 'curl'
    if (-not $SinCA -and $url.StartsWith('https')) { $m += ' --cacert certs/wm-cert.pem' }
    if ($metodo -ne 'GET') { $m += " -X $metodo" }
    $m += " $url"
    foreach ($k in $cabeceras.Keys) { $m += " -H '${k}: $($cabeceras[$k])'" }
    if ($null -ne $cuerpo) { $m += " --data '$cuerpo'" }
    if ($Cfg.REGISTRY_API_KEY) { $m = $m.Replace($Cfg.REGISTRY_API_KEY, '<REGISTRY_API_KEY>') }
    Write-Host "  `$ $m" -ForegroundColor DarkGray
    $r = Invoke-Http $metodo $url $cabeceras $cuerpo -SinCA:$SinCA
    Write-Host "  <- HTTP $($r.Codigo)  $($r.Cuerpo)"
    if ($r.Codigo -eq $esperado) { Ok "Lo esperado ($esperado)" } else { Aviso "Se esperaba $esperado" }
    $script:UltimoCuerpo = $r.Cuerpo
    return
}

function Probar-Puerto($h, [int]$p) {
    $c = New-Object System.Net.Sockets.TcpClient
    try {
        $iar = $c.BeginConnect($h, $p, $null, $null)
        if ($iar.AsyncWaitHandle.WaitOne(4000) -and $c.Connected) { return $true }
        return $false
    } catch { return $false } finally { $c.Close() }
}

function Comprobar-Comun {
    if (Docker-Ok) { Ok "Docker responde (versión $(& docker version --format '{{.Server.Version}}' 2>$null))" }
    else { Fallo 'Docker no responde: ¿está abierto Docker Desktop?' }
    if ($IpLocal) { Ok "IP de este PC: $IpLocal" } else { Aviso 'No sé la IP de este PC (configúrala con k)' }
    Info "Conexión con AWS ($IpAws):"
    try { Invoke-WebRequest -Uri "$UrlApi/estaciones" -TimeoutSec 5 -UseBasicParsing | Out-Null; Ok '  API_Central :8081 responde' }
    catch { Fallo '  API_Central :8081 no responde' }
    if (Probar-Puerto $IpAws 8080) { Ok '  Central :8080 (socket TLS) acepta conexiones' } else { Fallo '  Central :8080 no acepta conexiones' }
    if (Probar-Puerto $IpAws 9092) { Ok '  Kafka :9092 acepta conexiones' } else { Fallo '  Kafka :9092 no acepta conexiones' }
    if (Asegurar-Pem) {
        $r = Invoke-Http 'GET' "$UrlReg/WS_01"
        if ($r.Codigo -in @('200', '404')) { Ok "  Registry :8090 responde por HTTPS y su certificado es el nuestro (HTTP $($r.Codigo))" }
        else { Fallo "  Registry :8090: HTTPS no verificado o no responde ($($r.Codigo) $($r.Cuerpo))" }
        if ($Cfg.REGISTRY_API_KEY) { Comprobar-ClaveRegistry }
    }
}

# Un POST con la clave y el cuerpo vacío: si la clave vale, el Registry responde 400 (faltan datos)
# antes de crear nada; si no vale, 401. Así se comprueba sin dar de alta nada.
function Comprobar-ClaveRegistry {
    $r = Invoke-Http 'POST' $UrlReg @{ 'X-Api-Key' = $Cfg.REGISTRY_API_KEY; 'Content-Type' = 'application/json' } '{}'
    switch ($r.Codigo) {
        '400' { Ok '  REGISTRY_API_KEY es la buena (el Registry la acepta)' }
        '401' { Fallo '  REGISTRY_API_KEY NO coincide con la del Registry (401)' }
        default { Aviso "  No he podido comprobar REGISTRY_API_KEY (HTTP $($r.Codigo))" }
    }
}

# ---------------------------------------------------------------- Registry (HTTPS :8090)
function Necesita-ClaveRegistry {
    if ($Cfg.REGISTRY_API_KEY) { return $true }
    Fallo 'Falta REGISTRY_API_KEY: configúrala con la opción k del menú'; return $false
}
$JsonCT = 'application/json'

function Registry-BajaAdmin($ws, [switch]$Callado) {   # $true si ya no existe
    $r = Invoke-Http 'GET' "$UrlReg/$ws"
    if ($r.Codigo -eq '404') { return $true }
    $r = Invoke-Http 'DELETE' "$UrlReg/$ws" @{ 'X-Api-Key' = $Cfg.REGISTRY_API_KEY }
    switch ($r.Codigo) {
        '204' { if (-not $Callado) { Ok "$ws dado de baja en el Registry (con la clave de administración)" }; return $true }
        '409' { Fallo "$ws está regando: para antes el riego"; return $false }
        default { Fallo "No se pudo dar de baja $ws (HTTP $($r.Codigo) $($r.Cuerpo))"; return $false }
    }
}

function Registry-Demo {
    if (-not (Necesita-ClaveRegistry) -or -not (Asegurar-Pem)) { return }
    $id = 'WS_PRUEBA'
    Titulo "Demo completa de la API REST del Registry con la estación $id"
    Write-Host 'Es lo mismo que harías con Postman: cada paso enseña la petición y la respuesta.'
    [void](Registry-BajaAdmin $id -Callado)
    $k = @{ 'X-Api-Key' = $Cfg.REGISTRY_API_KEY; 'Content-Type' = $JsonCT }
    Peticion '1. Alta con la clave de alta -> 201 y el token (solo se ve esta vez)' '201' 'POST' $UrlReg $k "{`"idWS`":`"$id`",`"ubicacion`":`"Banco de pruebas`",`"ciudad`":`"Alicante`"}"
    if ($script:UltimoCuerpo -notmatch '"token":"([^"]+)"') { Fallo 'No llegó el token: paro la demo'; return }
    $t1 = $Matches[1]
    Peticion '2. Consulta pública -> 200, sin token ni hash' '200' 'GET' "$UrlReg/$id"
    Peticion '3. Modificar su ciudad con SU token (Bearer) -> 200' '200' 'PUT' "$UrlReg/$id" @{ 'Authorization' = "Bearer $t1"; 'Content-Type' = $JsonCT } '{"ciudad":"Madrid"}'
    Peticion "4. Usar el token de $id para modificar WS_01 -> 403 (no es suyo)" '403' 'PUT' "$UrlReg/WS_01" @{ 'Authorization' = "Bearer $t1"; 'Content-Type' = $JsonCT } '{"ciudad":"Madrid"}'
    Peticion '5. Renovar el token -> 200 y un token nuevo' '200' 'POST' "$UrlReg/$id/token" @{ 'Authorization' = "Bearer $t1" }
    $t2 = if ($script:UltimoCuerpo -match '"token":"([^"]+)"') { $Matches[1] } else { $t1 }
    Peticion '6. El token viejo ya no vale -> 403' '403' 'PUT' "$UrlReg/$id" @{ 'Authorization' = "Bearer $t1"; 'Content-Type' = $JsonCT } '{"ciudad":"Valencia"}'
    Peticion '7. Baja con el token nuevo -> 204' '204' 'DELETE' "$UrlReg/$id" @{ 'Authorization' = "Bearer $t2" }
    Peticion '8. Ya no existe -> 404' '404' 'GET' "$UrlReg/$id"
    [void](Registry-BajaAdmin $id -Callado)
    Write-Host ''; Info 'Todo esto ha quedado en la auditoría (opción a): ALTA_WS, MODIFICAR_WS, AUTH_FAIL, BAJA_WS...'
}

function Ver-Certificado {
    Titulo "Certificado que presenta el servidor ($IpAws`:8090)"
    if (-not (Asegurar-Pem)) { return }
    $tcp = New-Object System.Net.Sockets.TcpClient
    try {
        $tcp.Connect($IpAws, 8090)
        $ssl = New-Object System.Net.Security.SslStream($tcp.GetStream(), $false, $script:CallbackPin)
        [WmPin]::SoloNuestro = $true
        $ssl.AuthenticateAsClient($IpAws)
        $cert = New-Object System.Security.Cryptography.X509Certificates.X509Certificate2($ssl.RemoteCertificate)
        Write-Host "  Protocolo: $($ssl.SslProtocol)   Cifrado: $($ssl.CipherAlgorithm) $($ssl.CipherStrength) bits"
        Write-Host "  Sujeto:    $($cert.Subject)"
        Write-Host "  Emisor:    $($cert.Issuer)"
        Write-Host "  Válido:    $($cert.NotBefore) -> $($cert.NotAfter)"
        Write-Host "  Huella:    $($cert.Thumbprint) (SHA-1)"
        $san = $cert.Extensions | Where-Object { $_.Oid.Value -eq '2.5.29.17' }
        if ($san) { Write-Host "  SAN:       $($san.Format($false))" }
        $ssl.Close()
    } catch { Fallo "No se pudo conectar: $($_.Exception.Message)" } finally { $tcp.Close() }
    Write-Host ''
    Info 'Emisor = sujeto: es autofirmado. Por eso los clientes llevan el truststore con este mismo certificado.'
    Info '(Windows 10 no sabe TLS 1.3 y negocia TLS 1.2; los Monitores, con Java, usan TLS 1.3.)'
}

function Ver-Truststore {
    Titulo 'Qué hay dentro de certs\wm-truststore.p12'
    if (-not (Test-Path $TrustStore)) { Fallo 'No está certs\wm-truststore.p12'; return }
    if (-not $Cfg.TRUSTSTORE_PASS) { Fallo 'Falta TRUSTSTORE_PASS (opción k)'; return }
    $t = Dk-Texto @('run', '--rm', '-v', ($TrustStore + ':/t.p12:ro'), $ImgJre, 'keytool', '-list', '-v', '-keystore', '/t.p12', '-storepass', $Cfg.TRUSTSTORE_PASS)
    $t -split "`n" | Where-Object { $_ -match 'Alias|Entry type|Owner|Issuer|Valid|SHA256:|DNSName|IPAddress' } | Select-Object -First 14 | Out-Host
    Write-Host ''; Info 'Solo hay un certificado de confianza (trustedCertEntry): NO lleva la clave privada.'
}

function Menu-Registry {
    while ($true) {
        Titulo "REGISTRY - API REST por HTTPS en AWS ($UrlReg)"
        Write-Host @'
  1) Consultar una estación (GET: es pública, nunca devuelve el token)
  2) Demo completa de la API con una estación de prueba (alta -> modificar -> renovar -> baja)
  3) Dar de baja una estación con la clave de administración
     (para que su Monitor pueda hacer el alta en vivo sin el 409)
  -- Ataques simulados (lo que harías con Postman) --
  4) Alta SIN clave de alta                                  -> 401
  5) Alta con una clave de alta FALSA                         -> 401
  6) Alta duplicada de WS_01                                  -> 409
  7) Alta con datos maliciosos ('#' en el id, inyección SQL)  -> 400
  8) Modificar WS_01 sin token                                -> 401
  9) Modificar WS_01 con un token inventado                   -> 403
  h) Hablarle por HTTP en vez de HTTPS                        -> no contesta
  s) Conectar sin fiarse de nuestro certificado               -> Windows lo rechaza (autofirmado)
  -- Certificados --
  c) Ver el certificado que presenta el servidor
  t) Ver qué hay dentro de nuestro truststore
  a) Últimas entradas de la auditoría
  0) Volver
'@
        $op = Read-Host 'Opción'
        $jk = @{ 'X-Api-Key' = $Cfg.REGISTRY_API_KEY; 'Content-Type' = $JsonCT }
        switch -regex ($op) {
            '^1$' { if (Asegurar-Pem) { $n = Pedir-Num '¿Qué estación? (1 = WS_01)' 1; if ($n) { $ws = 'WS_{0:D2}' -f $n; Peticion "Consulta pública de $ws" '200' 'GET' "$UrlReg/$ws" } } }
            '^2$' { Registry-Demo }
            '^3$' { if ((Necesita-ClaveRegistry) -and (Asegurar-Pem)) { $n = Pedir-Num '¿Qué estación dar de baja? (1 = WS_01)' 1
                        if ($n -and (Registry-BajaAdmin ('WS_{0:D2}' -f $n))) { Info 'Ahora, en la ventana de su Monitor: 1 (Alta) y 3 (Autenticar).' } } }
            '^4$' { if (Asegurar-Pem) { Peticion 'Alta sin cabecera X-Api-Key' '401' 'POST' $UrlReg @{ 'Content-Type' = $JsonCT } '{"idWS":"WS_99","ubicacion":"Intruso","ciudad":"Alicante"}' } }
            '^5$' { if (Asegurar-Pem) { Peticion 'Alta con una X-Api-Key inventada' '401' 'POST' $UrlReg @{ 'X-Api-Key' = 'soy-un-intruso'; 'Content-Type' = $JsonCT } '{"idWS":"WS_99","ubicacion":"Intruso","ciudad":"Alicante"}' } }
            '^6$' { if ((Necesita-ClaveRegistry) -and (Asegurar-Pem)) { Peticion 'Alta de WS_01, que ya existe' '409' 'POST' $UrlReg $jk '{"idWS":"WS_01","ubicacion":"Repetida","ciudad":"Alicante"}' } }
            '^7$' { if ((Necesita-ClaveRegistry) -and (Asegurar-Pem)) {
                        Peticion "Id con '#', que rompería el protocolo de sockets" '400' 'POST' $UrlReg $jk '{"idWS":"WS#99","ubicacion":"x","ciudad":"Alicante"}'
                        Peticion 'Intento de inyección SQL en el id' '400' 'POST' $UrlReg $jk "{`"idWS`":`"WS_99' OR '1'='1`",`"ubicacion`":`"x`",`"ciudad`":`"Alicante`"}"
                        Peticion 'Ciudad vacía' '400' 'POST' $UrlReg $jk '{"idWS":"WS_99","ubicacion":"x","ciudad":""}'
                        Info 'Además, el SQL va con PreparedStatement: aunque pasara la validación, no se ejecutaría.' } }
            '^8$' { if (Asegurar-Pem) { Peticion 'Modificar WS_01 sin Authorization' '401' 'PUT' "$UrlReg/WS_01" @{ 'Content-Type' = $JsonCT } '{"ciudad":"Madrid"}' } }
            '^9$' { if (Asegurar-Pem) { Peticion 'Modificar WS_01 con un token inventado' '403' 'PUT' "$UrlReg/WS_01" @{ 'Authorization' = 'Bearer token-inventado-1234'; 'Content-Type' = $JsonCT } '{"ciudad":"Madrid"}' } }
            '^[hH]$' { Peticion 'Petición por HTTP (sin TLS) al puerto del Registry' '000' 'GET' "http://$IpAws`:8090/registry/ws/WS_01"
                       Info 'El Registry solo habla TLS: una petición en claro no recibe respuesta.' }
            '^[sS]$' { if (Asegurar-Pem) { Peticion 'HTTPS fiándose solo de los certificados de Windows' '000' 'GET' "$UrlReg/WS_01" -SinCA
                       Info 'Por eso los Monitores llevan el truststore: sin él, no se fían del servidor (y así se evita un Man-in-the-Middle).' } }
            '^[cC]$' { Ver-Certificado }
            '^[tT]$' { Ver-Truststore }
            '^[aA]$' { Ver-Auditoria 15 }
            '^0?$'   { return }
            default  { Fallo 'Opción no válida' }
        }
        Pausa
    }
}

# ---------------------------------------------------------------- nube (AWS por SSH)
$ServiciosNube = @('central', 'registry', 'front', 'broker')
$ComposeNube = 'cd Water-Management-Network && sudo docker compose -f docker-compose.cloud.yml'

function Preparar-Pem {
    if (-not $Cfg.PEM_AWS -or -not (Test-Path $Cfg.PEM_AWS)) { Fallo 'Para esto hace falta labsuser.pem: configura su ruta con la opción k'; return $false }
    if (-not (Get-Command ssh -ErrorAction SilentlyContinue)) { Fallo 'Falta el cliente ssh de Windows (Configuración > Aplicaciones > Características opcionales > Cliente OpenSSH)'; return $false }
    # ssh rechaza una clave privada que puedan leer otros usuarios: se deja solo para el usuario actual
    & icacls $Cfg.PEM_AWS /inheritance:r /grant:r "$($env:USERNAME):(R)" *> $null
    return $true
}
function Ssh-Aws($remoto) { & ssh -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new -i $Cfg.PEM_AWS "ubuntu@$IpAws" $remoto }
function Ssh-Ventana($titulo, $remoto, $nota = '') {
    $c = ''
    if ($nota) { $c += "Write-Host '$($nota -replace "'", "''")' -ForegroundColor Yellow`n" }
    $c += "ssh -t -o ConnectTimeout=10 -i '$($Cfg.PEM_AWS -replace "'", "''")' ubuntu@$IpAws '$($remoto -replace "'", "''")'"
    Abrir-Ventana $titulo $c
}
function Pedir-Servicio {
    $s = (Read-Host '¿Qué servicio? (central / registry / front / broker)').Trim().ToLower()
    if ($ServiciosNube -notcontains $s) { Fallo 'Servicio no válido'; return $null }
    return $s
}

function Menu-Nube {
    if (-not (Preparar-Pem)) { Pausa; return }
    while ($true) {
        Titulo "NUBE - AWS por SSH (ubuntu@$IpAws)"
        Write-Host @'
  1) Ver qué contenedores hay en marcha en AWS
  2) Abrir la consola de Central (8 = revocar la clave de una WS - 9 = parar/arrancar API_Central)
  3) Tirar un servicio de la nube (registry, front, central, broker)
  4) Volver a levantar un servicio de la nube
  5) Ver los logs de un servicio en directo (ventana nueva)
  6) Ver la auditoría en directo (audit.log, ventana nueva)
  7) Ver los mensajes de Kafka tal como viajan (ventana nueva)
  0) Volver
'@
        $op = Read-Host 'Opción'
        switch -regex ($op) {
            '^1$' { Ssh-Aws "$ComposeNube ps --format 'table {{.Name}}\t{{.Status}}\t{{.Ports}}'" }
            '^2$' { Ssh-Ventana 'CENTRAL (AWS)' 'sudo docker attach --sig-proxy=false wm_central' '8 = revocar clave - 9 = API_Central on/off - Para salir: Ctrl+P y Ctrl+Q (o cierra la ventana)' }
            '^3$' { $s = Pedir-Servicio
                    if ($s) {
                        switch ($s) {
                            'registry' { Info 'Sin Registry no hay altas nuevas, pero las WS ya autenticadas siguen regando.' }
                            'front'    { Info 'Sin Front no se ve el panel, pero el sistema sigue funcionando.' }
                            'central'  { Aviso 'Sin Central no se atiende a nadie: las WS lo detectan y se reconectan cuando vuelve.' }
                            'broker'   { Aviso 'Sin Kafka no viajan ni órdenes ni telemetría.' }
                        }
                        if (Confirmar "¿Tiro $s en AWS?") { Ssh-Aws "$ComposeNube stop $s"; Ok "$s parado. Vuelve a levantarlo con la opción 4." }
                    } }
            '^4$' { $s = Pedir-Servicio; if ($s) { Ssh-Aws "$ComposeNube start $s"; Ok "$s levantado" } }
            '^5$' { $s = Pedir-Servicio; if ($s) { Ssh-Ventana "LOGS $s (AWS)" "$ComposeNube logs -f --tail 30 $s" } }
            '^6$' { Ssh-Ventana 'AUDITORIA EN DIRECTO (AWS)' 'sudo docker exec wm_central tail -n 20 -f /datos/audit.log' }
            '^7$' { Write-Host '  1) ordenes-riego (Central -> Engine, cifrado)   2) telemetria-estaciones (Engine -> Central, cifrado)'
                    Write-Host '  3) peticiones_riego (FO -> Central, en claro)'
                    $t = switch (Read-Host '¿Qué topic?') { '1' { 'ordenes-riego' } '2' { 'telemetria-estaciones' } '3' { 'peticiones_riego' } default { '' } }
                    if ($t) { Ssh-Ventana "KAFKA $t (AWS)" "sudo docker exec broker kafka-console-consumer.sh --bootstrap-server broker:29092 --topic $t --property print.key=true" 'Pide un riego para ver pasar mensajes. Los de las estaciones salen como ENC#... (cifrados).' } }
            '^0?$' { return }
            default { Fallo 'Opción no válida' }
        }
        Pausa
    }
}

# ---------------------------------------------------------------- estaciones (PC1)
function Id-Ws([int]$n)          { 'WS_{0:D2}' -f $n }
function Nombre-Monitor([int]$n) { 'ws{0:D2}_monitor' -f $n }
function Nombre-Engine([int]$n)  { 'ws{0:D2}_engine' -f $n }
function Puerto-Ws([int]$n)      { 5000 + $n }                 # puerto Monitor <-> Engine (5001, 5002...)
function Ubicacion-Ws([int]$n)   { if ($n -le $NumWs) { $Ubicaciones[$n] } else { "Estación $n" } }

$ChuletaMonitor = 'MONITOR - 1 = Alta en Registry - 2 = Baja - 3 = Autenticar en Central - 4 = Renovar token - ENTER = ver menú'
$ChuletaEngine  = 'ENGINE - ENTER = simular fuga / resolverla - 2 = riego manual - 3 = parar riego - 4 = corromper clave AES - 5 = restaurar clave - MENU = ver menú'

function Comprobar-Pc1 {   # lo mínimo para levantar un Monitor
    $bien = $true
    if (-not (Test-Path $TrustStore)) { Fallo 'Falta certs\wm-truststore.p12 (cópialo de tu portátil: no está en GitHub)'; $bien = $false }
    if (-not $Cfg.REGISTRY_API_KEY) { Fallo 'Falta REGISTRY_API_KEY (opción k)'; $bien = $false }
    if (-not $Cfg.TRUSTSTORE_PASS)  { Fallo 'Falta TRUSTSTORE_PASS (opción k)'; $bien = $false }
    return $bien
}

function Tiene-Credencial($ws) {   # ¿hay token guardado para WS_xx en el volumen de credenciales?
    & docker run --rm --entrypoint sh -v "$($VolCred):/cred:ro" $ImgJre -c "test -s /cred/cred_$ws.txt" *> $null
    return ($LASTEXITCODE -eq 0)
}

function Levantar-Monitor([int]$n, [switch]$Auto) {
    $nom = Nombre-Monitor $n; $ws = Id-Ws $n
    $e = Estado-Cont $nom
    if ($e -in @('running', 'restarting')) { Ok "El Monitor de $ws ya estaba en marcha"; return $true }
    if ($e -ne 'none') { & docker start $nom | Out-Null; Ok "Monitor de $ws en marcha otra vez (con su token guardado se autentica solo)"; return $true }
    if (-not (Comprobar-Pc1)) { return $false }
    if (-not (Asegurar-Imagen 'monitor')) { return $false }
    Asegurar-Red
    $a = @('run', '-dit', '--name', $nom, '--network', $RedLab, '--restart', 'unless-stopped',
           '-v', ($TrustStore + ':/certs/wm-truststore.p12:ro'), '-v', ($VolCred + ':/cred'),
           '-e', 'TZ=Europe/Madrid', '-e', "ID_WS=$ws", '-e', "PUERTO_ENGINE=$(Puerto-Ws $n)",
           '-e', "UBICACION=$(Ubicacion-Ws $n)", '-e', 'CIUDAD=Alicante',
           '-e', "IP_CENTRAL=$IpAws", '-e', 'PUERTO_CENTRAL=8080', '-e', "IP_REGISTRY=$IpAws", '-e', 'PUERTO_REGISTRY=8090',
           '-e', "REGISTRY_API_KEY=$($Cfg.REGISTRY_API_KEY)", '-e', "TRUSTSTORE_PASS=$($Cfg.TRUSTSTORE_PASS)")
    if ($Auto) { $a += @('-e', 'AUTO_ALTA=1') }
    $a += $ImgMonitor
    & docker @a | Out-Null
    if ($LASTEXITCODE -ne 0) { Fallo "No se pudo levantar el Monitor de $ws"; return $false }
    Ok "Monitor de $ws levantado ($nom)"; return $true
}

function Levantar-Engine([int]$n) {
    $nom = Nombre-Engine $n; $mon = Nombre-Monitor $n; $ws = Id-Ws $n
    $e = Estado-Cont $nom
    if ($e -in @('running', 'restarting')) { Ok "El Engine de $ws ya estaba en marcha"; return $true }
    if ($e -ne 'none') { & docker start $nom | Out-Null; Ok "Engine de $ws en marcha otra vez"; return $true }
    if (-not (Esta-EnMarcha $mon)) {
        Aviso "El Monitor de $ws no está en marcha: lo levanto primero (el Engine recibe de él la clave AES)"
        if (-not (Levantar-Monitor $n)) { return $false }
    }
    if (-not (Asegurar-Imagen 'engine')) { return $false }
    # El Engine va a la misma red que su Monitor (por si el Monitor lo levantó el docker compose)
    $red = (& docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}' $mon 2>$null)
    $red = if ($red) { ("$red".Trim() -split '\s+')[0] } else { $RedLab }
    $a = @('run', '-dit', '--name', $nom, '--network', $red, '--restart', 'unless-stopped',
           '-e', 'TZ=Europe/Madrid', '-e', "IP_MONITOR=$mon", '-e', "PUERTO_MONITOR=$(Puerto-Ws $n)",
           '-e', "IP_KAFKA=$IpAws", '-e', 'PUERTO_KAFKA=9092', '-e', "IP_LOCAL=$IpLocal", $ImgEngine)
    & docker @a | Out-Null
    if ($LASTEXITCODE -ne 0) { Fallo "No se pudo levantar el Engine de $ws"; return $false }
    Ok "Engine de $ws levantado ($nom)"; return $true
}

function Esperar-Autenticacion([int]$n, [int]$max = 40) {
    $nom = Nombre-Monitor $n; $ws = Id-Ws $n
    Write-Host "-->  Esperando a que $ws se autentique en Central " -ForegroundColor Cyan -NoNewline
    for ($i = 0; $i -lt $max; $i++) {
        $log = Dk-Texto @('logs', $nom)
        if ($log -match 'con WM_Central correcta') { Write-Host ''; Ok "$ws autenticada: tiene su clave AES"; return $true }
        if ($log -match '(Alta rechazada[^\r\n]*)') { Write-Host ''; Fallo $Matches[1]; return $false }
        Write-Host '.' -NoNewline; Start-Sleep -Seconds 1
    }
    Write-Host ''; Aviso "$ws no ha confirmado la autenticación en $max s: abre la ventana de su Monitor para ver qué pasa"
    return $false
}

# Estación completa sin tocar menús: si este PC no tiene su token, se libera el id en el Registry
# (baja con la clave de administración) y el Monitor hace él mismo el alta (AUTO_ALTA) y la autenticación.
function Arrancar-Estacion([int]$n) {
    $ws = Id-Ws $n; $mon = Nombre-Monitor $n
    Titulo "Estación $ws ($(Ubicacion-Ws $n))"
    $e = Estado-Cont $mon
    if ($e -in @('running', 'restarting')) { Ok "El Monitor de $ws ya estaba en marcha" }
    elseif ($e -ne 'none') { if (-not (Levantar-Monitor $n)) { return } }
    else {
        if (-not (Comprobar-Pc1) -or -not (Asegurar-Imagen 'monitor') -or -not (Asegurar-Pem)) { return }
        if (Tiene-Credencial $ws) {
            Info "Este PC ya tiene el token de $ws: el Monitor se autentica directamente"
            if (-not (Levantar-Monitor $n)) { return }
        } else {
            Info "Este PC no tiene el token de $ws: libero el id en el Registry y el Monitor se da de alta solo"
            if (-not (Registry-BajaAdmin $ws)) { return }
            if (-not (Levantar-Monitor $n -Auto)) { return }
        }
    }
    [void](Esperar-Autenticacion $n 40)
    [void](Levantar-Engine $n)
}

function Ventana-Monitor([int]$n) { Ventana-Contenedor (Nombre-Monitor $n) "MONITOR $(Id-Ws $n)" $ChuletaMonitor }
function Ventana-Engine([int]$n)  { Ventana-Contenedor (Nombre-Engine $n)  "ENGINE $(Id-Ws $n)"  $ChuletaEngine }

function Tirar($cont, $que) {
    $e = Estado-Cont $cont
    if ($e -in @('running', 'restarting')) { & docker stop -t 3 $cont | Out-Null; Ok "$que tirado ($cont parado)" }
    elseif ($e -eq 'none') { Aviso "$que no existe en este PC" }
    else { Aviso "$que ya estaba parado" }
}

function Numeros-Estaciones {
    $nums = @(1..$NumWs)
    foreach ($c in @(& docker ps -a --format '{{.Names}}' 2>$null)) { if ($c -match '^ws(\d{2})_(monitor|engine)$') { $nums += [int]$Matches[1] } }
    return ($nums | Sort-Object -Unique)
}

function Tabla-Estaciones {
    Leer-EstadoCentral
    if ($script:EstCentral.Count -eq 0) { Aviso 'API_Central no responde: la columna de Central no es fiable' }
    Write-Host ('  {0,-7} {1,-15} {2,-15} {3}' -f 'WS', 'MONITOR', 'ENGINE', 'EN CENTRAL (AWS)') -ForegroundColor White
    foreach ($n in Numeros-Estaciones) {
        $ws = Id-Ws $n
        Write-Host ('  {0,-7} ' -f $ws) -NoNewline
        Marca-Estado (Estado-Cont (Nombre-Monitor $n)) 15; Write-Host ' ' -NoNewline
        Marca-Estado (Estado-Cont (Nombre-Engine $n)) 15; Write-Host ' ' -NoNewline
        Marca-Central $ws; Write-Host ''
    }
}

function Tirar-TodasEstaciones {
    $c = @(& docker ps -a --format '{{.Names}}' 2>$null | Where-Object { $_ -match '^ws\d{2}_(monitor|engine)$' })
    if ($c.Count -eq 0) { Aviso 'No hay estaciones en este PC'; return }
    $c | ForEach-Object { Write-Host "   $_" }
    if (-not (Confirmar "¿Borro estos contenedores? (los tokens se conservan en el volumen $VolCred)")) { return }
    & docker rm -f @c | Out-Null
    Ok 'Estaciones borradas de este PC. En el panel pasan a DESCONECTADA.'
}

# ---------------------------------------------------------------- operarios y clima (PC2)
function Nombre-Fo([int]$n) { 'wm_fo_{0:D2}' -f $n }
function Id-Fo([int]$n)     { 'FO_{0:D2}' -f $n }
$ChuletaFo = 'OPERARIO - LISTAR - WS_01#15 (riego de 15 s) - WS_01 (riego sin fin) - STOP#WS_01 - FILE#tareas.txt - AYUDA'
$ChuletaW  = 'WM_W - 1 = ver estaciones y clima - 2 = cambiar la ciudad de una WS en caliente - 3 = recargar ciudades.txt - 4 = ciudades para pruebas (frío/lluvia)'
$Tareas    = Join-Path $RepoDir 'tareas.txt'

function Levantar-Fo([int]$n) {
    $nom = Nombre-Fo $n
    $e = Estado-Cont $nom
    if ($e -in @('running', 'restarting')) { Ok "$(Id-Fo $n) ya estaba en marcha"; return $true }
    if ($e -ne 'none') { & docker start $nom | Out-Null; Ok "$(Id-Fo $n) en marcha otra vez"; return $true }
    if (-not (Asegurar-Imagen 'fo')) { return $false }
    $a = @('run', '-dit', '--name', $nom, '-e', 'TZ=Europe/Madrid', '-e', "IP_KAFKA=$IpAws", '-e', 'PUERTO_KAFKA=9092',
           '-e', "ID_FO=$(Id-Fo $n)", '-e', "IP_LOCAL=$IpLocal", '-v', ($Tareas + ':/app/tareas.txt:ro'), $ImgFo)
    & docker @a | Out-Null
    if ($LASTEXITCODE -ne 0) { Fallo "No se pudo levantar $(Id-Fo $n)"; return $false }
    Ok "$(Id-Fo $n) levantado ($nom)"; return $true
}
function Ventana-Fo([int]$n) { Ventana-Contenedor (Nombre-Fo $n) "OPERARIO $(Id-Fo $n)" $ChuletaFo }

# FO de un solo uso en una ventana nueva: lotes (tareas.txt) o un riego concreto
function Fo-UnUso([int]$n, $titulo, [string[]]$extra) {
    if (-not (Asegurar-Imagen 'fo')) { return }
    $c = "docker run --rm -it --name $(Nombre-Fo $n)_uso -e TZ=Europe/Madrid -e IP_KAFKA=$IpAws -e PUERTO_KAFKA=9092 " +
         "-e ID_FO=$(Id-Fo $n) -e IP_LOCAL=$IpLocal -v '$($Tareas -replace "'", "''"):/app/tareas.txt:ro' $ImgFo $($extra -join ' ')"
    Abrir-Ventana $titulo $c
}

function Levantar-W {
    $e = Estado-Cont 'wm_w'
    if ($e -in @('running', 'restarting')) { Ok 'WM_W ya estaba en marcha'; return $true }
    if ($e -ne 'none') { & docker start wm_w | Out-Null; Ok 'WM_W en marcha otra vez'; return $true }
    if (-not $Cfg.OPENWEATHER_API_KEY) { Fallo 'Falta la API key de OpenWeather (opción k)'; return $false }
    if (-not (Asegurar-Imagen 'w')) { return $false }
    $a = @('run', '-dit', '--name', 'wm_w', '--restart', 'unless-stopped', '-e', 'TZ=Europe/Madrid',
           '-e', "OPENWEATHER_API_KEY=$($Cfg.OPENWEATHER_API_KEY)", '-e', "API_CENTRAL_URL=$ApiCentralUrl",
           '-e', 'CIUDADES_FILE=/app/WM_W/ciudades.txt', '-v', ((Join-Path $LabDir 'ciudades.txt') + ':/app/WM_W/ciudades.txt'), $ImgW)
    & docker @a | Out-Null
    if ($LASTEXITCODE -ne 0) { Fallo 'No se pudo levantar WM_W'; return $false }
    Ok 'WM_W levantado: consulta OpenWeather cada 4 s y avisa a API_Central si hay alerta'; return $true
}

function Probar-OpenWeather {
    if (-not $Cfg.OPENWEATHER_API_KEY) { Fallo 'Falta la API key de OpenWeather (opción k)'; return }
    try {
        Invoke-WebRequest -Uri "https://api.openweathermap.org/data/2.5/weather?q=Alicante&units=metric&appid=$($Cfg.OPENWEATHER_API_KEY)" -TimeoutSec 8 -UseBasicParsing | Out-Null
        Ok 'OpenWeather acepta la API key (HTTP 200)'
    } catch {
        $c = $null; try { $c = [int]$_.Exception.Response.StatusCode } catch {}
        if ($c -eq 401) { Fallo 'OpenWeather rechaza la API key (HTTP 401): está mal o aún no está activada' }
        else { Aviso "OpenWeather no responde bien ($($_.Exception.Message))" }
    }
}

function Cambiar-KeyOpenWeather {
    Titulo 'Cambiar la API key de OpenWeather'
    Write-Host 'WM_W la lee al arrancar: para cambiarla hay que recrear su contenedor. El resto del sistema no se entera.'
    Leer-Secreto 'OPENWEATHER_API_KEY' 'Nueva API key'
    Aplicar-Config; Guardar-Config
    Probar-OpenWeather
    if ((Estado-Cont 'wm_w') -ne 'none') { & docker rm -f wm_w | Out-Null; Info 'WM_W anterior borrado' }
    if (Levantar-W) {
        Start-Sleep -Seconds 6
        cmd /c "docker logs --tail 6 wm_w 2>&1"
        Info 'Abre la ventana de WM_W y pulsa 1: si la clave falla, la ciudad sale como HTTP 401.'
    }
}

function Numeros-Fo {
    $nums = @(1, 2)
    foreach ($c in @(& docker ps -a --format '{{.Names}}' 2>$null)) { if ($c -match '^wm_fo_(\d{2})$') { $nums += [int]$Matches[1] } }
    return ($nums | Sort-Object -Unique)
}

function Tabla-Pc2 {
    Write-Host ('  {0,-10} {1}' -f 'PROCESO', 'ESTADO') -ForegroundColor White
    foreach ($n in Numeros-Fo) { Write-Host ('  {0,-10} ' -f (Id-Fo $n)) -NoNewline; Marca-Estado (Estado-Cont (Nombre-Fo $n)); Write-Host '' }
    Write-Host ('  {0,-10} ' -f 'WM_W') -NoNewline; Marca-Estado (Estado-Cont 'wm_w'); Write-Host ''
}

function Tirar-TodoPc2 {
    $c = @(& docker ps -a --format '{{.Names}}' 2>$null | Where-Object { $_ -match '^(wm_fo_\d{2}(_uso)?|wm_w)$' })
    if ($c.Count -eq 0) { Aviso 'No hay nada de este PC en marcha'; return }
    $c | ForEach-Object { Write-Host "   $_" }
    if (-not (Confirmar '¿Borro estos contenedores?')) { return }
    & docker rm -f @c | Out-Null
    Ok 'Operarios y WM_W borrados de este PC'
}
