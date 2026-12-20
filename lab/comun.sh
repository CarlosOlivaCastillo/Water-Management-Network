#!/usr/bin/env bash
# =============================================================================
# lab/comun.sh - Funciones comunes de los scripts del laboratorio (Release 2)
#
# No se ejecuta solo: lo cargan pc1_*.sh y pc2_*.sh con "source".
#
#   PC1 = estaciones  (WM_WS_M Monitor + WM_WS_E Engine)
#   PC2 = operarios   (WM_FO) + clima (WM_W)
#   La parte Cloud (Central, API_Central, Registry, Kafka, Front, BD) ya está en AWS.
#   (La guía de corrección numera los PCs al revés; da igual cuál sea cuál.)
#
# Configuración: lab/lab.env (NO se sube a GitHub). Se crea desde el menú (opción k)
# o copiando lab/lab.env.ejemplo. Si una variable ya está definida en el entorno, manda esa.
# =============================================================================

LAB_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$LAB_DIR/.." && pwd)"
CONFIG="$LAB_DIR/lab.env"

RED_LAB="wm-lab"                       # red Docker donde cada Monitor y su Engine se ven por nombre
VOL_CRED="wm-lab-cred"                 # tokens de los Monitores: sobreviven a tirar y volver a levantar
IMG_MONITOR="wm-monitor:latest"
IMG_ENGINE="wm-engine:latest"
IMG_FO="wm-fo:latest"
IMG_W="wm-w:latest"
IMG_JRE="eclipse-temurin:17-jre-alpine"   # trae keytool: sirve para mirar certificados sin instalar Java
TRUSTSTORE="$REPO_DIR/certs/wm-truststore.p12"
CERT_PEM="$REPO_DIR/certs/wm-cert.pem"
NUM_WS=6
UBICACIONES=("" "Parque Central - Norte" "Parque Central - Sur" "Jardines del Prado"
             "Av. de las Palmeras" "Plaza Mayor" "Parque Fluvial Este")
CLAVES_CONFIG="IP_AWS IP_LOCAL REGISTRY_API_KEY TRUSTSTORE_PASS OPENWEATHER_API_KEY PEM_AWS"

# ---------------------------------------------------------------- pantalla
if [ -t 1 ]; then
    ROJO=$'\e[31m'; VERDE=$'\e[32m'; AMAR=$'\e[33m'; CIAN=$'\e[36m'; GRIS=$'\e[90m'; NEG=$'\e[1m'; FIN=$'\e[0m'
else
    ROJO=""; VERDE=""; AMAR=""; CIAN=""; GRIS=""; NEG=""; FIN=""
fi
ok()      { printf '%s✔%s %s\n' "$VERDE" "$FIN" "$*"; }
aviso()   { printf '%s!%s %s\n' "$AMAR" "$FIN" "$*"; }
fallo()   { printf '%s✘%s %s\n' "$ROJO" "$FIN" "$*" >&2; }
info()    { printf '%s→%s %s\n' "$CIAN" "$FIN" "$*"; }
titulo()  { printf '\n%s== %s ==%s\n' "$NEG" "$*" "$FIN"; }
pausa()   { echo; read -rp "Pulsa ENTER para volver al menú... " _; }
confirmar() { local r; read -rp "$1 (s/N): " r; [[ "$r" =~ ^[sSyY] ]]; }
# preguntar "texto" "valor por defecto"  -> escribe la respuesta (el texto sale por stderr)
preguntar() { local r; read -rp "$1${2:+ [$2]}: " r; printf '%s' "${r:-$2}"; }

# pedir_num "texto" defecto -> número 1..99 (acepta 1, 01, WS_01, FO_02...)
pedir_num() {
    local r
    read -rp "$1 [${2:-1}]: " r
    r="${r:-${2:-1}}"; r="${r//[!0-9]/}"
    if [ -z "$r" ] || (( 10#$r < 1 || 10#$r > 99 )); then fallo "Número no válido"; return 1; fi
    echo $((10#$r))
}

enmascarar() {
    if [ -z "$1" ]; then printf '%s(sin definir)%s' "$ROJO" "$FIN"
    else printf '%s… (%d caracteres)' "${1:0:4}" "${#1}"; fi
}

# ---------------------------------------------------------------- docker
if docker info >/dev/null 2>&1; then
    DOCKER="docker"
elif command -v sudo >/dev/null 2>&1 && sudo -n docker info >/dev/null 2>&1; then
    DOCKER="sudo docker"          # el usuario no está en el grupo docker, pero tiene sudo sin contraseña
else
    DOCKER="docker"
fi
dk() { $DOCKER "$@"; }

estado_cont() {   # running | exited | created | restarting | ... | none (no existe)
    local s
    if s=$(dk inspect -f '{{.State.Status}}' "$1" 2>/dev/null) && [ -n "$s" ]; then echo "$s"; else echo "none"; fi
}

# pad "texto" ancho -> el texto relleno con espacios hasta ese ancho (cuenta caracteres, no bytes)
pad() { local s="$1" w=$2 r; r=$((w - ${#s})); ((r < 0)) && r=0; printf '%s%*s' "$s" "$r" ''; }

marca_estado() {   # marca_estado estado [ancho]
    local w=${2:-0}
    case "$1" in
        running)    printf '%s%s%s' "$VERDE" "$(pad "● en marcha" "$w")" "$FIN" ;;
        restarting) printf '%s%s%s' "$AMAR" "$(pad "↻ reiniciando" "$w")" "$FIN" ;;
        none)       printf '%s%s%s' "$GRIS" "$(pad "–" "$w")" "$FIN" ;;
        *)          printf '%s%s%s' "$AMAR" "$(pad "○ parado" "$w")" "$FIN" ;;
    esac
}

asegurar_red() { dk network inspect "$RED_LAB" >/dev/null 2>&1 || dk network create "$RED_LAB" >/dev/null; }

# construir monitor|engine|fo|w
construir() {
    local img df
    case "$1" in
        monitor) img=$IMG_MONITOR; df=WM_WS/Dockerfile.monitor ;;
        engine)  img=$IMG_ENGINE;  df=WM_WS/Dockerfile.engine ;;
        fo)      img=$IMG_FO;      df=WM_FO/Dockerfile ;;
        w)       img=$IMG_W;       df=WM_W/Dockerfile ;;
    esac
    info "Construyendo $img (la primera vez tarda unos minutos)..."
    if dk build -t "$img" -f "$REPO_DIR/$df" "$REPO_DIR"; then ok "Imagen $img lista"
    else fallo "No se pudo construir $img"; return 1; fi
}
asegurar_imagen() {
    local img
    case "$1" in monitor) img=$IMG_MONITOR ;; engine) img=$IMG_ENGINE ;; fo) img=$IMG_FO ;; w) img=$IMG_W ;; esac
    dk image inspect "$img" >/dev/null 2>&1 || construir "$1"
}

# ---------------------------------------------------------------- configuración
detectar_ip_local() {
    local ip=""
    command -v ip >/dev/null 2>&1 && \
        ip=$(ip -4 route get 1.1.1.1 2>/dev/null | awk '{for(i=1;i<=NF;i++) if($i=="src"){print $(i+1); exit}}')
    [ -z "$ip" ] && ip=$(hostname -I 2>/dev/null | awk '{print $1}')
    printf '%s' "$ip"
}

cargar_config() {
    local linea k v
    if [ -f "$CONFIG" ]; then
        while IFS= read -r linea || [ -n "$linea" ]; do
            linea="${linea%$'\r'}"
            [[ "$linea" =~ ^[[:space:]]*# || "$linea" != *=* ]] && continue
            k="${linea%%=*}"; k="${k//[[:space:]]/}"; v="${linea#*=}"
            [[ " $CLAVES_CONFIG " == *" $k "* ]] || continue
            v="${v#\"}"; v="${v%\"}"
            [ -z "${!k:-}" ] && printf -v "$k" '%s' "$v"
        done < "$CONFIG"
    fi
    IP_AWS="${IP_AWS:-3.232.238.221}"
    [ -z "${IP_LOCAL:-}" ] && IP_LOCAL="$(detectar_ip_local)"
    aplicar_config
}

aplicar_config() {
    export IP_AWS IP_LOCAL REGISTRY_API_KEY TRUSTSTORE_PASS OPENWEATHER_API_KEY PEM_AWS
    IP_CENTRAL="$IP_AWS"; IP_REGISTRY="$IP_AWS"; IP_KAFKA="$IP_AWS"
    PUERTO_CENTRAL=8080; PUERTO_REGISTRY=8090; PUERTO_KAFKA=9092
    API_CENTRAL_URL="http://$IP_AWS:8081"
    URL_API="http://$IP_AWS:8081/api"
    URL_REG="https://$IP_AWS:8090/registry/ws"
    URL_PANEL="http://$IP_AWS:3000"
}

guardar_config() {
    local k
    ( umask 077
      { echo "# Configuración del laboratorio. NO se sube a GitHub (.gitignore). Se edita desde el menú (opción k)."
        for k in $CLAVES_CONFIG; do
            if [ -n "${!k:-}" ]; then printf '%s=%s\n' "$k" "${!k}"; fi
        done
      } > "$CONFIG" )
    ok "Guardado en lab/lab.env (solo en este PC)"
}

leer_secreto() {   # leer_secreto VARIABLE "texto"
    local var="$1" r
    read -rp "$2 [ahora: $(enmascarar "${!var:-}")]: " r
    if [ -n "$r" ]; then printf -v "$var" '%s' "$r"; fi
}

# configurar pc1|pc2
configurar() {
    titulo "Configuración (se guarda en lab/lab.env, que no se sube a GitHub)"
    echo "ENTER deja el valor actual. Las claves están en AWS_LABORATORIO.md (fuera del repo)."
    IP_AWS=$(preguntar "IP de AWS" "$IP_AWS")
    IP_LOCAL=$(preguntar "IP de este PC (sale en la auditoría)" "$IP_LOCAL")
    if [ "$1" = pc1 ]; then
        leer_secreto REGISTRY_API_KEY "Clave de alta del Registry (REGISTRY_API_KEY)"
        leer_secreto TRUSTSTORE_PASS "Contraseña del truststore (TRUSTSTORE_PASS)"
    else
        leer_secreto OPENWEATHER_API_KEY "API key de OpenWeather"
        leer_secreto REGISTRY_API_KEY "Clave de alta del Registry (opcional: solo para las pruebas del Registry)"
    fi
    PEM_AWS=$(preguntar "Ruta de labsuser.pem (opcional: menú Nube por SSH)" "${PEM_AWS:-}")
    aplicar_config
    guardar_config
}

# ---------------------------------------------------------------- ventanas
# abrir_ventana "título" "comandos de bash"  -> abre una ventana de terminal nueva con eso
abrir_ventana() {
    local titulo="$1" cmd="$2" f t
    f="$(mktemp "${TMPDIR:-/tmp}/wm-lab-XXXXXX")"
    {
        echo '#!/usr/bin/env bash'
        printf 'printf "\\033]0;%%s\\007" %q\n' "$titulo"
        printf 'echo %q\n' "=== $titulo ==="
        printf '%s\n' "$cmd"
        echo 'echo; read -rp "Pulsa ENTER para cerrar esta ventana... " _'
        printf 'rm -f %q\n' "$f"
    } > "$f"
    chmod +x "$f"
    if [ -n "${DISPLAY:-}${WAYLAND_DISPLAY:-}" ]; then
        for t in ${TERMINAL:-} ptyxis gnome-terminal kgx konsole xfce4-terminal mate-terminal tilix \
                 terminator kitty alacritty wezterm x-terminal-emulator xterm; do
            command -v "$t" >/dev/null 2>&1 || continue
            case "$t" in
                ptyxis)         setsid ptyxis --new-window -- bash "$f" ;;
                gnome-terminal) setsid gnome-terminal --title="$titulo" -- bash "$f" ;;
                kgx)            setsid kgx --title="$titulo" -- bash "$f" ;;
                konsole)        setsid konsole -p tabtitle="$titulo" -e bash "$f" ;;
                xfce4-terminal|mate-terminal) setsid "$t" --title="$titulo" -x bash "$f" ;;
                tilix)          setsid tilix -t "$titulo" -e "bash $f" ;;
                terminator)     setsid terminator -T "$titulo" -x bash "$f" ;;
                kitty)          setsid kitty --title "$titulo" bash "$f" ;;
                alacritty)      setsid alacritty --title "$titulo" -e bash "$f" ;;
                wezterm)        setsid wezterm start -- bash "$f" ;;
                *)              setsid "$t" -e bash "$f" ;;
            esac >/dev/null 2>&1 &
            disown 2>/dev/null
            ok "Abierta la ventana «$titulo»"
            return 0
        done
    fi
    aviso "No encuentro un terminal gráfico. Ábrelo tú en otra terminal con:   bash $f"
    if confirmar "¿Lo abro aquí mismo? (al cerrarlo vuelves al menú)"; then bash "$f"; fi
}

# ventana_contenedor contenedor "título" "chuleta de su menú"
ventana_contenedor() {
    local nom="$1" tit="$2" chuleta="$3"
    case "$(estado_cont "$nom")" in
        running|restarting) ;;
        *) fallo "$nom no está en marcha: levántalo primero"; return 1 ;;
    esac
    abrir_ventana "$tit" "echo $(printf %q "$chuleta")
echo 'Para salir SIN pararlo: cierra la ventana, o Ctrl+P y luego Ctrl+Q. NO pulses Ctrl+C (lo para).'
echo '----------------------------------------------------------------------------------'
$DOCKER logs --tail 25 $nom
$DOCKER attach --sig-proxy=false $nom"
}

abrir_panel() {
    info "Panel: $URL_PANEL"
    if command -v xdg-open >/dev/null 2>&1; then xdg-open "$URL_PANEL" >/dev/null 2>&1 &
    else aviso "Ábrelo en el navegador: $URL_PANEL"; fi
}

# ---------------------------------------------------------------- API_Central (HTTP :8081)
api_get() { curl -s -m "${2:-5}" "$URL_API/$1"; echo; }   # el echo: la respuesta no acaba en salto de línea

declare -A EST_CENTRAL=()
# Rellena EST_CENTRAL[WS_01]="ESTADO clave token errorCifrado" con lo que dice Central
leer_estado_central() {
    local id est cl tk er
    EST_CENTRAL=()
    while read -r id est cl tk er; do
        [ -n "$id" ] && EST_CENTRAL[$id]="$est $cl $tk $er"
    done < <(api_get estaciones 2 | tr '{' '\n' | sed -n \
        's/.*"idWS":"\([^"]*\)".*"estado":"\([^"]*\)".*"tieneClave":\([a-z]*\).*"tieneToken":\([a-z]*\).*"errorCifrado":\([a-z]*\).*/\1 \2 \3 \4 \5/p')
}

marca_central() {   # marca_central WS_01
    local d="${EST_CENTRAL[$1]:-}" est cl tk er color
    if [ -z "$d" ]; then printf '%sno registrada%s' "$GRIS" "$FIN"; return; fi
    read -r est cl tk er <<<"$d"
    case "$est" in
        DISPONIBLE) color=$VERDE ;; REGANDO) color=$CIAN ;; DESCONECTADA) color=$GRIS ;; *) color=$ROJO ;;
    esac
    printf '%s%-17s%s token %s  clave AES %s' "$color" "$est" "$FIN" \
        "$([ "$tk" = true ] && echo "✔" || echo "✘")" "$([ "$cl" = true ] && echo "✔" || echo "✘")"
    [ "$er" = true ] && printf '  %s⚠ mensajes ininteligibles%s' "$ROJO" "$FIN"
}

ver_estaciones_central() {
    titulo "Estaciones según Central (GET $URL_API/estaciones)"
    local json
    json=$(api_get estaciones 5) || { fallo "API_Central no responde ($URL_API)"; return 1; }
    [ -z "$json" ] && { fallo "API_Central no responde ($URL_API)"; return 1; }
    printf '%s\n' "$json" | tr '{' '\n' | sed -n \
        's/.*"idWS":"\([^"]*\)".*"estado":"\([^"]*\)".*"ubicacion":"\([^"]*\)".*"operador":"\([^"]*\)".*"ciudad":"\([^"]*\)".*"tieneClave":\([a-z]*\).*"tieneToken":\([a-z]*\).*/\1|\2|\3|\5|\4|\7|\6/p' | \
        awk -F'|' 'BEGIN{printf "  %-10s %-18s %-24s %-10s %-9s %-6s %s\n","WS","ESTADO","UBICACIÓN","CIUDAD","OPERARIO","TOKEN","CLAVE AES"}
                   {printf "  %-10s %-18s %-24s %-10s %-9s %-6s %s\n",$1,$2,$3,$4,$5,($6=="true"?"sí":"no"),($7=="true"?"sí":"no")}'
}

ver_auditoria() {
    local n="${1:-15}"
    titulo "Últimas $n entradas de la auditoría (GET $URL_API/auditoria?limit=$n)"
    api_get "auditoria?limit=$n" 5 | sed 's/},{/}\n{/g' | sed -n \
        's/.*"timestamp":"\([^"]*\)","origen_ip":"\([^"]*\)","accion":"\([^"]*\)","detalle":"\(.*\)","actor":"\([^"]*\)","resultado":"\([^"]*\)".*/\1|\5|\2|\3|\6|\4/p' | \
        awk -F'|' '{printf "  %s  %-9s %-15s %-18s %-8s %s\n",$1,$2,$3,$4,$5,$6}'
}

ver_clima() {
    titulo "Clima y alertas por estación (GET $URL_API/clima)"
    api_get clima 5 | tr '{' '\n' | sed -n \
        's/.*"idWS":"\([^"]*\)","estado":"\([^"]*\)","ciudad":"\([^"]*\)","alerta_clima":\([a-z]*\).*/  \1  \2  \3  alerta de clima: \4/p'
    echo "  Estado de WM_W según Central: $(api_get clima/estado 5)"
}

# ---------------------------------------------------------------- comprobaciones
puerto_abierto() { timeout 4 bash -c "exec 3<>/dev/tcp/$1/$2" 2>/dev/null; }

asegurar_pem() {
    [ -f "$CERT_PEM" ] && return 0
    if [ -f "$TRUSTSTORE" ] && [ -n "${TRUSTSTORE_PASS:-}" ]; then
        if dk run --rm -v "$TRUSTSTORE:/t.p12:ro" "$IMG_JRE" keytool -exportcert -rfc -alias wm \
               -keystore /t.p12 -storepass "$TRUSTSTORE_PASS" > "$CERT_PEM.tmp" 2>/dev/null \
           && grep -q "BEGIN CERTIFICATE" "$CERT_PEM.tmp"; then
            mv "$CERT_PEM.tmp" "$CERT_PEM"; ok "He sacado certs/wm-cert.pem del truststore"; return 0
        fi
        rm -f "$CERT_PEM.tmp"
    fi
    fallo "Falta certs/wm-cert.pem: cópialo a la carpeta certs/ junto con el truststore"
    return 1
}

comprobar_comun() {
    if dk info >/dev/null 2>&1; then ok "Docker responde ($DOCKER, versión $(dk version --format '{{.Server.Version}}' 2>/dev/null))"
    else fallo "Docker no responde: ¿está arrancado? ¿tu usuario está en el grupo docker? (prueba: sudo docker info)"; fi
    command -v curl >/dev/null 2>&1 && ok "curl instalado" || fallo "Falta curl (sudo apt install curl)"
    [ -n "$IP_LOCAL" ] && ok "IP de este PC: $IP_LOCAL" || aviso "No sé la IP de este PC (configúrala con k)"
    info "Conexión con AWS ($IP_AWS):"
    local c
    c=$(curl -s -m 5 -o /dev/null -w '%{http_code}' "$URL_API/estaciones")
    [ "$c" = 200 ] && ok "  API_Central :8081 responde (HTTP 200)" || fallo "  API_Central :8081 no responde (HTTP $c)"
    puerto_abierto "$IP_AWS" 8080 && ok "  Central :8080 (socket TLS) acepta conexiones" || fallo "  Central :8080 no acepta conexiones"
    puerto_abierto "$IP_AWS" 9092 && ok "  Kafka :9092 acepta conexiones" || fallo "  Kafka :9092 no acepta conexiones"
    if asegurar_pem; then
        c=$(curl -s -m 5 --cacert "$CERT_PEM" -o /dev/null -w '%{http_code}' "$URL_REG/WS_01")
        case "$c" in
            200|404) ok "  Registry :8090 responde por HTTPS y su certificado es el nuestro (HTTP $c)" ;;
            *)       fallo "  Registry :8090: HTTPS no verificado o no responde (HTTP $c)" ;;
        esac
    fi
    [ -n "${REGISTRY_API_KEY:-}" ] && comprobar_clave_registry
}

# Un POST con la clave y el cuerpo vacío: si la clave vale, el Registry responde 400 (faltan datos)
# antes de crear nada; si no vale, 401. Así se comprueba sin dar de alta nada.
comprobar_clave_registry() {
    [ -f "$CERT_PEM" ] || return 0
    local c
    c=$(curl -s -m 5 --cacert "$CERT_PEM" -o /dev/null -w '%{http_code}' -X POST "$URL_REG" \
        -H "X-Api-Key: $REGISTRY_API_KEY" -H 'Content-Type: application/json' --data '{}')
    case "$c" in
        400) ok "  REGISTRY_API_KEY es la buena (el Registry la acepta)" ;;
        401) fallo "  REGISTRY_API_KEY NO coincide con la del Registry (401)" ;;
        *)   aviso "  No he podido comprobar REGISTRY_API_KEY (HTTP $c)" ;;
    esac
}

# ---------------------------------------------------------------- Registry (HTTPS :8090)
# peticion "qué se prueba" "código esperado" [--sin-ca] -- argumentos de curl...
peticion() {
    local desc="$1" esperado="$2" ca=(--cacert "$CERT_PEM") mostrar salida codigo cuerpo
    shift 2
    if [ "${1:-}" = "--sin-ca" ]; then ca=(); shift; fi
    [ "${1:-}" = "--" ] && shift
    printf '\n%s▶ %s%s\n' "$NEG" "$desc" "$FIN"
    mostrar="curl${ca[*]:+ --cacert certs/wm-cert.pem}"
    local a
    for a in "$@"; do   # entre comillas lo que lo necesite, para poder copiarlo tal cual
        if [[ "$a" =~ [^A-Za-z0-9_./:=@?-] ]]; then mostrar+=" '${a//\'/\'\\\'\'}'"; else mostrar+=" $a"; fi
    done
    [ -n "${REGISTRY_API_KEY:-}" ] && mostrar="${mostrar//"$REGISTRY_API_KEY"/<REGISTRY_API_KEY>}"
    printf '  %s$ %s%s\n' "$GRIS" "$mostrar" "$FIN"
    salida="$(curl -sS -m 10 "${ca[@]}" -w $'\n%{http_code}' "$@" 2>&1)"
    codigo="${salida##*$'\n'}"
    cuerpo="${salida%$'\n'*}"; [ "$cuerpo" = "$salida" ] && cuerpo=""
    [ "$codigo" = 000 ] && cuerpo="${cuerpo%%$'\n'*}"   # sin respuesta HTTP: basta la primera línea del error de curl
    printf '  ← HTTP %s  %s\n' "$codigo" "$cuerpo"
    if [ "$codigo" = "$esperado" ]; then ok "Lo esperado ($esperado)"; else aviso "Se esperaba $esperado"; fi
    ULTIMO_CUERPO="$cuerpo"
}

necesita_clave_registry() {
    [ -n "${REGISTRY_API_KEY:-}" ] && return 0
    fallo "Falta REGISTRY_API_KEY: configúrala con la opción k del menú"; return 1
}

registry_baja_admin() {   # registry_baja_admin WS_03  -> 0 si ya no existe
    local c
    c=$(curl -s -m 10 --cacert "$CERT_PEM" -o /dev/null -w '%{http_code}' "$URL_REG/$1")
    [ "$c" = 404 ] && return 0
    c=$(curl -s -m 10 --cacert "$CERT_PEM" -o /dev/null -w '%{http_code}' -X DELETE "$URL_REG/$1" -H "X-Api-Key: $REGISTRY_API_KEY")
    case "$c" in
        204) ok "$1 dado de baja en el Registry (con la clave de administración)"; return 0 ;;
        409) fallo "$1 está regando: para antes el riego"; return 1 ;;
        *)   fallo "No se pudo dar de baja $1 (HTTP $c)"; return 1 ;;
    esac
}

registry_demo() {
    necesita_clave_registry || return 1
    asegurar_pem || return 1
    local id="WS_PRUEBA" t1 t2
    titulo "Demo completa de la API REST del Registry con la estación $id"
    echo "Es lo mismo que harías con Postman: cada paso enseña la petición y la respuesta."
    registry_baja_admin "$id" >/dev/null 2>&1
    peticion "1. Alta con la clave de alta → 201 y el token (solo se ve esta vez)" 201 -- \
        -X POST "$URL_REG" -H "X-Api-Key: $REGISTRY_API_KEY" -H 'Content-Type: application/json' \
        --data "{\"idWS\":\"$id\",\"ubicacion\":\"Banco de pruebas\",\"ciudad\":\"Alicante\"}"
    t1=$(sed -n 's/.*"token":"\([^"]*\)".*/\1/p' <<<"$ULTIMO_CUERPO")
    [ -z "$t1" ] && { fallo "No llegó el token: paro la demo"; return 1; }
    peticion "2. Consulta pública → 200, sin token ni hash" 200 -- "$URL_REG/$id"
    peticion "3. Modificar su ciudad con SU token (Bearer) → 200" 200 -- \
        -X PUT "$URL_REG/$id" -H "Authorization: Bearer $t1" -H 'Content-Type: application/json' --data '{"ciudad":"Madrid"}'
    peticion "4. Usar el token de $id para modificar WS_01 → 403 (no es suyo)" 403 -- \
        -X PUT "$URL_REG/WS_01" -H "Authorization: Bearer $t1" -H 'Content-Type: application/json' --data '{"ciudad":"Madrid"}'
    peticion "5. Renovar el token → 200 y un token nuevo" 200 -- \
        -X POST "$URL_REG/$id/token" -H "Authorization: Bearer $t1"
    t2=$(sed -n 's/.*"token":"\([^"]*\)".*/\1/p' <<<"$ULTIMO_CUERPO")
    peticion "6. El token viejo ya no vale → 403" 403 -- \
        -X PUT "$URL_REG/$id" -H "Authorization: Bearer $t1" -H 'Content-Type: application/json' --data '{"ciudad":"Valencia"}'
    peticion "7. Baja con el token nuevo → 204" 204 -- -X DELETE "$URL_REG/$id" -H "Authorization: Bearer ${t2:-$t1}"
    peticion "8. Ya no existe → 404" 404 -- "$URL_REG/$id"
    registry_baja_admin "$id" >/dev/null 2>&1
    echo; info "Todo esto ha quedado en la auditoría (opción a): ALTA_WS, MODIFICAR_WS, AUTH_FAIL, BAJA_WS..."
}

ver_certificado() {
    titulo "Certificado que presenta el servidor ($IP_AWS:8090)"
    if command -v openssl >/dev/null 2>&1; then
        echo | openssl s_client -connect "$IP_AWS:8090" 2>/dev/null | grep -m1 -E "Cipher is|Protocol"
        echo | openssl s_client -connect "$IP_AWS:8090" 2>/dev/null \
            | openssl x509 -noout -subject -issuer -dates -ext subjectAltName -fingerprint -sha256
    else
        dk run --rm "$IMG_JRE" keytool -printcert -sslserver "$IP_AWS:8090"
    fi
    echo; info "Emisor = sujeto: es autofirmado. Por eso los clientes llevan el truststore con este mismo certificado."
}

ver_truststore() {
    titulo "Qué hay dentro de certs/wm-truststore.p12"
    [ -f "$TRUSTSTORE" ] || { fallo "No está certs/wm-truststore.p12"; return 1; }
    [ -n "${TRUSTSTORE_PASS:-}" ] || { fallo "Falta TRUSTSTORE_PASS (opción k)"; return 1; }
    dk run --rm -v "$TRUSTSTORE:/t.p12:ro" "$IMG_JRE" keytool -list -v -keystore /t.p12 -storepass "$TRUSTSTORE_PASS" \
        | grep -E "Alias|Entry type|Owner|Issuer|Valid|SHA256:|DNSName|IPAddress" | head -14
    echo; info "Solo hay un certificado de confianza (trustedCertEntry): NO lleva la clave privada."
}

menu_registry() {
    local op
    while true; do
        titulo "REGISTRY · API REST por HTTPS en AWS ($URL_REG)"
        cat <<EOF
  1) Consultar una estación (GET: es pública, nunca devuelve el token)
  2) Demo completa de la API con una estación de prueba (alta → modificar → renovar → baja)
  3) Dar de baja una estación con la clave de administración
     (para que su Monitor pueda hacer el alta en vivo sin el 409)
  -- Ataques simulados (lo que harías con Postman) --
  4) Alta SIN clave de alta                                  → 401
  5) Alta con una clave de alta FALSA                         → 401
  6) Alta duplicada de WS_01                                  → 409
  7) Alta con datos maliciosos ('#' en el id, inyección SQL)  → 400
  8) Modificar WS_01 sin token                                → 401
  9) Modificar WS_01 con un token inventado                   → 403
  h) Hablarle por HTTP en vez de HTTPS                        → no contesta
  s) Conectar sin fiarse de nuestro certificado               → curl lo rechaza (autofirmado)
  -- Certificados --
  c) Ver el certificado que presenta el servidor
  t) Ver qué hay dentro de nuestro truststore
  a) Últimas entradas de la auditoría
  0) Volver
EOF
        read -rp "Opción: " op
        case "$op" in
            1) asegurar_pem && { local n; n=$(pedir_num "¿Qué estación? (1 = WS_01)" 1) && \
                   peticion "Consulta pública de WS_$(printf %02d "$n")" 200 -- "$URL_REG/WS_$(printf %02d "$n")"; } ;;
            2) registry_demo ;;
            3) necesita_clave_registry && asegurar_pem && { local n; n=$(pedir_num "¿Qué estación dar de baja? (1 = WS_01)" 1) && \
                   registry_baja_admin "WS_$(printf %02d "$n")" && \
                   info "Ahora, en la ventana de su Monitor: 1 (Alta) y 3 (Autenticar)."; } ;;
            4) asegurar_pem && peticion "Alta sin cabecera X-Api-Key" 401 -- -X POST "$URL_REG" \
                   -H 'Content-Type: application/json' --data '{"idWS":"WS_99","ubicacion":"Intruso","ciudad":"Alicante"}' ;;
            5) asegurar_pem && peticion "Alta con una X-Api-Key inventada" 401 -- -X POST "$URL_REG" \
                   -H 'X-Api-Key: soy-un-intruso' -H 'Content-Type: application/json' \
                   --data '{"idWS":"WS_99","ubicacion":"Intruso","ciudad":"Alicante"}' ;;
            6) necesita_clave_registry && asegurar_pem && peticion "Alta de WS_01, que ya existe" 409 -- -X POST "$URL_REG" \
                   -H "X-Api-Key: $REGISTRY_API_KEY" -H 'Content-Type: application/json' \
                   --data '{"idWS":"WS_01","ubicacion":"Repetida","ciudad":"Alicante"}' ;;
            7) necesita_clave_registry && asegurar_pem && {
                   peticion "Id con '#', que rompería el protocolo de sockets" 400 -- -X POST "$URL_REG" \
                       -H "X-Api-Key: $REGISTRY_API_KEY" -H 'Content-Type: application/json' \
                       --data '{"idWS":"WS#99","ubicacion":"x","ciudad":"Alicante"}'
                   peticion "Intento de inyección SQL en el id" 400 -- -X POST "$URL_REG" \
                       -H "X-Api-Key: $REGISTRY_API_KEY" -H 'Content-Type: application/json' \
                       --data "{\"idWS\":\"WS_99' OR '1'='1\",\"ubicacion\":\"x\",\"ciudad\":\"Alicante\"}"
                   peticion "Ciudad vacía" 400 -- -X POST "$URL_REG" \
                       -H "X-Api-Key: $REGISTRY_API_KEY" -H 'Content-Type: application/json' \
                       --data '{"idWS":"WS_99","ubicacion":"x","ciudad":""}'
                   info "Además, el SQL va con PreparedStatement: aunque pasara la validación, no se ejecutaría."; } ;;
            8) asegurar_pem && peticion "Modificar WS_01 sin Authorization" 401 -- -X PUT "$URL_REG/WS_01" \
                   -H 'Content-Type: application/json' --data '{"ciudad":"Madrid"}' ;;
            9) asegurar_pem && peticion "Modificar WS_01 con un token inventado" 403 -- -X PUT "$URL_REG/WS_01" \
                   -H 'Authorization: Bearer token-inventado-1234' -H 'Content-Type: application/json' --data '{"ciudad":"Madrid"}' ;;
            h|H) peticion "Petición por HTTP (sin TLS) al puerto del Registry" 000 --sin-ca -- "http://$IP_AWS:8090/registry/ws/WS_01"
                 info "El Registry solo habla TLS: una petición en claro no recibe respuesta." ;;
            s|S) peticion "HTTPS sin decirle a curl que confíe en nuestro certificado" 000 --sin-ca -- "$URL_REG/WS_01"
                 info "Por eso los Monitores llevan el truststore: sin él, no se fían del servidor (y así se evita un Man-in-the-Middle)." ;;
            c|C) ver_certificado ;;
            t|T) ver_truststore ;;
            a|A) ver_auditoria 15 ;;
            0|"") return ;;
            *) fallo "Opción no válida" ;;
        esac
        pausa
    done
}

# ---------------------------------------------------------------- nube (AWS por SSH)
SERVICIOS_NUBE="central registry front broker"

preparar_pem() {
    if [ -z "${PEM_AWS:-}" ] || [ ! -f "$PEM_AWS" ]; then
        fallo "Para esto hace falta labsuser.pem: configura su ruta con la opción k"; return 1
    fi
    chmod 600 "$PEM_AWS" 2>/dev/null   # ssh rechaza una clave que puedan leer otros
    return 0
}
ssh_aws() { ssh -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new -i "$PEM_AWS" "ubuntu@$IP_AWS" "$@"; }
COMPOSE_NUBE="cd Water-Management-Network && sudo docker compose -f docker-compose.cloud.yml"

pedir_servicio() {
    local s
    read -rp "¿Qué servicio? (central / registry / front / broker): " s
    s="${s,,}"
    [[ " $SERVICIOS_NUBE " == *" $s "* ]] || { fallo "Servicio no válido"; return 1; }
    echo "$s"
}

menu_nube() {
    preparar_pem || { pausa; return; }
    local op s t
    while true; do
        titulo "NUBE · AWS por SSH (ubuntu@$IP_AWS)"
        cat <<EOF
  1) Ver qué contenedores hay en marcha en AWS
  2) Abrir la consola de Central (8 = revocar la clave de una WS · 9 = parar/arrancar API_Central)
  3) Tirar un servicio de la nube (registry, front, central, broker)
  4) Volver a levantar un servicio de la nube
  5) Ver los logs de un servicio en directo (ventana nueva)
  6) Ver la auditoría en directo (audit.log, ventana nueva)
  7) Ver los mensajes de Kafka tal como viajan (ventana nueva)
  0) Volver
EOF
        read -rp "Opción: " op
        case "$op" in
            1) ssh_aws "$COMPOSE_NUBE ps --format 'table {{.Name}}\t{{.Status}}\t{{.Ports}}'" ;;
            2) abrir_ventana "CENTRAL (AWS)" "echo '8 = revocar clave · 9 = API_Central on/off · Para salir: Ctrl+P y Ctrl+Q (o cierra la ventana)'
ssh -t -o ConnectTimeout=10 -i $(printf %q "$PEM_AWS") ubuntu@$IP_AWS 'sudo docker attach --sig-proxy=false wm_central'" ;;
            3) s=$(pedir_servicio) && {
                   case "$s" in
                       registry) info "Sin Registry no hay altas nuevas, pero las WS ya autenticadas siguen regando." ;;
                       front)    info "Sin Front no se ve el panel, pero el sistema sigue funcionando." ;;
                       central)  aviso "Sin Central no se atiende a nadie: las WS lo detectan y se reconectan cuando vuelve." ;;
                       broker)   aviso "Sin Kafka no viajan ni órdenes ni telemetría." ;;
                   esac
                   confirmar "¿Tiro $s en AWS?" && ssh_aws "$COMPOSE_NUBE stop $s" && ok "$s parado. Vuelve a levantarlo con la opción 4."; } ;;
            4) s=$(pedir_servicio) && ssh_aws "$COMPOSE_NUBE start $s" && ok "$s levantado" ;;
            5) s=$(pedir_servicio) && abrir_ventana "LOGS $s (AWS)" \
                   "ssh -t -o ConnectTimeout=10 -i $(printf %q "$PEM_AWS") ubuntu@$IP_AWS '$COMPOSE_NUBE logs -f --tail 30 $s'" ;;
            6) abrir_ventana "AUDITORÍA EN DIRECTO (AWS)" \
                   "ssh -t -o ConnectTimeout=10 -i $(printf %q "$PEM_AWS") ubuntu@$IP_AWS 'sudo docker exec wm_central tail -n 20 -f /datos/audit.log'" ;;
            7) echo "  1) ordenes-riego (Central → Engine, cifrado)   2) telemetria-estaciones (Engine → Central, cifrado)"
               echo "  3) peticiones_riego (FO → Central, en claro)"
               read -rp "¿Qué topic? " t
               case "$t" in 1) t=ordenes-riego ;; 2) t=telemetria-estaciones ;; 3) t=peticiones_riego ;; *) t="" ;; esac
               [ -n "$t" ] && abrir_ventana "KAFKA $t (AWS)" \
                   "echo 'Pide un riego para ver pasar mensajes. Los de las estaciones salen como ENC#... (cifrados).'
ssh -t -o ConnectTimeout=10 -i $(printf %q "$PEM_AWS") ubuntu@$IP_AWS 'sudo docker exec broker kafka-console-consumer.sh --bootstrap-server broker:29092 --topic $t --property print.key=true'" ;;
            0|"") return ;;
            *) fallo "Opción no válida" ;;
        esac
        pausa
    done
}

# ---------------------------------------------------------------- estaciones (PC1)
id_ws()          { printf 'WS_%02d' "$1"; }
nombre_monitor() { printf 'ws%02d_monitor' "$1"; }
nombre_engine()  { printf 'ws%02d_engine' "$1"; }
puerto_ws()      { echo $((5000 + $1)); }       # puerto Monitor <-> Engine (5001, 5002...)
ubicacion_ws()   { if [ "$1" -le "$NUM_WS" ]; then echo "${UBICACIONES[$1]}"; else echo "Estación $1"; fi; }

CHULETA_MONITOR="MONITOR · 1 = Alta en Registry · 2 = Baja · 3 = Autenticar en Central · 4 = Renovar token · ENTER = ver menú"
CHULETA_ENGINE="ENGINE · ENTER = simular fuga / resolverla · 2 = riego manual · 3 = parar riego · 4 = corromper clave AES · 5 = restaurar clave · MENU = ver menú"

comprobar_pc1() {   # lo mínimo para levantar un Monitor
    local bien=0
    [ -f "$TRUSTSTORE" ] || { fallo "Falta certs/wm-truststore.p12 (cópialo de tu portátil: no está en GitHub)"; bien=1; }
    [ -n "${REGISTRY_API_KEY:-}" ] || { fallo "Falta REGISTRY_API_KEY (opción k)"; bien=1; }
    [ -n "${TRUSTSTORE_PASS:-}" ] || { fallo "Falta TRUSTSTORE_PASS (opción k)"; bien=1; }
    return $bien
}

tiene_credencial() {   # ¿hay token guardado para WS_xx en el volumen de credenciales?
    dk run --rm --entrypoint sh -v "$VOL_CRED:/cred:ro" "$IMG_JRE" -c "test -s /cred/cred_$1.txt" >/dev/null 2>&1
}

# levantar_monitor n [auto]   auto = el Monitor se da de alta y se autentica solo (AUTO_ALTA)
levantar_monitor() {
    local n=$1 modo=${2:-manual} nom ws extra=()
    nom=$(nombre_monitor "$n"); ws=$(id_ws "$n")
    case "$(estado_cont "$nom")" in
        running|restarting) ok "El Monitor de $ws ya estaba en marcha"; return 0 ;;
        none) ;;
        *) dk start "$nom" >/dev/null && ok "Monitor de $ws en marcha otra vez (con su token guardado se autentica solo)"; return ;;
    esac
    comprobar_pc1 || return 1
    asegurar_imagen monitor || return 1
    asegurar_red
    [ "$modo" = auto ] && extra=(-e AUTO_ALTA=1)
    dk run -dit --name "$nom" --network "$RED_LAB" --restart unless-stopped \
        -v "$TRUSTSTORE:/certs/wm-truststore.p12:ro" -v "$VOL_CRED:/cred" \
        -e TZ=Europe/Madrid -e "ID_WS=$ws" -e "PUERTO_ENGINE=$(puerto_ws "$n")" \
        -e "UBICACION=$(ubicacion_ws "$n")" -e CIUDAD=Alicante \
        -e "IP_CENTRAL=$IP_CENTRAL" -e "PUERTO_CENTRAL=$PUERTO_CENTRAL" \
        -e "IP_REGISTRY=$IP_REGISTRY" -e "PUERTO_REGISTRY=$PUERTO_REGISTRY" \
        -e "REGISTRY_API_KEY=$REGISTRY_API_KEY" -e "TRUSTSTORE_PASS=$TRUSTSTORE_PASS" "${extra[@]}" \
        "$IMG_MONITOR" >/dev/null || { fallo "No se pudo levantar el Monitor de $ws"; return 1; }
    ok "Monitor de $ws levantado ($nom)"
}

levantar_engine() {
    local n=$1 nom mon ws red
    nom=$(nombre_engine "$n"); mon=$(nombre_monitor "$n"); ws=$(id_ws "$n")
    case "$(estado_cont "$nom")" in
        running|restarting) ok "El Engine de $ws ya estaba en marcha"; return 0 ;;
        none) ;;
        *) dk start "$nom" >/dev/null && ok "Engine de $ws en marcha otra vez"; return ;;
    esac
    case "$(estado_cont "$mon")" in
        running|restarting) ;;
        *) aviso "El Monitor de $ws no está en marcha: lo levanto primero (el Engine recibe de él la clave AES)"
           levantar_monitor "$n" || return 1 ;;
    esac
    asegurar_imagen engine || return 1
    # El Engine va a la misma red que su Monitor (por si el Monitor lo levantó el docker compose)
    red=$(dk inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$mon" 2>/dev/null | awk '{print $1}')
    dk run -dit --name "$nom" --network "${red:-$RED_LAB}" --restart unless-stopped \
        -e TZ=Europe/Madrid -e "IP_MONITOR=$mon" -e "PUERTO_MONITOR=$(puerto_ws "$n")" \
        -e "IP_KAFKA=$IP_KAFKA" -e "PUERTO_KAFKA=$PUERTO_KAFKA" -e "IP_LOCAL=$IP_LOCAL" \
        "$IMG_ENGINE" >/dev/null || { fallo "No se pudo levantar el Engine de $ws"; return 1; }
    ok "Engine de $ws levantado ($nom)"
}

# Espera a que el Monitor diga que se ha autenticado en Central
esperar_autenticacion() {
    local n=$1 max=${2:-40} nom i log
    nom=$(nombre_monitor "$n")
    printf '%s→%s Esperando a que %s se autentique en Central ' "$CIAN" "$FIN" "$(id_ws "$n")"
    for ((i = 0; i < max; i++)); do
        log=$(dk logs "$nom" 2>&1)
        if grep -q "autenticación con WM_Central correcta" <<<"$log"; then echo; ok "$(id_ws "$n") autenticada: tiene su clave AES"; return 0; fi
        if grep -q "Alta rechazada" <<<"$log"; then echo; fallo "$(grep -m1 "Alta rechazada" <<<"$log")"; return 1; fi
        printf '.'; sleep 1
    done
    echo; aviso "$(id_ws "$n") no ha confirmado la autenticación en ${max} s: abre la ventana de su Monitor para ver qué pasa"
    return 1
}

# Estación completa sin tocar menús: si este PC no tiene su token, se libera el id en el Registry
# (baja con la clave de administración) y el Monitor hace él mismo el alta (AUTO_ALTA) y la autenticación.
arrancar_estacion() {
    local n=$1 ws mon
    ws=$(id_ws "$n"); mon=$(nombre_monitor "$n")
    titulo "Estación $ws ($(ubicacion_ws "$n"))"
    case "$(estado_cont "$mon")" in
        running|restarting) ok "El Monitor de $ws ya estaba en marcha" ;;
        none)
            comprobar_pc1 || return 1
            asegurar_imagen monitor || return 1
            asegurar_pem || return 1
            if tiene_credencial "$ws"; then
                info "Este PC ya tiene el token de $ws: el Monitor se autentica directamente"
                levantar_monitor "$n" || return 1
            else
                info "Este PC no tiene el token de $ws: libero el id en el Registry y el Monitor se da de alta solo"
                registry_baja_admin "$ws" || return 1
                levantar_monitor "$n" auto || return 1
            fi ;;
        *) levantar_monitor "$n" || return 1 ;;
    esac
    esperar_autenticacion "$n" 40
    levantar_engine "$n"
}

ventana_monitor() { ventana_contenedor "$(nombre_monitor "$1")" "MONITOR $(id_ws "$1")" "$CHULETA_MONITOR"; }
ventana_engine()  { ventana_contenedor "$(nombre_engine "$1")"  "ENGINE $(id_ws "$1")"  "$CHULETA_ENGINE"; }

tirar() {   # tirar contenedor "qué es"
    case "$(estado_cont "$1")" in
        running|restarting) dk stop -t 3 "$1" >/dev/null && ok "$2 tirado ($1 parado)" ;;
        none) aviso "$2 no existe en este PC" ;;
        *) aviso "$2 ya estaba parado" ;;
    esac
}

numeros_estaciones() {   # 1..NUM_WS más cualquier otra que haya en este PC
    { seq 1 "$NUM_WS"
      dk ps -a --format '{{.Names}}' 2>/dev/null | sed -n 's/^ws\([0-9][0-9]\)_\(monitor\|engine\)$/\1/p' | sed 's/^0//'
    } | sort -n | uniq
}

tabla_estaciones() {
    local n ws
    leer_estado_central
    [ ${#EST_CENTRAL[@]} -eq 0 ] && aviso "API_Central no responde: la columna de Central no es fiable"
    printf '  %s%-7s %-15s %-15s %s%s\n' "$NEG" "WS" "MONITOR" "ENGINE" "EN CENTRAL (AWS)" "$FIN"
    for n in $(numeros_estaciones); do
        ws=$(id_ws "$n")
        printf '  %-7s %s %s %s\n' "$ws" "$(marca_estado "$(estado_cont "$(nombre_monitor "$n")")" 15)" \
            "$(marca_estado "$(estado_cont "$(nombre_engine "$n")")" 15)" "$(marca_central "$ws")"
    done
}

tirar_todas_estaciones() {
    local c
    c=$(dk ps -a --format '{{.Names}}' | grep -E '^ws[0-9]{2}_(monitor|engine)$')
    [ -z "$c" ] && { aviso "No hay estaciones en este PC"; return 0; }
    echo "$c" | sed 's/^/   /'
    confirmar "¿Borro estos contenedores? (los tokens se conservan en el volumen $VOL_CRED)" || return 0
    # shellcheck disable=SC2086
    dk rm -f $c >/dev/null && ok "Estaciones borradas de este PC. En el panel pasan a DESCONECTADA."
}

# ---------------------------------------------------------------- operarios y clima (PC2)
nombre_fo() { printf 'wm_fo_%02d' "$1"; }
id_fo()     { printf 'FO_%02d' "$1"; }
CHULETA_FO="OPERARIO · LISTAR · WS_01#15 (riego de 15 s) · WS_01 (riego sin fin) · STOP#WS_01 · FILE#tareas.txt · AYUDA"
CHULETA_W="WM_W · 1 = ver estaciones y clima · 2 = cambiar la ciudad de una WS en caliente · 3 = recargar ciudades.txt · 4 = ciudades para pruebas (frío/lluvia)"

levantar_fo() {
    local n=$1 nom
    nom=$(nombre_fo "$n")
    case "$(estado_cont "$nom")" in
        running|restarting) ok "$(id_fo "$n") ya estaba en marcha"; return 0 ;;
        none) ;;
        *) dk start "$nom" >/dev/null && ok "$(id_fo "$n") en marcha otra vez"; return ;;
    esac
    asegurar_imagen fo || return 1
    dk run -dit --name "$nom" -e TZ=Europe/Madrid -e "IP_KAFKA=$IP_KAFKA" -e "PUERTO_KAFKA=$PUERTO_KAFKA" \
        -e "ID_FO=$(id_fo "$n")" -e "IP_LOCAL=$IP_LOCAL" -v "$REPO_DIR/tareas.txt:/app/tareas.txt:ro" \
        "$IMG_FO" >/dev/null || { fallo "No se pudo levantar $(id_fo "$n")"; return 1; }
    ok "$(id_fo "$n") levantado ($nom)"
}
ventana_fo() { ventana_contenedor "$(nombre_fo "$1")" "OPERARIO $(id_fo "$1")" "$CHULETA_FO"; }

# FO de un solo uso en una ventana nueva: lotes (tareas.txt) o un riego concreto
fo_un_uso() {   # fo_un_uso n "título" [argumentos del FO...]
    local n=$1 tit=$2; shift 2
    asegurar_imagen fo || return 1
    abrir_ventana "$tit" "$DOCKER run --rm -it --name $(nombre_fo "$n")_uso -e TZ=Europe/Madrid -e IP_KAFKA=$IP_KAFKA -e PUERTO_KAFKA=$PUERTO_KAFKA -e ID_FO=$(id_fo "$n") -e IP_LOCAL=$IP_LOCAL -v $(printf %q "$REPO_DIR/tareas.txt"):/app/tareas.txt:ro $IMG_FO $*"
}

levantar_w() {
    case "$(estado_cont wm_w)" in
        running|restarting) ok "WM_W ya estaba en marcha"; return 0 ;;
        none) ;;
        *) dk start wm_w >/dev/null && ok "WM_W en marcha otra vez"; return ;;
    esac
    [ -n "${OPENWEATHER_API_KEY:-}" ] || { fallo "Falta la API key de OpenWeather (opción k)"; return 1; }
    asegurar_imagen w || return 1
    dk run -dit --name wm_w --restart unless-stopped -e TZ=Europe/Madrid \
        -e "OPENWEATHER_API_KEY=$OPENWEATHER_API_KEY" -e "API_CENTRAL_URL=$API_CENTRAL_URL" \
        -e CIUDADES_FILE=/app/WM_W/ciudades.txt -v "$LAB_DIR/ciudades.txt:/app/WM_W/ciudades.txt" \
        "$IMG_W" >/dev/null || { fallo "No se pudo levantar WM_W"; return 1; }
    ok "WM_W levantado: consulta OpenWeather cada 4 s y avisa a API_Central si hay alerta"
}

probar_openweather() {
    [ -n "${OPENWEATHER_API_KEY:-}" ] || { fallo "Falta la API key de OpenWeather (opción k)"; return 1; }
    local c
    c=$(curl -s -m 8 -o /dev/null -w '%{http_code}' \
        "https://api.openweathermap.org/data/2.5/weather?q=Alicante&units=metric&appid=$OPENWEATHER_API_KEY")
    case "$c" in
        200) ok "OpenWeather acepta la API key (HTTP 200)" ;;
        401) fallo "OpenWeather rechaza la API key (HTTP 401): está mal o aún no está activada" ;;
        *)   aviso "OpenWeather responde HTTP $c" ;;
    esac
}

cambiar_key_openweather() {
    titulo "Cambiar la API key de OpenWeather"
    echo "WM_W la lee al arrancar: para cambiarla hay que recrear su contenedor. El resto del sistema no se entera."
    leer_secreto OPENWEATHER_API_KEY "Nueva API key"
    aplicar_config; guardar_config
    probar_openweather
    if [ "$(estado_cont wm_w)" != none ]; then dk rm -f wm_w >/dev/null && info "WM_W anterior borrado"; fi
    levantar_w && { sleep 6; dk logs --tail 6 wm_w; info "Abre la ventana de WM_W y pulsa 1: si la clave falla, la ciudad sale como HTTP 401."; }
}

numeros_fo() {
    { seq 1 2; dk ps -a --format '{{.Names}}' 2>/dev/null | sed -n 's/^wm_fo_\([0-9][0-9]\)$/\1/p' | sed 's/^0//'; } | sort -n | uniq
}

tabla_pc2() {
    local n
    printf '  %s%-10s %s%s\n' "$NEG" "PROCESO" "ESTADO" "$FIN"
    for n in $(numeros_fo); do
        printf '  %-10s %s\n' "$(id_fo "$n")" "$(marca_estado "$(estado_cont "$(nombre_fo "$n")")")"
    done
    printf '  %-10s %s\n' "WM_W" "$(marca_estado "$(estado_cont wm_w)")"
}

tirar_todo_pc2() {
    local c
    c=$(dk ps -a --format '{{.Names}}' | grep -E '^(wm_fo_[0-9]{2}(_uso)?|wm_w)$')
    [ -z "$c" ] && { aviso "No hay nada de este PC en marcha"; return 0; }
    echo "$c" | sed 's/^/   /'
    confirmar "¿Borro estos contenedores?" || return 0
    # shellcheck disable=SC2086
    dk rm -f $c >/dev/null && ok "Operarios y WM_W borrados de este PC"
}
