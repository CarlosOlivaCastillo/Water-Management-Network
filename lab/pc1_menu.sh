#!/usr/bin/env bash
# =============================================================================
# lab/pc1_menu.sh - Menú del PC1: ESTACIONES (WM_WS_M Monitor + WM_WS_E Engine)
#
# Uso (desde la carpeta del repo):   bash lab/pc1_menu.sh
#
# Levanta, abre en ventanas nuevas y tira Monitores y Engines uno a uno, y trae pruebas
# del Registry (incluidos ataques simulados), de la auditoría y de la nube (por SSH).
# La primera vez: opción k (IP de AWS y claves) y opción c (comprobar que está todo listo).
# Las estaciones siguen en marcha aunque salgas del menú.
# =============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/comun.sh"
cargar_config

cabecera() {
    clear 2>/dev/null || printf '\033c'
    printf '%s══ PC1 · ESTACIONES (Monitor + Engine) ════════════════════════════════════════%s\n' "$CIAN" "$FIN"
    printf '   AWS %s · este PC %s · panel %s\n' "$IP_AWS" "${IP_LOCAL:-?}" "$URL_PANEL"
    comprobar_pc1 2>&1 | sed "s/^/  /"
    tabla_estaciones
}

menu() {
    cat <<EOF

  ${NEG}LEVANTAR${FIN}
   1) Arrancar estaciones completas (Monitor + Engine, con alta y autenticación automáticas)
   2) Levantar solo el MONITOR de una estación (el alta la haces tú desde su ventana: 1 y 3)
   3) Levantar el ENGINE de una estación
  ${NEG}VENTANAS${FIN}
   4) Abrir la ventana del MONITOR de una estación   (1 alta · 2 baja · 3 autenticar · 4 renovar token)
   5) Abrir la ventana del ENGINE de una estación    (ENTER fuga · 2 riego · 3 parar · 4 corromper clave · 5 restaurar)
   6) Ver los últimos mensajes de una estación (logs del Monitor y del Engine)
  ${NEG}TIRAR (pruebas de caída)${FIN}
   7) Tirar el MONITOR de una estación
   8) Tirar el ENGINE de una estación
   9) Tirar una estación entera
   x) Borrar TODAS las estaciones de este PC
  ${NEG}PRUEBAS Y CONSULTAS${FIN}
   e) Estaciones según Central (API)        a) Últimas entradas de la auditoría
   r) Registry: demo de la API, ataques simulados y certificados
   n) Nube (AWS por SSH): consola de Central, tirar Registry/Front/Kafka, logs, Kafka en directo
   p) Abrir el panel web
  ${NEG}AJUSTES${FIN}
   c) Comprobar que está todo listo         k) Configurar IP y claves
   b) Reconstruir las imágenes del Monitor y el Engine
   0) Salir (las estaciones siguen en marcha)
EOF
}

while true; do
    cabecera
    menu
    read -rp "Opción: " op
    case "$op" in
        1) lista=$(preguntar "¿Qué estaciones? (números separados por espacios)" "1 2 3")
           for n in ${lista//[!0-9 ]/}; do arrancar_estacion $((10#$n)); done
           if confirmar "¿Abro las ventanas de sus Monitores y Engines?"; then
               for n in ${lista//[!0-9 ]/}; do ventana_monitor $((10#$n)); ventana_engine $((10#$n)); done
           fi ;;
        2) n=$(pedir_num "¿Qué estación? (1 = WS_01)" 1) && {
               levantar_monitor "$n"
               info "Si $(id_ws "$n") ya existe en el Registry, su alta dará 409: en su ventana pulsa 2 (Baja), 1 (Alta) y 3 (Autenticar)."
               info "O libérala antes desde r → 3, y en su ventana basta con 1 y 3."
               confirmar "¿Abro su ventana?" && ventana_monitor "$n"; } ;;
        3) n=$(pedir_num "¿Qué estación? (1 = WS_01)" 1) && { levantar_engine "$n"; confirmar "¿Abro su ventana?" && ventana_engine "$n"; } ;;
        4) n=$(pedir_num "¿El Monitor de qué estación? (1 = WS_01)" 1) && ventana_monitor "$n" ;;
        5) n=$(pedir_num "¿El Engine de qué estación? (1 = WS_01)" 1) && ventana_engine "$n" ;;
        6) n=$(pedir_num "¿Qué estación? (1 = WS_01)" 1) && {
               titulo "Monitor $(id_ws "$n")"; dk logs --tail 15 "$(nombre_monitor "$n")" 2>&1
               titulo "Engine $(id_ws "$n")";  dk logs --tail 15 "$(nombre_engine "$n")" 2>&1; } ;;
        7) n=$(pedir_num "¿El Monitor de qué estación? (1 = WS_01)" 1) && {
               tirar "$(nombre_monitor "$n")" "Monitor de $(id_ws "$n")"
               info "Central pierde su conexión: en el panel la estación pasa a DESCONECTADA (y su Engine se pone en AVERIADA)."
               info "Al levantarlo otra vez (opción 2) se autentica solo con su token guardado."; } ;;
        8) n=$(pedir_num "¿El Engine de qué estación? (1 = WS_01)" 1) && {
               tirar "$(nombre_engine "$n")" "Engine de $(id_ws "$n")"
               info "Su Monitor pierde la conexión con él y avisa a Central: en el panel la estación sale como FUGA."
               info "Al levantarlo otra vez (opción 3) se reconecta, recibe la clave y vuelve a DISPONIBLE."; } ;;
        9) n=$(pedir_num "¿Qué estación? (1 = WS_01)" 1) && {
               tirar "$(nombre_engine "$n")" "Engine de $(id_ws "$n")"
               tirar "$(nombre_monitor "$n")" "Monitor de $(id_ws "$n")"; } ;;
        x|X) tirar_todas_estaciones ;;
        e|E) ver_estaciones_central ;;
        a|A) ver_auditoria 20 ;;
        r|R) menu_registry; continue ;;
        n|N) menu_nube; continue ;;
        p|P) abrir_panel ;;
        c|C) titulo "Comprobaciones"; comprobar_comun
             comprobar_pc1 && ok "Truststore y claves de este PC presentes"
             if [ -f "$TRUSTSTORE" ] && [ -n "${TRUSTSTORE_PASS:-}" ]; then
                 if dk run --rm -v "$TRUSTSTORE:/t.p12:ro" "$IMG_JRE" keytool -list -keystore /t.p12 -storepass "$TRUSTSTORE_PASS" >/dev/null 2>&1
                 then ok "TRUSTSTORE_PASS abre el truststore"; else fallo "TRUSTSTORE_PASS no abre certs/wm-truststore.p12"; fi
             fi
             for i in monitor engine; do
                 img=$([ $i = monitor ] && echo "$IMG_MONITOR" || echo "$IMG_ENGINE")
                 dk image inspect "$img" >/dev/null 2>&1 && ok "Imagen $img construida" || aviso "Falta la imagen $img (se construye sola al levantar, o con b)"
             done ;;
        k|K) configurar pc1 ;;
        b|B) construir monitor && construir engine ;;
        0|q|Q) echo "Hasta luego. Las estaciones siguen en marcha (vuelve con: bash lab/pc1_menu.sh)"; exit 0 ;;
        "") continue ;;
        *) fallo "Opción no válida" ;;
    esac
    pausa
done
