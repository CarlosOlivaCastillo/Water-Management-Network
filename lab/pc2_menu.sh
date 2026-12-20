#!/usr/bin/env bash
# =============================================================================
# lab/pc2_menu.sh - Menú del PC2: OPERARIOS (WM_FO) y CLIMA (WM_W)
#
# Uso (desde la carpeta del repo):   bash lab/pc2_menu.sh
#
# Levanta, abre en ventanas nuevas y tira operarios y WM_W, lanza riegos y lotes, cambia la
# API key de OpenWeather y trae las mismas pruebas del Registry y de la nube que el PC1.
# La primera vez: opción k (IP de AWS y API key de OpenWeather) y opción c (comprobar).
# =============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/comun.sh"
cargar_config

cabecera() {
    clear 2>/dev/null || printf '\033c'
    printf '%s══ PC2 · OPERARIOS (WM_FO) + CLIMA (WM_W) ════════════════════════════════════════%s\n' "$CIAN" "$FIN"
    printf '   AWS %s · este PC %s · panel %s\n' "$IP_AWS" "${IP_LOCAL:-?}" "$URL_PANEL"
    [ -n "${OPENWEATHER_API_KEY:-}" ] || aviso "  Falta la API key de OpenWeather (opción k): sin ella WM_W no arranca"
    tabla_pc2
    leer_estado_central
    if [ ${#EST_CENTRAL[@]} -gt 0 ]; then
        printf '\n  %sESTACIONES EN CENTRAL:%s' "$NEG" "$FIN"
        for ws in $(printf '%s\n' "${!EST_CENTRAL[@]}" | sort); do
            printf '  %s %s' "$ws" "$(cut -d' ' -f1 <<<"${EST_CENTRAL[$ws]}")"
        done
        echo
    else
        aviso "  API_Central no responde: no sé el estado de las estaciones"
    fi
}

menu() {
    cat <<EOF

  ${NEG}OPERARIOS (WM_FO)${FIN}
   1) Arrancar los 2 operarios (FO_01 y FO_02) y abrir sus ventanas
   2) Levantar un operario (cualquier FO_n)
   3) Abrir la ventana de un operario   (LISTAR · WS_01#15 · STOP#WS_01 · FILE#tareas.txt · AYUDA)
   4) Tirar un operario
   5) Lanzar un operario que ejecuta tareas.txt por lotes (ventana nueva)
   6) Riego rápido: un operario de un solo uso pide una estación durante N segundos
  ${NEG}CLIMA (WM_W)${FIN}
   7) Levantar WM_W
   8) Abrir la ventana de WM_W   (1 ver clima · 2 cambiar ciudad en caliente · 3 recargar · 4 ciudades de prueba)
   9) Tirar WM_W
   o) Cambiar la API key de OpenWeather (recrea WM_W)
   v) Probar la API key de OpenWeather directamente
  ${NEG}PRUEBAS Y CONSULTAS${FIN}
   e) Estaciones según Central (API)    a) Auditoría    l) Clima y alertas por estación
   r) Registry: demo de la API, ataques simulados y certificados
   n) Nube (AWS por SSH): consola de Central, tirar Registry/Front/Kafka, logs, Kafka en directo
   p) Abrir el panel web
  ${NEG}AJUSTES${FIN}
   c) Comprobar que está todo listo     k) Configurar IP y claves
   b) Reconstruir las imágenes del FO y de WM_W
   x) Borrar todo lo de este PC (operarios y WM_W)
   0) Salir (lo que esté en marcha sigue en marcha)
EOF
}

while true; do
    cabecera
    menu
    read -rp "Opción: " op
    case "$op" in
        1) levantar_fo 1 && levantar_fo 2 && { ventana_fo 1; ventana_fo 2; } ;;
        2) n=$(pedir_num "¿Qué operario? (1 = FO_01)" 3) && { levantar_fo "$n"; confirmar "¿Abro su ventana?" && ventana_fo "$n"; } ;;
        3) n=$(pedir_num "¿Qué operario? (1 = FO_01)" 1) && ventana_fo "$n" ;;
        4) n=$(pedir_num "¿Qué operario? (1 = FO_01)" 1) && {
               tirar "$(nombre_fo "$n")" "$(id_fo "$n")"
               info "Si tenía un riego en marcha, la estación sigue regando hasta que acabe o la pare otro operario o Central."; } ;;
        5) n=$(pedir_num "¿Con qué operario? (5 = FO_05)" 5) && {
               info "tareas.txt: $(grep -cE '^[^#[:space:]]' "$REPO_DIR/tareas.txt") órdenes; entre una y otra el FO espera 4 s."
               fo_un_uso "$n" "LOTES $(id_fo "$n") (tareas.txt)" tareas.txt; } ;;
        6) ws=$(pedir_num "¿Qué estación? (1 = WS_01)" 1) && s=$(pedir_num "¿Cuántos segundos?" 15) && \
           n=$(pedir_num "¿Con qué operario? (6 = FO_06)" 6) && \
               fo_un_uso "$n" "RIEGO $(id_ws "$ws") $s s ($(id_fo "$n"))" "$(id_ws "$ws")" "$s" ;;
        7) levantar_w && confirmar "¿Abro su ventana?" && ventana_contenedor wm_w "WM_W (clima)" "$CHULETA_W" ;;
        8) ventana_contenedor wm_w "WM_W (clima)" "$CHULETA_W" ;;
        9) tirar wm_w "WM_W"
           info "Sin WM_W no llegan alertas de clima nuevas, pero el riego sigue funcionando." ;;
        o|O) cambiar_key_openweather ;;
        v|V) probar_openweather ;;
        e|E) ver_estaciones_central ;;
        a|A) ver_auditoria 20 ;;
        l|L) ver_clima ;;
        r|R) menu_registry; continue ;;
        n|N) menu_nube; continue ;;
        p|P) abrir_panel ;;
        c|C) titulo "Comprobaciones"; comprobar_comun
             probar_openweather
             for img in "$IMG_FO" "$IMG_W"; do
                 dk image inspect "$img" >/dev/null 2>&1 && ok "Imagen $img construida" || aviso "Falta la imagen $img (se construye sola al levantar, o con b)"
             done ;;
        k|K) configurar pc2 ;;
        b|B) construir fo && construir w ;;
        x|X) tirar_todo_pc2 ;;
        0|q|Q) echo "Hasta luego (vuelve con: bash lab/pc2_menu.sh)"; exit 0 ;;
        "") continue ;;
        *) fallo "Opción no válida" ;;
    esac
    pausa
done
