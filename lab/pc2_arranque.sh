#!/usr/bin/env bash
# =============================================================================
# lab/pc2_arranque.sh - Arranca de golpe los 2 operarios (FO_01 y FO_02) en este PC
#
# Uso (desde la carpeta del repo):   bash lab/pc2_arranque.sh
#
# Abre una ventana por operario. Si hay API key de OpenWeather configurada, ofrece levantar
# también WM_W. Para todo lo demás: bash lab/pc2_menu.sh
# =============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/comun.sh"
cargar_config

titulo "PC2 · Arranque de operarios contra AWS ($IP_AWS)"
dk info >/dev/null 2>&1 || { fallo "Docker no responde: arráncalo y vuelve a lanzar el script."; exit 1; }
puerto_abierto "$IP_AWS" 9092 || aviso "Kafka ($IP_AWS:9092) no acepta conexiones: los operarios no podrán pedir riegos."

levantar_fo 1 && levantar_fo 2 || exit 1
ventana_fo 1
ventana_fo 2

if [ -n "${OPENWEATHER_API_KEY:-}" ] && confirmar "¿Levanto también WM_W (clima)?"; then
    levantar_w && ventana_contenedor wm_w "WM_W (clima)" "$CHULETA_W"
fi

titulo "Estado"
tabla_pc2
echo
info "En la ventana de un operario escribe LISTAR y luego, por ejemplo, WS_01#15."
info "Panel: $URL_PANEL      Menú completo: bash lab/pc2_menu.sh"
