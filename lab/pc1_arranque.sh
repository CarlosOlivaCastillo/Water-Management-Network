#!/usr/bin/env bash
# =============================================================================
# lab/pc1_arranque.sh - Arranca de golpe 3 estaciones (WS_01, WS_02 y WS_03) en este PC
#
# Uso (desde la carpeta del repo):   bash lab/pc1_arranque.sh          -> WS_01, WS_02 y WS_03
#                                     bash lab/pc1_arranque.sh 4 5 6    -> las que digas
#
# Cada estación = Monitor + Engine. Si este PC no tiene el token de la estación, se libera su id
# en el Registry (baja con la clave de administración) y el Monitor se da de alta y se autentica solo.
# Después abre una ventana por cada Monitor y cada Engine. Para todo lo demás: bash lab/pc1_menu.sh
# =============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/comun.sh"
cargar_config

titulo "PC1 · Arranque de estaciones contra AWS ($IP_AWS)"
if ! comprobar_pc1; then
    aviso "Falta configuración: te la pido ahora (se guarda en lab/lab.env)."
    configurar pc1
    comprobar_pc1 || { fallo "Sigue faltando algo: revisa los mensajes de arriba."; exit 1; }
fi
dk info >/dev/null 2>&1 || { fallo "Docker no responde: arráncalo y vuelve a lanzar el script."; exit 1; }

estaciones="${*:-1 2 3}"
for n in ${estaciones//[!0-9 ]/}; do
    arrancar_estacion $((10#$n))
done

titulo "Ventanas"
for n in ${estaciones//[!0-9 ]/}; do
    ventana_monitor $((10#$n))
    ventana_engine $((10#$n))
done

titulo "Estado"
tabla_estaciones
echo
info "Panel: $URL_PANEL      Menú completo: bash lab/pc1_menu.sh"
