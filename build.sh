#!/usr/bin/env bash
# Compila cada módulo (sus fuentes + common/) en out/<modulo> con Java 17.
# Uso: ./build.sh      Requiere JDK 17 o superior (javac).
set -euo pipefail
cd "$(dirname "$0")"
rm -rf out

compilar() {   # $1 = carpeta de salida, $2 = carpeta del módulo
  echo ">> Compilando $2 -> out/$1"
  javac --release 17 -encoding UTF-8 -cp "lib/*" -d "out/$1" common/*.java "$2"/*.java
}

compilar central WM_Central
compilar ws      WM_WS
compilar fo      WM_FO
compilar registry WM_Registry
echo "OK -> out/central out/ws out/fo out/registry"
