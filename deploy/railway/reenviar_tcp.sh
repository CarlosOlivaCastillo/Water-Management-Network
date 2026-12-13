#!/bin/sh
# Escucha en PUERTO_ESCUCHA (IPv4 e IPv6) y reenvía cada conexión a DESTINO_HOST:DESTINO_PUERTO.
# La red privada de Railway puede ser solo IPv6: se usa la familia que resuelva el nombre.
# Solo registros AAAA reales (getent ahostsv6 devuelve direcciones IPv4 "mapeadas" y engaña)
if [ -n "$(dig +short AAAA "$DESTINO_HOST" 2>/dev/null | grep ':')" ]; then
  DESTINO="TCP6:$DESTINO_HOST:$DESTINO_PUERTO"
else
  DESTINO="TCP4:$DESTINO_HOST:$DESTINO_PUERTO"
fi
echo "[REENVÍO] :$PUERTO_ESCUCHA -> $DESTINO"
exec socat TCP6-LISTEN:"$PUERTO_ESCUCHA",fork,reuseaddr,ipv6only=0 "$DESTINO"
