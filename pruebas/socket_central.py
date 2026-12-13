# Cliente mínimo del socket TLS de Central (para pruebas/smoke.sh): envía cada argumento como una trama
# <STX>mensaje<ETX><LRC> con writeUTF de Java y escribe cada respuesta en una línea.
# Verifica el certificado con certs/wm-cert.pem (igual que el Monitor con su truststore).
# Uso: python3 pruebas/socket_central.py "AUTH#WS_01#token" "PING#WS_01"
import os, socket, ssl, struct, sys

HOST = os.environ.get("HOST_CENTRAL", "localhost")
PUERTO = int(os.environ.get("PUERTO_CENTRAL", "8080"))
CA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "certs", "wm-cert.pem")

def trama(msg):
    lrc = 0
    for c in msg:
        lrc ^= ord(c)
    return "\x02" + msg + "\x03" + chr(lrc)

def write_utf(s, texto):
    datos = b"".join(b"\xc0\x80" if c == "\x00" else c.encode("utf-8") for c in texto)   # UTF-8 modificado de Java
    s.sendall(struct.pack(">H", len(datos)) + datos)

def read_utf(s):
    def leer(n):
        buf = b""
        while len(buf) < n:
            trozo = s.recv(n - len(buf))
            if not trozo:
                raise EOFError
            buf += trozo
        return buf
    n = struct.unpack(">H", leer(2))[0]
    return leer(n).replace(b"\xc0\x80", b"\x00").decode("utf-8")

ctx = ssl.create_default_context(cafile=CA)
with socket.create_connection((HOST, PUERTO), timeout=5) as crudo:
    with ctx.wrap_socket(crudo, server_hostname=HOST) as s:
        for msg in sys.argv[1:]:
            write_utf(s, trama(msg))
            r = read_utf(s)
            print(r[1:r.index("\x03")] if r.startswith("\x02") and "\x03" in r else r)
