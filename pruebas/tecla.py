# Escribe una opción en el menú de un contenedor con terminal (Monitor o Engine) y se desengancha sin pararlo.
# Uso: python3 pruebas/tecla.py <contenedor> <texto>      (lo usa pruebas/smoke.sh)
import os, pty, sys, time, select
pid, fd = pty.fork()
if pid == 0:
    os.execvp("docker", ["docker", "attach", sys.argv[1]])
time.sleep(1.0)
os.write(fd, (sys.argv[2] + "\r").encode())
fin = time.time() + 2.5
while time.time() < fin:
    r, _, _ = select.select([fd], [], [], 0.2)
    if r:
        try: os.read(fd, 4096)
        except OSError: break
os.write(fd, b"\x10\x11")   # Ctrl+P, Ctrl+Q: desengancharse sin parar el contenedor
time.sleep(0.5)
try: os.kill(pid, 15)
except ProcessLookupError: pass
