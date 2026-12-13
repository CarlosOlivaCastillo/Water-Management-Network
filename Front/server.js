// Front web (#22). Hace dos cosas:
//   1. Sirve el panel (ficheros estáticos de public/).
//   2. Consume API_Central: todo lo que el navegador pide a /api/... lo pide este servidor a
//      API_Central y devuelve la respuesta tal cual.
//
// El navegador solo habla con el Front. Así no hay que abrir la API al exterior, no hay problemas
// de CORS y el HTML no lleva escrita ninguna IP: la dirección de la API es configuración del servidor.
//
// Variables de entorno:
//   PUERTO_FRONT     puerto del Front (si no, PORT, que pone Railway; por defecto 3000)
//   API_CENTRAL_URL  dónde está API_Central (por defecto http://localhost:8081)
const express = require('express');
const path = require('path');

// PORT: el que asigna Railway a los servicios web; PUERTO_FRONT para Docker Compose
const PUERTO = parseInt(process.env.PUERTO_FRONT || process.env.PORT || '3000', 10);
const API_CENTRAL = (process.env.API_CENTRAL_URL || 'http://localhost:8081').replace(/\/+$/, '');
const TIEMPO_MAX_MS = 4000;

const app = express();

// --- Pasarela hacia API_Central ---
// express.raw deja el cuerpo como bytes, sin interpretarlo: se reenvía exactamente lo que llegó.
app.use('/api', express.raw({ type: () => true, limit: '100kb' }), async (req, res) => {
  const tieneCuerpo = Buffer.isBuffer(req.body) && req.body.length > 0;
  try {
    const respuesta = await fetch(API_CENTRAL + req.originalUrl, {
      method: req.method,
      // X-Forwarded-For: la IP real del navegador, para que la auditoría de Central sepa quién dio la orden
      headers: Object.assign({ 'X-Forwarded-For': (req.socket.remoteAddress || '').replace(/^::ffff:/, '') },
        tieneCuerpo ? { 'Content-Type': req.get('Content-Type') || 'application/octet-stream' } : {}),
      body: tieneCuerpo ? req.body : undefined,
      signal: AbortSignal.timeout(TIEMPO_MAX_MS),
    });
    const cuerpo = Buffer.from(await respuesta.arrayBuffer());
    res.status(respuesta.status);
    res.set('Content-Type', respuesta.headers.get('content-type') || 'application/json; charset=UTF-8');
    res.send(cuerpo);
  } catch (e) {
    // Central caída o sin respuesta: el Front sigue en pie y se lo dice al panel con un 502
    const motivo = (e.cause && e.cause.code) || e.name || 'ERROR';
    console.error(`[FRONT] API_Central no responde (${motivo}) en ${req.method} ${req.originalUrl}`);
    res.status(502).json({ error: 'API_Central no responde', motivo });
  }
});

// --- Panel ---
app.use(express.static(path.join(__dirname, 'public'), {
  setHeaders: (res) => res.set('Cache-Control', 'no-store'),
}));

app.listen(PUERTO, () => {
  console.log(`[FRONT] Panel en http://localhost:${PUERTO}  ->  API_Central en ${API_CENTRAL}`);
});
