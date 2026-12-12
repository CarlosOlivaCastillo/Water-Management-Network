import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.*;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;

public class ApiCentral {

    private static volatile HttpServer servidorHttp;
    private static java.util.concurrent.ExecutorService ejecutorHttp;
    private static volatile int puertoHttp = 8081;   // se guarda para poder volver a arrancarla (opción 9, B6)
    private static final Map<String, DatosTelemetria> mapaTelemetria = new ConcurrentHashMap<>();
    private static final List<String> logsEventos = Collections.synchronizedList(new ArrayList<>());

    public static class DatosTelemetria {
        public String idWS;
        public double caudal;
        public double volumenAcumulado;
        public long timestamp;

        public DatosTelemetria(String idWS, double caudal, double volumenAcumulado, long timestamp) {
            this.idWS = idWS;
            this.caudal = caudal;
            this.volumenAcumulado = volumenAcumulado;
            this.timestamp = timestamp;
        }
    }

    public static void registrarEvento(String evento) {
        String timestamp = new java.text.SimpleDateFormat("HH:mm:ss").format(new Date());
        String logEntry = "[" + timestamp + "] " + evento;
        logsEventos.add(logEntry);
        if (logsEventos.size() > 100) {
            logsEventos.remove(0);
        }
    }

    public static void actualizarTelemetria(String idWS, double caudal, double volumen, long ts) {
        mapaTelemetria.put(idWS, new DatosTelemetria(idWS, caudal, volumen, ts));
        registrarEvento("Telemetría " + idWS + ": " + String.format(Locale.US, "%.1f", caudal * 60) + " L/min | Acum: " + String.format(Locale.US, "%.1f", volumen) + " L");
    }

    // La web no habla con Kafka: las órdenes salen solo de WM_Central (#4)
    // B6: reentrante. Cada arranque crea un HttpServer nuevo (uno parado no se puede volver a arrancar).
    public static synchronized boolean iniciar(int puerto) {
        if (servidorHttp != null) return true;   // ya está en marcha
        puertoHttp = puerto;
        try {
            HttpServer nuevo = HttpServer.create(new InetSocketAddress(puertoHttp), 0);
            ejecutorHttp = Executors.newCachedThreadPool();
            nuevo.setExecutor(ejecutorHttp);
            servidorHttp = nuevo;

            // Rutas de la API y Dashboard
            // servidorHttp.createContext("/", new DashboardHandler());
            servidorHttp.createContext("/api/estaciones", new EstacionesApiHandler());
            servidorHttp.createContext("/api/telemetria", new TelemetriaApiHandler());
            servidorHttp.createContext("/api/logs", new LogsApiHandler());
            servidorHttp.createContext("/api/riego", new ControlRiegoApiHandler());
            servidorHttp.createContext("/api/estado", new CambiarEstadoApiHandler());
            servidorHttp.createContext("/api/emergencia", new ParadaEmergenciaApiHandler());
            servidorHttp.createContext("/api/alertas", new AlertasApiHandler());   // #23: las consume WM_W
            
            servidorHttp.createContext("/api/operarios", new OperariosApiHandler());
            servidorHttp.createContext("/api/riegos", new RiegosApiHandler());
            servidorHttp.createContext("/api/auditoria", new AuditoriaApiHandler());
            servidorHttp.createContext("/api/clima", new ClimaApiHandler());
            // HttpServer elige el prefijo más largo: /api/clima/estado no cae en el handler de /api/clima
            servidorHttp.createContext("/api/clima/estado", new EstadoClimaApiHandler());

            servidorHttp.start();
            System.out.println("[WEB DASHBOARD] Servidor Web activo en: http://localhost:" + puertoHttp + "/");
            registrarEvento("Servidor Web Dashboard iniciado en puerto " + puertoHttp);
            return true;
        } catch (IOException e) {
            System.err.println("[WEB DASHBOARD] No se pudo iniciar el servidor web en el puerto " + puertoHttp + ": " + e.getMessage());
            servidorHttp = null;
            if (ejecutorHttp != null) ejecutorHttp.shutdownNow();
            ejecutorHttp = null;
            return false;
        }
    }

    public static synchronized void detener() {
        if (servidorHttp != null) {
            servidorHttp.stop(1);
            servidorHttp = null;
        }
        if (ejecutorHttp != null) {
            ejecutorHttp.shutdown();
            ejecutorHttp = null;
        }
    }

    public static boolean estaActiva() {
        return servidorHttp != null;
    }

    public static int puerto() {
        return puertoHttp;
    }

    // ---------------------------------------------------------------- Estado de OpenWeather (B1, B7)
    // WM_W (módulo de Nael) informa con PUT /api/clima/estado de si llega a OpenWeather. Se guarda en memoria:
    // si Central se reinicia, vuelve a "desconocido" hasta el siguiente aviso de WM_W.
    private static Boolean climaDisponible = null;   // null = WM_W aún no ha dicho nada
    private static String climaMotivo = "";
    private static Long climaTs = null;

    /** Aplica un aviso de WM_W y anuncia solo los cambios (caída o vuelta). */
    static synchronized void actualizarEstadoClima(boolean disponible, String motivo, String ip) {
        Boolean antes = climaDisponible;
        climaDisponible = disponible;
        climaMotivo = (motivo == null) ? "" : motivo;
        climaTs = System.currentTimeMillis();
        String detalle = climaMotivo.isEmpty() ? "" : " (" + climaMotivo + ")";
        if (!disponible && !Boolean.FALSE.equals(antes)) {
            System.out.println("\n[CENTRAL] No se puede acceder al clima: conexión con OpenWeather no disponible" + detalle);
            registrarEvento("🌐 No se puede acceder al clima: conexión con OpenWeather no disponible" + detalle);
            AuditLog.registrar("WM_W", ip, AuditLog.ERROR, "OpenWeather no disponible" + detalle, AuditLog.ERROR);
        } else if (disponible && Boolean.FALSE.equals(antes)) {
            System.out.println("\n[CENTRAL] Conexión con OpenWeather restablecida");
            registrarEvento("🌐 Conexión con OpenWeather restablecida");
        }
    }

    static synchronized String estadoClimaJson() {
        return "{\"disponible\":" + climaDisponible + ",\"motivo\":\"" + escaparJson(climaMotivo) + "\",\"ts\":" + climaTs + "}";
    }

    /**
     *   PUT /api/clima/estado  {"disponible":true|false,"motivo":"..."}  -> 200 con el estado guardado (400 si falta "disponible")
     *   GET /api/clima/estado  -> {"disponible":bool|null,"motivo":"...","ts":epoch_ms|null}
     */
    private static class EstadoClimaApiHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (manejarCors(exchange)) return;
            String metodo = exchange.getRequestMethod().toUpperCase();
            if (metodo.equals("GET")) {
                responderJson(exchange, 200, estadoClimaJson());
                return;
            }
            if (!metodo.equals("PUT")) {
                responderJson(exchange, 405, "{\"error\":\"Usa GET o PUT sobre /api/clima/estado\"}");
                return;
            }
            String cuerpo = new String(exchange.getRequestBody().readNBytes(4096), StandardCharsets.UTF_8);
            java.util.regex.Matcher d = java.util.regex.Pattern.compile("\"disponible\"\\s*:\\s*(true|false)").matcher(cuerpo);
            if (!d.find()) {
                responderJson(exchange, 400, "{\"error\":\"Falta \\\"disponible\\\": true o false\"}");
                return;
            }
            // El motivo solo se usa para mostrarlo: sin comillas, barras ni saltos de línea, y corto
            java.util.regex.Matcher m = java.util.regex.Pattern.compile("\"motivo\"\\s*:\\s*\"([^\"\\\\\\r\\n]{0,120})\"").matcher(cuerpo);
            actualizarEstadoClima(Boolean.parseBoolean(d.group(1)), m.find() ? m.group(1).trim() : "", ipCliente(exchange));
            responderJson(exchange, 200, estadoClimaJson());
        }
    }

    // --- HANDLERS HTTP ---
    /*
    private static class DashboardHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
            exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(204, -1);
                return;
            }
            byte[] contenidoHtml = HTML_DASHBOARD.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "text/html; charset=UTF-8");
            exchange.sendResponseHeaders(200, contenidoHtml.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(contenidoHtml);
            }
        }
    }
    */

    private static class EstacionesApiHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
            exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(204, -1);
                return;
            }
            configurarCORS(exchange);
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(204, -1);
                return;
            }

            List<String[]> filas = GestorCentral.getInstance().obtenerDetalleEstaciones();
            StringBuilder json = new StringBuilder("[");

            for (int i = 0; i < filas.size(); i++) {
                String[] f = filas.get(i);   // idWS, estado, ubicacion, idFO, ciudad, motivo, alerta, pendiente, tieneClave, tieneToken, credExpira
                String id = f[0];
                // f[9] y f[10] los añade GestorCentral con la caducidad de tokens (B3). Si aún no vienen: false / null.
                boolean tieneToken = f.length > 9 && "1".equals(f[9]);
                String tokenExpira = (f.length > 10 && f[10] != null && f[10].trim().matches("\\d{1,15}")) ? f[10].trim() : "null";
                DatosTelemetria telem = mapaTelemetria.get(id);
                double caudal = telem != null ? telem.caudal : 0.0;
                double volumen = telem != null ? telem.volumenAcumulado : 0.0;

                json.append("{")
                    .append("\"idWS\":\"").append(escaparJson(id)).append("\",")
                    .append("\"estado\":\"").append(escaparJson(f[1])).append("\",")
                    .append("\"ubicacion\":\"").append(escaparJson(f[2])).append("\",")
                    .append("\"operador\":\"").append(f[3] != null ? escaparJson(f[3]) : "-").append("\",")
                    .append("\"ciudad\":\"").append(escaparJson(f[4])).append("\",")
                    .append("\"motivo\":").append(f[5] != null ? "\"" + escaparJson(f[5]) + "\"" : "null").append(",")
                    .append("\"alertaClima\":").append("1".equals(f[6])).append(",")
                    .append("\"pendienteParada\":").append("1".equals(f[7])).append(",")
                    .append("\"tieneClave\":").append("1".equals(f[8])).append(",")
                    .append("\"tieneToken\":").append(tieneToken).append(",")   // nunca el token, solo si lo hay
                    .append("\"tokenExpira\":").append(tokenExpira).append(",")
                    .append("\"errorCifrado\":").append(WM_Central.hayErrorCifrado(id)).append(",")   // B1
                    .append("\"caudal\":").append(String.format(Locale.US, "%.2f", caudal)).append(",")
                    .append("\"caudalLMin\":").append(String.format(Locale.US, "%.2f", caudal * 60)).append(",")
                    .append("\"volumen\":").append(String.format(Locale.US, "%.2f", volumen))
                    .append("}");

                if (i < filas.size() - 1) {
                    json.append(",");
                }
            }
            json.append("]");

            byte[] resp = json.toString().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        }
    }

    private static String escaparJson(String s) {
        return s == null ? "" : AuditLog.escaparJson(s);
    }

    /**
     * Alertas de clima (#23). Las envía WM_W solo cuando el tiempo de una ciudad cambia.
     *   PUT    /api/alertas/{idWS}   hay alerta: la WS pasa a FUERA_DE_SERVICIO (CLIMA), o queda pendiente si está regando
     *   DELETE /api/alertas/{idWS}   fin de la alerta: vuelve a DISPONIBLE solo si estaba fuera por el clima
     * Respuestas: 200 con el resultado, 400 sin id, 404 si la WS no existe, 405 otro método.
     * El PUT puede llevar un cuerpo opcional {"motivo":"Rain"}, que solo se usa para el registro de eventos.
     */
    private static class AlertasApiHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            configurarCORS(exchange);
            String metodo = exchange.getRequestMethod().toUpperCase();
            if ("OPTIONS".equals(metodo)) {
                exchange.sendResponseHeaders(204, -1);
                return;
            }
            String cuerpo = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String resto = exchange.getRequestURI().getPath().substring("/api/alertas".length());
            String idWS = resto.replaceAll("^/+|/+$", "");

            if (!metodo.equals("PUT") && !metodo.equals("DELETE")) {
                responderJson(exchange, 405, "{\"error\":\"Usa PUT o DELETE sobre /api/alertas/{idWS}\"}");
                return;
            }
            if (!idWS.matches("[A-Za-z0-9_-]{1,32}")) {
                responderJson(exchange, 400, "{\"error\":\"Falta el id de la estación: /api/alertas/{idWS}\"}");
                return;
            }

            String resultado;
            if (metodo.equals("PUT")) {
                java.util.regex.Matcher m = java.util.regex.Pattern.compile("\"motivo\"\\s*:\\s*\"([A-Za-z0-9 _.,:-]{1,40})\"").matcher(cuerpo);
                resultado = WM_Central.alertaClima(idWS, m.find() ? m.group(1) : null, ipCliente(exchange));
            } else {
                resultado = WM_Central.finAlertaClima(idWS, ipCliente(exchange));
            }

            if ("NO_EXISTE".equals(resultado)) {
                responderJson(exchange, 404, "{\"error\":\"No existe la estación " + idWS + "\"}");
                return;
            }
            responderJson(exchange, 200, "{\"idWS\":\"" + idWS + "\",\"alerta\":" + metodo.equals("PUT")
                    + ",\"resultado\":\"" + resultado + "\"}");
        }
    }

    private static void responderJson(HttpExchange exchange, int codigo, String json) throws IOException {
        byte[] resp = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
        exchange.sendResponseHeaders(codigo, resp.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(resp);
        }
    }

    private static class TelemetriaApiHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
            exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(204, -1);
                return;
            }
            configurarCORS(exchange);
            StringBuilder json = new StringBuilder("{");
            int count = 0;
            for (Map.Entry<String, DatosTelemetria> entry : mapaTelemetria.entrySet()) {
                DatosTelemetria d = entry.getValue();
                if (count > 0) json.append(",");
                json.append("\"").append(entry.getKey()).append("\":{")
                    .append("\"caudal\":").append(String.format(Locale.US, "%.2f", d.caudal)).append(",")
                    .append("\"volumen\":").append(String.format(Locale.US, "%.2f", d.volumenAcumulado)).append(",")
                    .append("\"timestamp\":").append(d.timestamp)
                    .append("}");
                count++;
            }
            json.append("}");

            byte[] resp = json.toString().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        }
    }

    private static class LogsApiHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
            exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(204, -1);
                return;
            }            
            configurarCORS(exchange);
            StringBuilder json = new StringBuilder("[");
            synchronized (logsEventos) {
                for (int i = 0; i < logsEventos.size(); i++) {
                    json.append("\"").append(escaparJson(logsEventos.get(i))).append("\"");
                    if (i < logsEventos.size() - 1) json.append(",");
                }
            }
            json.append("]");

            byte[] resp = json.toString().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        }
    }

    private static class ControlRiegoApiHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
            exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(204, -1);
                return;
            }            
            configurarCORS(exchange);
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }

            InputStreamReader isr = new InputStreamReader(exchange.getRequestBody(), StandardCharsets.UTF_8);
            BufferedReader br = new BufferedReader(isr);
            StringBuilder sb = new StringBuilder();
            String linea;
            while ((linea = br.readLine()) != null) sb.append(linea);

            String body = sb.toString();
            Map<String, String> params = parseFormBody(body);

            String idWS = params.get("idWS");
            String accion = params.get("accion");
            int duracion = 10;
            try {
                if (params.containsKey("duracion")) {
                    duracion = Integer.parseInt(params.get("duracion"));
                }
            } catch (Exception ignored) {}

            boolean ok = false;
            String msg = "";

            // Lista de estaciones a las que va la orden: una concreta o todas (ALL)
            List<String> objetivos = (idWS == null) ? Collections.emptyList()
                    : "ALL".equalsIgnoreCase(idWS)
                        ? GestorCentral.getInstance().obtenerIdsEstaciones()
                        : Collections.singletonList(idWS);

            if ("START".equalsIgnoreCase(accion)) {
                int iniciadas = 0;
                for (String target : objetivos) {
                    // La web solo PIDE el riego; Central valida, envía al Engine y pone el temporizador
                    if (WM_Central.iniciarRiego(target, "WEB_PANEL", duracion, ipCliente(exchange))) iniciadas++;
                }
                ok = iniciadas > 0;
                msg = ok ? "Riego activado en " + iniciadas + " estación(es)"
                         : "Ninguna estación estaba disponible para iniciar riego";
            } else if ("STOP".equalsIgnoreCase(accion)) {
                int paradas = 0;
                for (String target : objetivos) {
                    // Central cancela el temporizador, envía PARAR_RIEGO y avisa al FO real
                    if (WM_Central.pararRiego(target, ipCliente(exchange))) paradas++;
                }
                ok = paradas > 0;
                msg = ok ? "Riego detenido en " + paradas + " estación(es)" : "La estación no estaba regando";
            }

            String respuesta = "{\"success\":" + ok + ",\"message\":\"" + msg + "\"}";
            byte[] resp = respuesta.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        }
    }

    private static class CambiarEstadoApiHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
            exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(204, -1);
                return;
            }            
            configurarCORS(exchange);
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }

            InputStreamReader isr = new InputStreamReader(exchange.getRequestBody(), StandardCharsets.UTF_8);
            BufferedReader br = new BufferedReader(isr);
            StringBuilder sb = new StringBuilder();
            String linea;
            while ((linea = br.readLine()) != null) sb.append(linea);

            Map<String, String> params = parseFormBody(sb.toString());
            String idWS = params.get("idWS");
            String accion = params.get("accion"); // BLOQUEAR / ACTIVAR / REVOCAR
            String ip = ipCliente(exchange);

            boolean ok = false;
            String msg = "";

            if ("BLOQUEAR".equalsIgnoreCase(accion) && idWS != null) {
                WM_Central.bloquearEstacion(idWS, "API", ip);
                ok = true;
                msg = "Estación(es) puesta(s) fuera de servicio";
            } else if ("ACTIVAR".equalsIgnoreCase(accion) && idWS != null) {
                WM_Central.activarEstacion(idWS, "API", ip);
                String motivo = "ALL".equalsIgnoreCase(idWS) ? null : GestorCentral.getInstance().obtenerMotivoFS(idWS);
                ok = (motivo == null);
                msg = ok ? "Estación(es) activada(s)" : idWS + " sigue fuera de servicio (" + motivo + ")";
            } else if ("REVOCAR".equalsIgnoreCase(accion) && idWS != null) {
                // #20: borra la clave AES de la WS -> FUERA_DE_SERVICIO (REVOCADA) hasta que se re-autentique
                ok = WM_Central.revocarClave(idWS, "API", ip);
                msg = ok ? "Clave de " + idWS + " revocada: tendrá que re-autenticarse desde su Monitor"
                         : "No se pudo revocar: " + idWS + " no existe o no tiene clave";
            }

            String respuesta = "{\"success\":" + ok + ",\"message\":\"" + msg + "\"}";
            byte[] resp = respuesta.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        }
    }

    private static class ParadaEmergenciaApiHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
            exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(204, -1);
                return;
            }            
            configurarCORS(exchange);
            // Una orden por estación (no PARAR_RIEGO#ALL): en la R2 cada WS tendrá su propia clave AES
            int paradas = 0;
            for (String id : GestorCentral.getInstance().obtenerIdsEstaciones()) {
                if (WM_Central.pararRiego(id, ipCliente(exchange))) paradas++;
            }
            registrarEvento("🚨 PARADA DE EMERGENCIA GLOBAL (" + paradas + " estaciones)");

            String respuesta = "{\"success\":true,\"message\":\"Todas las electroválvulas han sido cerradas\"}";
            byte[] resp = respuesta.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        }
    }

    private static Map<String, String> parseFormBody(String body) {
        Map<String, String> map = new HashMap<>();
        if (body == null || body.isEmpty()) return map;
        String[] pairs = body.split("&");
        for (String pair : pairs) {
            String[] kv = pair.split("=");
            if (kv.length == 2) {
                try {
                    map.put(URLDecoder.decode(kv[0], "UTF-8"),
                            URLDecoder.decode(kv[1], "UTF-8"));
                } catch (UnsupportedEncodingException ignored) {}
            }
        }
        return map;
    }

    /**
     * IP de quien llama, para la auditoría (#28). Si la petición viene a través del Front, la IP real del
     * navegador llega en X-Forwarded-For (la pone el Front); si no, es la IP de la conexión.
     */
    static String ipCliente(HttpExchange exchange) {
        String reenviada = exchange.getRequestHeaders().getFirst("X-Forwarded-For");
        String directa = exchange.getRemoteAddress().getAddress().getHostAddress();
        if (reenviada != null && !reenviada.isBlank()) {
            String ip = reenviada.split(",")[0].trim();
            // Solo se acepta si tiene forma de IP: nada de texto libre en la auditoría
            if (ip.matches("[0-9A-Fa-f:.]{2,45}")) {
                return ip + " (vía " + directa + ")";
            }
        }
        return directa;
    }

    private static void configurarCORS(HttpExchange exchange) {
        exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
        exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
    }

    private static boolean manejarCors(HttpExchange exchange) throws IOException {
        exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
        exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
        if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(204, -1);
            return true;
        }
        return false;
    }

    private static String serializarListaMapas(List<Map<String, Object>> lista) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < lista.size(); i++) {
            if (i > 0) sb.append(",");
            sb.append("{");
            int j = 0;
            for (Map.Entry<String, Object> e : lista.get(i).entrySet()) {
                if (j++ > 0) sb.append(",");
                sb.append("\"").append(e.getKey()).append("\":");
                Object v = e.getValue();
                if (v == null) sb.append("null");
                else if (v instanceof Number || v instanceof Boolean) sb.append(v);
                else sb.append("\"").append(AuditLog.escaparJson(v.toString())).append("\"");   // \\, comillas y control
            }
            sb.append("}");
        }
        sb.append("]");
        return sb.toString();
    }
    

    private static class OperariosApiHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (manejarCors(exchange)) return;
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            List<Map<String, Object>> lista = GestorCentral.getInstance().obtenerOperarios();
            responderJson(exchange, 200, serializarListaMapas(lista));
        }
    }

    private static class RiegosApiHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (manejarCors(exchange)) return;
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            List<Map<String, Object>> lista = GestorCentral.getInstance().obtenerRiegosActivos();
            // "restante": segundos que faltan según el temporizador de Central (-1 = indefinido). Se calcula
            // aquí y no en el navegador porque "inicio" es la hora local del contenedor de Central.
            for (Map<String, Object> r : lista) {
                r.put("restante", WM_Central.segundosRestantes(String.valueOf(r.get("idWS"))));
            }
            responderJson(exchange, 200, serializarListaMapas(lista));
        }
    }

    private static class AuditoriaApiHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (manejarCors(exchange)) return;
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            int limit = 50;
            String query = exchange.getRequestURI().getQuery();
            if (query != null && query.contains("limit=")) {
                try {
                    limit = Integer.parseInt(query.split("limit=")[1].split("&")[0]);
                } catch (NumberFormatException ignored) {}
            }
            List<Map<String, Object>> lista = GestorCentral.getInstance().obtenerAuditoria(limit);
            responderJson(exchange, 200, serializarListaMapas(lista));
        }
    }

    private static class ClimaApiHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (manejarCors(exchange)) return;
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            // Reutiliza las estaciones para devolver idWS, ciudad, estado y alerta_clima
            List<String[]> filas = GestorCentral.getInstance().obtenerDetalleEstaciones();
            StringBuilder sb = new StringBuilder("[");
            for (int i = 0; i < filas.size(); i++) {
                String[] f = filas.get(i);
                if (i > 0) sb.append(",");
                sb.append("{")
                .append("\"idWS\":\"").append(escaparJson(f[0])).append("\",")
                .append("\"estado\":\"").append(escaparJson(f[1])).append("\",")
                .append("\"ciudad\":\"").append(escaparJson(f[4])).append("\",")
                .append("\"alerta_clima\":").append("1".equals(f[6]))
                .append("}");
            }
            sb.append("]");
            responderJson(exchange, 200, sb.toString());
        }
    }


}
