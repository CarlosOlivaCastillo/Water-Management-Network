import java.net.Socket;
import java.io.*;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Una conexión de un Monitor con Central (socket TLS, #16). Protocolo:
 *
 *   1. Lo primero tiene que ser AUTH#idWS#token[#MANUAL] (en claro dentro del TLS). Si es correcto, Central
 *      responde <ACK>#claveAES y la conexión queda ligada a esa WS. Sin AUTH no se acepta ningún otro mensaje.
 *      Una WS revocada solo vuelve con #MANUAL (opción 3 del Monitor); si no, <NACK>#REVOCADA.
 *   2. Después, cada mensaje va cifrado con la clave de la WS (#20): ENC#<base64(iv||ct+tag)> dentro de la
 *      trama STX/ETX/LRC, y la respuesta vuelve cifrada igual. Solo se admiten PING, FUGA, AVERIA y FIN_FUGA,
 *      y siempre de la WS que se autenticó.
 *   3. Si la clave se ha revocado (D7), la respuesta es <NACK>#REAUTH en claro: el Monitor tiene que volver
 *      a autenticarse desde su menú para conseguir una clave nueva.
 */
class HiloServidor extends Thread {

    // Conexión vigente de cada WS. Solo esa puede marcarla DESCONECTADA al cerrarse: así, si el Monitor
    // reconecta, el cierre tardío de la conexión vieja no pisa el estado de la nueva.
    private static final ConcurrentHashMap<String, HiloServidor> conexionActiva = new ConcurrentHashMap<>();
    // Registrar una conexión (AUTH) y darla de baja (cierre) van bajo este mismo candado: así el cierre tardío
    // de la conexión vieja y el AUTH de la nueva no se intercalan.
    private static final Object CANDADO_CONEXIONES = new Object();
    private static final Set<String> PERMITIDOS_TRAS_AUTH = Set.of("PING", "FUGA", "AVERIA", "FIN_FUGA");

    private final Socket skCliente;
    private final String ipCliente;
    private DataInputStream flujoEntrada;
    private DataOutputStream flujoSalida;
    private GestorCentral gestorCentral;
    private String idWS = null;   // solo se rellena tras un AUTH correcto

    public HiloServidor(Socket skCliente) {
        this.skCliente = skCliente;
        this.ipCliente = skCliente.getInetAddress().getHostAddress();
    }

    @Override
    public void run() {
        try {
            flujoEntrada = new DataInputStream(skCliente.getInputStream());
            flujoSalida = new DataOutputStream(skCliente.getOutputStream());
            gestorCentral = GestorCentral.getInstance();

            String tramaRecibida = leerSocket();
            while (tramaRecibida != null && !tramaRecibida.equals("exit")) {
                String mensaje;
                try {
                    mensaje = ProtocoloUtil.desempaquetar(tramaRecibida);
                } catch (Exception e) {
                    System.out.println("Trama corrupta o LRC inválido: " + e.getMessage());
                    // B1: una trama que no pasa el LRC también es un mensaje ininteligible de esa WS
                    WM_Central.auditarNoDescifrable(idWS, ipCliente, "Trama de socket corrupta o con LRC inválido");
                    if (idWS != null) WM_Central.falloCifrado(idWS, WM_Central.CANAL_SOCKET, "trama corrupta o LRC inválido");
                    escribirSocket("<NACK>");
                    tramaRecibida = leerSocket();
                    continue;
                }
                if (mensaje == null || mensaje.trim().isEmpty()) {
                    escribirSocket("<NACK>");
                } else if (idWS == null) {
                    atenderAuth(mensaje.trim());
                } else {
                    atenderCifrado(mensaje.trim());
                }
                tramaRecibida = leerSocket();
            }
        } catch (Exception e) {
            System.out.println("Error en el hilo del servidor: " + e.getMessage());
        } finally {
            if (idWS != null) {
                synchronized (CANDADO_CONEXIONES) {
                    if (conexionActiva.remove(idWS, this)) {
                        boolean estabaRegando = gestorCentral.estaRegando(idWS);
                        String operario = gestorCentral.obtenerOperario(idWS);
                        if (estabaRegando) {
                            // Primero se para el riego (con la clave de la WS) y después se marca desconectada
                            WM_Central.pararRiegoPorCaidaMonitor(idWS, operario);
                        }
                        gestorCentral.cambiarEstado(idWS, "DESCONECTADA", null);
                        System.out.println("\n[CENTRAL] Monitor de " + idWS + " desconectado -> Estación marcada como DESCONECTADA.");
                        ApiCentral.registrarEvento("Monitor caído/desconectado: " + idWS + " pasa a DESCONECTADA");
                    }
                }
            }
            cerrarConexion();
        }
    }

    // ------------------------------------------------------------------ 1. Autenticación

    private void atenderAuth(String mensaje) {
        String[] partes = mensaje.split("#");
        String idPedido = (partes.length > 1) ? partes[1].trim() : "?";

        if (!"AUTH".equals(partes[0].trim())) {
            AuditLog.registrar(idPedido, ipCliente, AuditLog.AUTH_FAIL, "Mensaje " + partes[0].trim() + " sin autenticar antes", AuditLog.DENEGADO);
            escribirSocket("<NACK>#AUTH_REQUERIDA");
            return;
        }

        String respuesta;
        HiloServidor anterior = null;
        synchronized (CANDADO_CONEXIONES) {
            respuesta = gestorCentral.procesarPeticion(mensaje);   // <ACK>#clave o <NACK>#motivo
            if (respuesta.startsWith("<ACK>#")) {
                idWS = idPedido;
                anterior = conexionActiva.put(idWS, this);
            }
        }
        if (respuesta.startsWith("<ACK>#")) {
            if (anterior != null && anterior != this) {
                anterior.cerrarConexion();   // el Monitor ha reconectado: la conexión vieja ya no vale
            }
            WM_Central.olvidarFalloCifrado(idWS);   // clave nueva: la racha de mensajes ininteligibles ya no aplica
            boolean manual = mensaje.endsWith("#MANUAL");
            AuditLog.registrar(idWS, ipCliente, AuditLog.AUTH_OK, (manual ? "Re-autenticación manual" : "Autenticación")
                    + " por SSL; clave AES nueva entregada", AuditLog.OK);
            ApiCentral.registrarEvento("🔐 Estación autenticada (TLS + token) y con clave AES nueva: " + idWS);
        } else {
            String motivo = respuesta.contains("#") ? respuesta.substring(respuesta.indexOf('#') + 1) : "DESCONOCIDO";
            AuditLog.registrar(idPedido, ipCliente, AuditLog.AUTH_FAIL, "Autenticación rechazada: " + motivo, AuditLog.DENEGADO);
            ApiCentral.registrarEvento("⛔ Autenticación DENEGADA para " + idPedido + " (" + motivo + ")");
        }
        escribirSocket(respuesta);
    }

    // ------------------------------------------------------------------ 2. Mensajes cifrados (#20)

    private void atenderCifrado(String mensaje) {
        String clave = gestorCentral.obtenerClaveAES(idWS);
        if (clave == null) {
            // D7: la clave se revocó. Se avisa en claro (no hay con qué cifrar) y el Monitor deberá re-autenticarse.
            escribirSocket("<NACK>#REAUTH");
            ApiCentral.registrarEvento("🔑 " + idWS + " intentó hablar con una clave revocada: se le pide re-autenticación");
            return;
        }
        if (!CryptoUtil.esCifrado(mensaje)) {
            WM_Central.auditarNoDescifrable(idWS, ipCliente, "Mensaje en claro después de AUTH (se descarta)");
            WM_Central.falloCifrado(idWS, WM_Central.CANAL_SOCKET, "mensaje en claro");
            escribirSocket("<NACK>");
            return;
        }
        String plano;
        try {
            plano = CryptoUtil.descifrar(clave, mensaje);
        } catch (Exception e) {
            WM_Central.auditarNoDescifrable(idWS, ipCliente, "Mensaje de socket que no se puede descifrar con la clave de la WS");
            WM_Central.falloCifrado(idWS, WM_Central.CANAL_SOCKET, "clave incorrecta");
            escribirSocket("<NACK>");
            return;
        }
        WM_Central.cifradoCorrecto(idWS, WM_Central.CANAL_SOCKET);   // B1: si venía de una racha de fallos, se anuncia la recuperación

        String[] partes = plano.split("#");
        String accion = partes[0].trim();
        String idMensaje = (partes.length > 1) ? partes[1].trim() : "";
        if (!PERMITIDOS_TRAS_AUTH.contains(accion) || !idWS.equals(idMensaje)) {
            AuditLog.registrar(idWS, ipCliente, AuditLog.ERROR, "Mensaje no permitido para esta conexión: " + accion + "#" + idMensaje, AuditLog.DENEGADO);
            escribirCifrado(clave, "<NACK>");
            return;
        }

        String respuesta = gestorCentral.procesarPeticion(plano);
        String[] resp = respuesta.split("#");
        if ("FUGA".equals(accion) || "AVERIA".equals(accion)) {
            AuditLog.registrar(idWS, ipCliente, AuditLog.FUGA, "Avería o fuga detectada por el Monitor", resp[0].trim().equals("<ACK>") ? AuditLog.OK : AuditLog.ERROR);
            if (resp.length > 1 && resp[1].trim().equals("R")) {
                String operario = (resp.length > 2) ? resp[2].trim() : null;
                WM_Central.cortarAguaFuga(idWS, operario);
            } else {
                System.out.println("\n[CENTRAL] ¡FUGA/AVERÍA! en " + idWS + ": estación en ROJO (no había riego en curso).");
                ApiCentral.registrarEvento("¡ALERTA! Fuga reportada en estación " + idWS);
            }
        } else if ("FIN_FUGA".equals(accion)) {
            AuditLog.registrar(idWS, ipCliente, AuditLog.FIN_FUGA, "Contingencia resuelta en la estación", AuditLog.OK);
            WM_Central.notificarRecuperacionEstacion(idWS);
            ApiCentral.registrarEvento("✅ Contingencia resuelta en estación " + idWS);
            System.out.println("\n[CENTRAL] Contingencia resuelta en " + idWS + ".");
        }
        escribirCifrado(clave, resp[0].trim());
    }

    // ------------------------------------------------------------------ E/S

    private String leerSocket() {
        try {
            return flujoEntrada.readUTF();
        } catch (IOException e) {
            return null;   // fin de stream o desconexión del cliente
        }
    }

    private void escribirCifrado(String clave, String texto) {
        try {
            escribirSocket(CryptoUtil.cifrar(clave, texto));
        } catch (Exception e) {
            escribirSocket("<NACK>");
        }
    }

    /** Empaqueta en STX/ETX/LRC y envía. */
    private void escribirSocket(String mensaje) {
        try {
            synchronized (this) {
                flujoSalida.writeUTF(ProtocoloUtil.empaquetar(mensaje));
            }
        } catch (IOException e) {
            System.out.println("Error al escribir en el socket: " + e.getMessage());
        }
    }

    void cerrarConexion() {
        try { if (flujoEntrada != null) flujoEntrada.close(); } catch (IOException ignored) {}
        try { if (flujoSalida != null) flujoSalida.close(); } catch (IOException ignored) {}
        try { if (skCliente != null && !skCliente.isClosed()) skCliente.close(); } catch (IOException ignored) {}
    }
}
