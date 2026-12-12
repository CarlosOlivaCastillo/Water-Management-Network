import java.net.Socket;
import java.io.*;

class HiloServidor extends Thread {
    private final Socket skCliente;
    private DataInputStream flujoEntrada;
    private DataOutputStream flujoSalida;
    private GestorCentral gestorCentral;
    private String idWS = null;
    private boolean esMonitor = false;

    public HiloServidor(Socket skCliente) {
        this.skCliente = skCliente;
    }

    @Override
    public void run() {
        try {
            flujoEntrada = new DataInputStream(skCliente.getInputStream());
            flujoSalida = new DataOutputStream(skCliente.getOutputStream());
            gestorCentral = GestorCentral.getInstance();

            String tramaRecibida = leerSocket();

            while (tramaRecibida != null && !tramaRecibida.equals("exit")) {
                try {
                    String accion = null;
                    String mensaje = ProtocoloUtil.desempaquetar(tramaRecibida);
                    if(esMonitor && idWS != null) {
                        String clave = gestorCentral.obtenerClaveAes(idWS);
                        if(clave == null) {
                            escribirSocket(ProtocoloUtil.empaquetar("<NACK>#REAUTH"));
                            tramaRecibida = leerSocket();
                            continue;
                        }
                        if(!CryptoUtil.esCifrado(mensaje)) {
                            escribirSocket(ProtocoloUtil.empaquetar("<NACK>#CIFRADO_INVALIDO"));
                            tramaRecibida = leerSocket();
                            continue;
                        }
                        try {
                            mensaje = CryptoUtil.descifrar(clave, mensaje);
                        } catch (Exception e) {
                            escribirSocket(ProtocoloUtil.empaquetar("<NACK>#REAUTH"));
                            tramaRecibida = leerSocket();
                            continue;
                        }
                    }
                    if (!mensaje.trim().isEmpty()) {
                        String[] partes = mensaje.split("#");
                        accion = partes[0].trim();
                        if (partes.length > 1) {
                            idWS = partes[1].trim();
                        }
                    }
                    String respuesta = gestorCentral.procesarPeticion(mensaje);
                    String[] partes = respuesta.split("#");
                    if ("FUGA".equals(accion) || "AVERIA".equals(accion)) {
                        esMonitor = true;
                        if (partes.length > 1 && partes[1].trim().equals("R")) {
                            String operario = (partes.length > 2) ? partes[2].trim() : null;
                            WM_Central.cortarAguaFuga(idWS, operario);
                        } else {
                            ApiCentral.registrarEvento("¡ALERTA! Fuga reportada en estación " + idWS);
                        }
                    } else if ("FIN_FUGA".equals(accion) && idWS != null) {
                        esMonitor = true;
                        WM_Central.notificarRecuperacionEstacion(idWS);
                        ApiCentral.registrarEvento("✅ Contingencia resuelta en estación " + idWS + " (Vuelve a DISPONIBLE)");
                        System.out.println("\n[CENTRAL] Contingencia resuelta en " + idWS + ". Estación disponible nuevamente.");
                    } else if (("REGISTRO".equals(accion) || "AUTH".equals(accion)) && idWS != null) {
                        if ("<ACK>".equals(partes[0].trim())) {
                            esMonitor = true;
                            ApiCentral.registrarEvento("Estación autenticada y conectada: " + idWS);
                        } else {
                            esMonitor = false;
                            ApiCentral.registrarEvento("⛔ Registro DENEGADO: Estación no registrada (" + idWS + ")");
                        }
                    }
                    String salida = ("AUTH".equals(accion)) ? respuesta : partes[0].trim();
                    escribirSocket(ProtocoloUtil.empaquetar(salida));
                } catch (Exception e) {
                    System.out.println("Trama corrupta o LRC inválido: " + e.getMessage());
                    escribirSocket(ProtocoloUtil.empaquetar("<NACK>"));
                }
                tramaRecibida = leerSocket();
            }

        } catch (Exception e) {
            System.out.println("Error en el hilo del servidor: " + e.getMessage());
        } finally {
            if (esMonitor && idWS != null) {
                boolean estabaRegando = gestorCentral.estaRegando(idWS);
                String operario = gestorCentral.obtenerOperario(idWS);
                // gestorCentral.actualizarEstado(idWS, "DESCONECTADA");
                gestorCentral.cambiarEstado(idWS, "DESCONECTADA", null);
                if (estabaRegando) {
                    WM_Central.pararRiegoPorCaidaMonitor(idWS, operario);
                }
                System.out.println("\n[CENTRAL] Monitor de " + idWS + " desconectado -> Estación marcada como DESCONECTADA.");
                ApiCentral.registrarEvento("Monitor caído/desconectado: " + idWS + " pasa a DESCONECTADA");
            }
            cerrarConexion();
        }
    }

    private String leerSocket() {
        String mensaje = null;
        try {
            mensaje = flujoEntrada.readUTF();
        } catch (IOException e) {
            // Fin de stream o desconexión del cliente
        }
        return mensaje;
    }

    private void escribirSocket(String mensaje) {
        try {
            flujoSalida.writeUTF(mensaje);
        } catch (IOException e) {
            System.out.println("Error al escribir en el socket: " + e.getMessage());
        }
    }

    private void cerrarConexion() {
        try {
            if (flujoEntrada != null) flujoEntrada.close();
            if (flujoSalida != null) flujoSalida.close();
            if (skCliente != null && !skCliente.isClosed()) skCliente.close();
        } catch (IOException e) {
            System.out.println("Error al cerrar la conexión: " + e.getMessage());
        }
    }
}
