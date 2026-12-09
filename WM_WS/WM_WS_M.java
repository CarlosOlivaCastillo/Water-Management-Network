import java.net.*;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.Scanner;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.net.ssl.SSLException;
import javax.net.ssl.*;

public class WM_WS_M {
    private static volatile boolean enFuga = false;
    private static volatile boolean centralConectada = false;
    private static Socket skCentral = null;
    private static DataOutputStream salidaCentral = null;
    private static DataInputStream entradaCentral = null;
    private static final Object lockCentral = new Object();

    private static String ipCentral;
    private static int puertoCentral;
    private static String idWS;
    private static String ubicacion;
    // Clave AES de la estación (la dará Central al autenticar en la R2, #19). De momento siempre null.
    private static volatile String claveAES = null;

    // --- R2 (#15): alta/baja en WM_Registry por HTTPS y credencial de la estación ---
    private static String ciudad;
    private static String ipRegistry;
    private static int puertoRegistry;
    private static HttpClient clienteHttps = null;       // se crea la primera vez que hace falta
    private static volatile String token = null;         // credencial; se guarda en cred_<ID>.txt
    private static volatile boolean activa = false;      // true = la estación debe estar conectada a Central
    private static volatile boolean autoAlta = false;    // AUTO_ALTA=1: alta y autenticación sin usar el menú

    public static void main(String[] args) {
        if (args.length < 4) {
            System.out.println("Uso: java WM_WS_M <Puerto_Escucha_Engine> <IP_Central> <Puerto_Central> <ID_WS> [Ubicacion] [Ciudad] [IP_Registry] [Puerto_Registry]");
            System.exit(1);
        }

        int puertoEngine = Integer.parseInt(args[0]);
        ipCentral = args[1];
        puertoCentral = Integer.parseInt(args[2]);
        idWS = args[3];
        ubicacion = (args.length >= 5) ? args[4] : "Sector Municipal";

        ciudad = (args.length >= 6) ? args[5] : "Alicante";
        ipRegistry = (args.length >= 7) ? args[6] : ipCentral;          // Registry vive junto a Central
        puertoRegistry = (args.length >= 8) ? Integer.parseInt(args[7]) : 8090;
        String auto = System.getenv("AUTO_ALTA");
        autoAlta = "1".equals(auto) || "true".equalsIgnoreCase(auto);

        // 1. Si ya tenemos credencial de una ejecución anterior, nos autenticamos directamente.
        //    Si no, la estación espera a que el operario la dé de alta desde el menú.
        token = leerCredencial();
        if (token != null) {
            System.out.println("[" + idWS + "] Credencial encontrada en " + ficheroCredencial() + ".");
            autenticar();
        } else if (!autoAlta) {
            System.out.println("[" + idWS + "] Sin credencial: la estación no existe para Central hasta que se dé de alta (opción 1).");
        }
        iniciarMenu();

        // 2. Hilo de vigilancia y reconexión automática con WM_Central
        Thread hiloCentral = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(2500);
                    if (!activa) {
                        // Sin credencial no se intenta conectar. Con AUTO_ALTA el Monitor se registra solo.
                        if (autoAlta && token == null && altaEnRegistry()) {
                            autenticar();
                        }
                        continue;
                    }
                    if (!centralConectada) {
                        conectarConCentral();
                    } else {
                        synchronized (lockCentral) {
                            if (salidaCentral != null && entradaCentral != null) {
                                salidaCentral.writeUTF(ProtocoloUtil.empaquetar("PING#" + idWS));
                                String resp = ProtocoloUtil.desempaquetar(entradaCentral.readUTF());
                                if (resp == null) {
                                    throw new IOException("Sin respuesta de Central");
                                }
                            }
                        }
                    }
                } catch (Exception e) {
                    if (centralConectada) {
                        centralConectada = false;
                        System.out.println("[ERROR] Imposible conectar con WM_Central (conexión perdida). Reintentando reconexión...");
                    }
                    cerrarSocketCentral();
                }
            }
        }, "Hilo-ReconexionCentral");
        hiloCentral.setDaemon(true);
        hiloCentral.start();

        // 3. Levantar el servidor para escuchar al Engine de forma continua
        try (ServerSocket skServidor = new ServerSocket(puertoEngine)) {
            System.out.println("Monitor [" + idWS + "] escuchando al Engine en el puerto " + puertoEngine);

            while (true) {
                System.out.println("Esperando conexión del Engine [" + idWS + "] en el puerto " + puertoEngine + "...");
                Socket skEngine = skServidor.accept();
                System.out.println("Engine [" + idWS + "] conectado al Monitor.");

                iniciarBucleDeSalud(skEngine);

                try { skEngine.close(); } catch (Exception ignored) {}
                System.out.println("Monitor [" + idWS + "] sigue activo a la espera de que el Engine vuelva a conectarse...");
            }
        } catch (Exception e) {
            System.out.println("Error en el servidor del Monitor: " + e.toString());
        }
    }

    private static void conectarConCentral() {
        synchronized (lockCentral) {
            try {
                cerrarSocketCentral();
                SSLContext ctx = TlsUtil.contextoCliente();
                SSLSocket sslSk = (SSLSocket) ctx.getSocketFactory().createSocket();
                sslSk.connect(new InetSocketAddress(ipCentral, puertoCentral), 5000);
                sslSk.startHandshake();
                skCentral = sslSk;
                skCentral.setSoTimeout(3000);
                salidaCentral = new DataOutputStream(skCentral.getOutputStream());
                entradaCentral = new DataInputStream(skCentral.getInputStream());

                // #16 (pendiente): aquí irá AUTH#id#token por SSLSocket y Central devolverá la clave AES.
                if (token == null) {
                    System.out.println("[ERROR] Sin token de Registry. Da de alta la estación primero.");
                    centralConectada = false;
                    cerrarSocketCentral();
                    return;
                }
                String mensajeRegistro = "AUTH#" + idWS + "#" + token;
                salidaCentral.writeUTF(ProtocoloUtil.empaquetar(mensajeRegistro));
                String ackTrama = entradaCentral.readUTF();
                String ack = ProtocoloUtil.desempaquetar(ackTrama);

                if (ack.startsWith("<NACK>")) {
                    System.out.println("[ERROR] Autenticación DENEGADA por WM_Central: " + ack);
                    centralConectada = false;
                    cerrarSocketCentral();
                    return;
                }
                if (ack.startsWith("<ACK>#")) {
                    claveAES = ack.substring("<ACK>#".length()).trim(); // declara private static volatile String claveAES = null; arriba
                }

                centralConectada = true;
                System.out.println("Conexión y autenticación con WM_Central correcta [" + idWS + " - " + ubicacion + "] -> Respuesta: " + ack);

                // Si la estación estaba en fuga cuando cayó Central, re-informar del estado de fuga
                if (enFuga) {
                    salidaCentral.writeUTF(ProtocoloUtil.empaquetar("FUGA#" + idWS));
                    ProtocoloUtil.desempaquetar(entradaCentral.readUTF());
                }
            } catch (Exception e) {
                centralConectada = false;
                cerrarSocketCentral();
                System.out.println("[ERROR] Imposible conectar con WM_Central (" + ipCentral + ":" + puertoCentral + "). Modo autónomo activo.");
            }
        }
    }

    private static void cerrarSocketCentral() {
        try { if (entradaCentral != null) entradaCentral.close(); } catch (Exception ignored) {}
        try { if (salidaCentral != null) salidaCentral.close(); } catch (Exception ignored) {}
        try { if (skCentral != null && !skCentral.isClosed()) skCentral.close(); } catch (Exception ignored) {}
        entradaCentral = null;
        salidaCentral = null;
        skCentral = null;
    }

    private static void iniciarBucleDeSalud(Socket skEngine) {
        try {
            DataOutputStream flujoSalida = new DataOutputStream(skEngine.getOutputStream());
            DataInputStream flujoEntrada = new DataInputStream(skEngine.getInputStream());

            // Handshake (#6): el Monitor le dice al Engine qué estación es (sin respuesta)
            flujoSalida.writeUTF(ProtocoloUtil.empaquetar("HELLO#" + idWS));
            if (claveAES != null) {
                flujoSalida.writeUTF(ProtocoloUtil.empaquetar("KEY#" + claveAES));
            }

            String ultimaRespuesta = null;
            while (true) {
                Thread.sleep(1000);

                String tramaEnvio = ProtocoloUtil.empaquetar("STATUS_CHECK");
                flujoSalida.writeUTF(tramaEnvio);

                String respuestaTrama = flujoEntrada.readUTF();
                String respuesta = ProtocoloUtil.desempaquetar(respuestaTrama);
                // Solo se avisa cuando cambia (antes era una línea por segundo y tapaba el menú)
                if (!respuesta.equals(ultimaRespuesta)) {
                    System.out.println("Engine [" + idWS + "] responde: " + respuesta);
                    ultimaRespuesta = respuesta;
                }

                if (respuesta.equals("KO")) {
                    if (!enFuga) {
                        enFuga = true;
                        reportarFuga();
                    }
                } else if (respuesta.equals("OK")) {
                    if (enFuga) {
                        enFuga = false;
                        reportarRecuperacion();
                    }
                }
            }
        } catch (Exception e) {
            System.out.println("Conexión con Engine [" + idWS + "] perdida. Reportando avería (fuga) a WM_Central...");
            if (!enFuga) {
                enFuga = true;
                reportarFuga();
            }
        }
    }

    private static void reportarFuga() {
        synchronized (lockCentral) {
            if (centralConectada && salidaCentral != null) {
                try {
                    salidaCentral.writeUTF(ProtocoloUtil.empaquetar("FUGA#" + idWS));
                    if (entradaCentral != null) {
                        String resp = ProtocoloUtil.desempaquetar(entradaCentral.readUTF());
                        System.out.println("Avería (fuga) reportada a WM_Central de forma inmediata -> Respuesta: " + resp);
                    }
                } catch (Exception ex) {
                    centralConectada = false;
                    System.out.println("[ERROR] Imposible conectar con WM_Central al reportar fuga: " + ex.getMessage());
                }
            } else {
                System.out.println("[ERROR] Imposible conectar con WM_Central: Avería detectada localmente en [" + idWS + "]. Se notificará al reconectar.");
            }
        }
    }

    private static void reportarRecuperacion() {
        synchronized (lockCentral) {
            if (centralConectada && salidaCentral != null) {
                try {
                    salidaCentral.writeUTF(ProtocoloUtil.empaquetar("FIN_FUGA#" + idWS));
                    if (entradaCentral != null) {
                        String resp = ProtocoloUtil.desempaquetar(entradaCentral.readUTF());
                        System.out.println("Contingencia resuelta notificada a WM_Central [" + idWS + "] -> Respuesta: " + resp);
                    }
                } catch (Exception ex) {
                    centralConectada = false;
                    System.out.println("[ERROR] Imposible conectar con WM_Central al reportar recuperación: " + ex.getMessage());
                }
            } else {
                System.out.println("[ERROR] Imposible conectar con WM_Central: Recuperación registrada localmente en [" + idWS + "].");
            }
        }
    }

    // ======================================================================
    // R2 (#15): menú, alta/baja en WM_Registry por HTTPS y credencial
    // ======================================================================

    /** Hilo de teclado: el operario de la estación decide cuándo darla de alta, de baja o autenticarla. */
    private static void iniciarMenu() {
        Thread hilo = new Thread(() -> {
            Scanner teclado = new Scanner(System.in);
            mostrarMenu();
            while (teclado.hasNextLine()) {
                String opcion = teclado.nextLine().trim();
                switch (opcion) {
                    case "1": altaEnRegistry(); break;
                    case "2": bajaEnRegistry(); break;
                    case "3": autenticar(); break;
                    case "":  break;
                    default:  System.out.println("Opción no válida.");
                }
                mostrarMenu();
            }
        }, "Hilo-Menu");
        hilo.setDaemon(true);
        hilo.start();
    }

    private static void mostrarMenu() {
        System.out.println("\n--- MONITOR " + idWS + " | credencial: " + (token != null ? "sí" : "no")
                + " | Central: " + (centralConectada ? "conectada" : "no conectada") + " ---");
        System.out.println("  1) Alta en Registry   2) Baja en Registry   3) Autenticar / Re-autenticar en Central");
    }

    /** POST /registry/ws. Si va bien, guarda el token (solo se recibe esta vez) en cred_<ID>.txt. */
    private static synchronized boolean altaEnRegistry() {
        if (token != null) {
            System.out.println("[REGISTRY] " + idWS + " ya tiene credencial. Para generar otra: Baja (2) y luego Alta (1).");
            return false;
        }
        String json = "{\"idWS\":\"" + escapar(idWS) + "\",\"ubicacion\":\"" + escapar(ubicacion)
                    + "\",\"ciudad\":\"" + escapar(ciudad) + "\"}";
        HttpResponse<String> r = peticionRegistry("POST", "", json);
        if (r == null) return false;

        if (r.statusCode() == 201) {
            Matcher m = Pattern.compile("\"token\"\\s*:\\s*\"([^\"]+)\"").matcher(r.body());
            if (!m.find()) {
                System.out.println("[REGISTRY] Alta hecha pero la respuesta no trae token: " + r.body());
                return false;
            }
            token = m.group(1);
            guardarCredencial(token);
            System.out.println("[REGISTRY] Alta correcta (201). Credencial guardada en " + ficheroCredencial() + ".");
            return true;
        }
        if (r.statusCode() == 409) {
            autoAlta = false;   // no tiene sentido seguir reintentando
            System.out.println("[REGISTRY] " + idWS + " ya está registrada (409) y aquí no está su credencial. "
                    + "Haz Baja (2) y luego Alta (1) para obtener una nueva.");
            return false;
        }
        System.out.println("[REGISTRY] Alta rechazada (" + r.statusCode() + "): " + r.body());
        return false;
    }

    /** DELETE /registry/ws/{id}. Borra la credencial local y corta la conexión con Central. */
    private static synchronized void bajaEnRegistry() {
        HttpResponse<String> r = peticionRegistry("DELETE", "/" + idWS, null);
        if (r == null) return;

        if (r.statusCode() == 204 || r.statusCode() == 404) {
            autoAlta = false;            // una baja pedida a mano no se deshace sola
            activa = false;
            token = null;
            claveAES = null;
            borrarCredencial();
            synchronized (lockCentral) {
                centralConectada = false;
                cerrarSocketCentral();
            }
            System.out.println(r.statusCode() == 204
                    ? "[REGISTRY] Baja correcta (204). Credencial borrada y conexión con Central cerrada."
                    : "[REGISTRY] " + idWS + " no estaba registrada (404). Credencial local borrada.");
        } else {
            System.out.println("[REGISTRY] Baja rechazada (" + r.statusCode() + "): " + r.body());
        }
    }

    /** Conecta (o reconecta) con Central usando la credencial. Desde aquí el hilo de vigilancia mantiene la conexión. */
    private static void autenticar() {
        if (token == null) {
            System.out.println("[" + idWS + "] No hay credencial: primero da de alta la estación (opción 1).");
            return;
        }
        activa = true;
        conectarConCentral();
    }

    /**
     * Petición HTTPS al Registry. Devuelve null si no se pudo hacer (y ya ha explicado por qué).
     * El certificado del servidor se comprueba contra nuestro truststore: no se desactiva nada.
     */
    private static HttpResponse<String> peticionRegistry(String metodo, String sufijo, String json) {
        String url = "https://" + ipRegistry + ":" + puertoRegistry + "/registry/ws" + sufijo;
        try {
            if (clienteHttps == null) {
                clienteHttps = HttpClient.newBuilder()
                        .sslContext(TlsUtil.contextoCliente())
                        .connectTimeout(Duration.ofSeconds(3))
                        .build();
            }
            HttpRequest.BodyPublisher cuerpo = (json == null)
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8);
            HttpRequest peticion = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofSeconds(5))
                    .header("Content-Type", "application/json; charset=UTF-8")
                    .method(metodo, cuerpo)
                    .build();
            return clienteHttps.send(peticion, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        } catch (SSLException e) {
            System.out.println("[REGISTRY] Conexión HTTPS rechazada: el certificado de " + ipRegistry
                    + " no es de confianza o no vale para esa dirección (" + e.getMessage() + ")");
        } catch (FileNotFoundException e) {
            System.out.println("[REGISTRY] " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            System.out.println("[REGISTRY] No se puede contactar con " + url + " (" + e + ")");
        }
        return null;
    }

    // --- Credencial en disco: cred_<ID>.txt (en DIR_CRED si está definida; si no, en la carpeta actual) ---

    private static Path ficheroCredencial() {
        String dir = System.getenv("DIR_CRED");
        return Paths.get((dir == null || dir.isBlank()) ? "." : dir, "cred_" + idWS + ".txt");
    }

    private static String leerCredencial() {
        try {
            Path f = ficheroCredencial();
            if (!Files.isRegularFile(f)) return null;
            String t = Files.readString(f, StandardCharsets.UTF_8).trim();
            return t.isEmpty() ? null : t;
        } catch (IOException e) {
            System.out.println("[" + idWS + "] No se puede leer la credencial: " + e.getMessage());
            return null;
        }
    }

    private static void guardarCredencial(String t) {
        try {
            Path f = ficheroCredencial();
            Files.writeString(f, t, StandardCharsets.UTF_8);
            try {   // solo el dueño puede leerla (en Windows no hay permisos POSIX: se ignora)
                Files.setPosixFilePermissions(f, PosixFilePermissions.fromString("rw-------"));
            } catch (UnsupportedOperationException ignored) {}
        } catch (IOException e) {
            System.out.println("[" + idWS + "] AVISO: no se pudo guardar la credencial (" + e.getMessage()
                    + "). Sirve hasta que se cierre el Monitor.");
        }
    }

    private static void borrarCredencial() {
        try { Files.deleteIfExists(ficheroCredencial()); } catch (IOException ignored) {}
    }

    private static String escapar(String s) {
        return s == null ? "" : s.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
