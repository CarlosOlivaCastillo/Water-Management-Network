import java.net.*;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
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
    // Clave AES de la estación: la da Central en cada AUTH (#16). Cifra el socket con Central (#20) y,
    // pasada al Engine con KEY#, el canal Kafka (#19). null = sin autenticar o revocada.
    private static volatile String claveAES = null;

    // --- R2 (#15): alta/baja en WM_Registry por HTTPS y credencial de la estación ---
    private static String ciudad;
    private static String ipRegistry;
    private static int puertoRegistry;
    private static HttpClient clienteHttps = null;       // se crea la primera vez que hace falta
    private static volatile String token = null;         // credencial; se guarda en cred_<ID>.txt
    private static volatile boolean activa = false;      // true = la estación debe estar conectada a Central
    private static volatile boolean autoAlta = false;    // AUTO_ALTA=1: alta y autenticación sin usar el menú
    // Canal con el Engine (bucle de salud): permite pasarle KEY#/KEY_REVOKED en cuanto cambia la clave
    private static final Object lockEngine = new Object();
    private static DataOutputStream salidaEngine = null;
    private static String claveEnEngine = null;   // la última clave que tiene el Engine

    // --- B3/B4: API del Registry autenticada y tokens con caducidad ---
    private static String apiKeyRegistry = null;          // REGISTRY_API_KEY: clave de alta (cabecera X-Api-Key)
    private static volatile Long tokenExpira = null;      // caducidad del token (epoch ms); null = no caduca o no se sabe
    // --- B1/B7: avisos de error y de restauración (solo cuando cambia la situación) ---
    private static volatile boolean registryCaido = false;   // el último intento con el Registry no tuvo respuesta
    private static volatile boolean centralPerdida = false;  // se perdió (o no se pudo abrir) la conexión con Central
    private static final DateTimeFormatter FORMATO_FECHA = DateTimeFormatter.ofPattern("dd/MM/yyyy HH:mm");
    // H1/H3: el token en memoria es bueno pero no se pudo escribir en disco: el hilo de vigilancia reintenta guardarlo
    private static volatile boolean credencialSinGuardar = false;
    // H2/H4: ya se avisó de que la renovación automática falla por algo pasajero (no repetir cada 2,5 s)
    private static volatile boolean avisoRenovacionPendiente = false;

    /** H2/H4: resultado de renovar. TRANSITORIO = Registry sin respuesta o 5xx: se puede reintentar. */
    private enum Renovacion { OK, TRANSITORIO, RECHAZADO }

    /** H5: HECHO = ya se gestionó; CADUCADO = hay que renovar; REINTENTAR = CRED_INVALIDA con un token ya sustituido. */
    private enum ResultadoAuth { HECHO, CADUCADO, REINTENTAR }

    /**
     * B1: Central contesta algo que no se entiende (trama con LRC mal, respuesta que no se descifra con
     * nuestra clave, o "<NACK>" en claro a un mensaje cifrado = no ha podido descifrarlo). No es un fallo de red:
     * la conexión está viva pero las claves no casan. Se corta y el AUTH siguiente trae una clave nueva.
     */
    private static class MensajesIninteligibles extends IOException {
        MensajesIninteligibles(String detalle) { super(detalle); }
    }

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
        String clave = System.getenv("REGISTRY_API_KEY");
        apiKeyRegistry = (clave == null || clave.isBlank()) ? null : clave.trim();
        if (apiKeyRegistry == null) {
            System.out.println("[REGISTRY] AVISO: REGISTRY_API_KEY no está definida: el alta solo funcionará si el Registry no exige clave de alta.");
        }

        // 1. Si ya tenemos credencial de una ejecución anterior, nos autenticamos directamente.
        //    Si no, la estación espera a que el operario la dé de alta desde el menú.
        token = leerCredencial();
        tokenExpira = leerCaducidad();
        if (token != null) {
            System.out.println("[" + idWS + "] Credencial encontrada en " + ficheroCredencial() + " (" + descripcionCaducidad() + ").");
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
                    if (credencialSinGuardar) reintentarGuardarCredencial();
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
                                pedirCentral("PING#" + idWS);   // cifrado (#20); si la clave se revocó, gestiona el REAUTH
                            }
                        }
                    }
                } catch (MensajesIninteligibles e) {
                    // B1: ya avisado en pedirCentral. Se corta para que el siguiente AUTH traiga una clave nueva
                    centralConectada = false;
                    centralPerdida = true;
                    cerrarSocketCentral();
                } catch (Exception e) {
                    if (centralConectada) {
                        centralConectada = false;
                        System.out.println("[ERROR] Imposible conectar con WM_Central (conexión perdida). Reintentando reconexión...");
                    }
                    centralPerdida = true;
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
        conectarConCentral(false);
    }

    /** manual = lo pide el operario con la opción 3: es lo único que levanta una revocación (D7). */
    private static void conectarConCentral(boolean manual) {
        if (auth(manual) != ResultadoAuth.CADUCADO) return;
        // B3: token caducado. No es una revocación (D7 no aplica): se renueva solo y se repite el AUTH.
        // Se hace FUERA de lockCentral: renovarToken() es synchronized y la baja coge esos dos candados en el otro orden.
        // H2/H4: el aviso se da una vez; si el Registry sigue sin responder, el hilo de vigilancia reintenta en silencio.
        boolean avisar = manual || !avisoRenovacionPendiente;
        if (avisar) System.out.println("[SEGURIDAD] Token caducado: renovándolo en WM_Registry...");
        Renovacion ren = renovarToken(avisar);
        if (ren == Renovacion.TRANSITORIO) {
            // Fallo pasajero: la estación sigue activa y el hilo de vigilancia lo vuelve a intentar en la siguiente vuelta
            centralConectada = false;
            if (avisar) {
                avisoRenovacionPendiente = true;
                System.out.println("[ERROR] No se ha podido renovar el token caducado por un fallo pasajero del Registry:"
                        + " se reintentará automáticamente cada pocos segundos (sin repetir este aviso).");
            }
            return;
        }
        avisoRenovacionPendiente = false;
        if (ren == Renovacion.RECHAZADO) {
            activa = false;   // rechazo definitivo (401/403/404): reintentar no arreglaría nada
            System.out.println("[ERROR] No se ha podido renovar el token caducado: la estación no se conecta a WM_Central."
                    + " " + textoBajaAlta() + " Después autentica con la 3.");
            return;
        }
        if (auth(manual) == ResultadoAuth.CADUCADO) {   // un solo reintento: no se entra en bucle
            activa = false;
            System.out.println("[ERROR] WM_Central sigue viendo caducado el token recién renovado (¿relojes desajustados?)."
                    + " La estación no se conecta.");
        }
    }

    /**
     * H5: AUTH con un reintento si Central dice CRED_INVALIDA pero el token ya se había renovado entre medias
     * (opción 4 a la vez que el hilo de vigilancia): ese rechazo es del token viejo, no de la credencial actual.
     */
    private static ResultadoAuth auth(boolean manual) {
        ResultadoAuth res = intentarAuth(manual, true);
        if (res == ResultadoAuth.REINTENTAR) {
            System.out.println("[SEGURIDAD] El token cambió mientras se autenticaba: se repite el AUTH con el token nuevo.");
            res = intentarAuth(manual, false);
        }
        return res;
    }

    /**
     * AUTH por el socket TLS. Devuelve CADUCADO si Central responde <NACK>#TOKEN_CADUCADO (el que llama lo renueva),
     * REINTENTAR si responde CRED_INVALIDA a un token que ya no es el actual (H5, solo con puedeReintentar);
     * en el resto de casos ya ha hecho lo que tocaba y devuelve HECHO.
     */
    private static ResultadoAuth intentarAuth(boolean manual, boolean puedeReintentar) {
        synchronized (lockCentral) {
            String tokenUsado = token;   // H5: para saber luego si el rechazo era de un token ya sustituido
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

                // #16: AUTH#id#token por el socket TLS; Central devuelve la clave AES de la estación
                if (tokenUsado == null) {
                    System.out.println("[ERROR] Sin token de Registry. Da de alta la estación primero.");
                    centralConectada = false;
                    cerrarSocketCentral();
                    return ResultadoAuth.HECHO;
                }
                String mensajeRegistro = "AUTH#" + idWS + "#" + tokenUsado + (manual ? "#MANUAL" : "");
                salidaCentral.writeUTF(ProtocoloUtil.empaquetar(mensajeRegistro));
                String ackTrama = entradaCentral.readUTF();
                String ack;
                try {
                    ack = ProtocoloUtil.desempaquetar(ackTrama);
                } catch (Exception e) {
                    // B1: hay conexión, pero la respuesta llega corrupta (STX/ETX/LRC): no es un fallo de red
                    avisarIninteligible("respuesta al AUTH con trama no válida: " + e.getMessage());
                    centralConectada = false;
                    centralPerdida = true;
                    cerrarSocketCentral();
                    return ResultadoAuth.HECHO;
                }

                if (ack.startsWith("<NACK>")) {
                    centralConectada = false;
                    cerrarSocketCentral();
                    if (ack.equals("<NACK>")) {
                        // Sin motivo = Central no ha podido leer nuestra trama de AUTH
                        centralPerdida = true;
                        avisarIninteligible("WM_Central no entiende nuestra trama de AUTH y responde <NACK>");
                    } else if (ack.contains("TOKEN_CADUCADO")) {
                        return ResultadoAuth.CADUCADO;   // B3: lo renueva conectarConCentral, fuera del candado
                    } else if (ack.contains("REVOCADA")) {
                        // D7: una WS revocada no vuelve sola; solo con la opción 3
                        claveRevocada(claveAES);
                    } else if (puedeReintentar && ack.contains("CRED_INVALIDA") && token != null && !token.equals(tokenUsado)) {
                        return ResultadoAuth.REINTENTAR;   // H5: se renovó mientras tanto; el rechazo es del token viejo
                    } else if (ack.contains("CRED_INVALIDA") || ack.contains("NO_REGISTRADA")) {
                        activa = false;   // no tiene sentido reintentar cada 2,5 s con una credencial que no vale
                        System.out.println("[ERROR] Autenticación DENEGADA por WM_Central: " + ack
                                + ". Revisa la credencial: " + textoBajaAlta() + " Luego Autenticar (3).");
                    } else {
                        System.out.println("[ERROR] Autenticación DENEGADA por WM_Central: " + ack);
                    }
                    return ResultadoAuth.HECHO;
                }
                if (!ack.startsWith("<ACK>#")) {
                    System.out.println("[ERROR] Respuesta inesperada de WM_Central a AUTH.");
                    centralConectada = false;
                    cerrarSocketCentral();
                    return ResultadoAuth.HECHO;
                }
                // La clave nueva sustituye a la anterior y se le pasa al Engine en el acto (KEY#)
                claveAES = ack.substring("<ACK>#".length()).trim();
                sincronizarClaveEngine();

                activa = true;   // se marca aquí, con el lock y tras el ACK: no lo puede pisar un REAUTH viejo
                centralConectada = true;
                avisoRenovacionPendiente = false;
                // Nunca se imprime la clave: solo que ha llegado
                System.out.println("Conexión TLS y autenticación con WM_Central correcta [" + idWS + " - " + ubicacion + "] -> <ACK> (clave AES nueva recibida)");
                if (centralPerdida) {   // B7: mensaje de restauración
                    centralPerdida = false;
                    System.out.println("[CENTRAL] Conexión con WM_Central restablecida");
                }

                // Si la estación estaba en fuga cuando cayó Central, re-informar del estado de fuga
                if (enFuga) {
                    pedirCentral("FUGA#" + idWS);
                }
            } catch (MensajesIninteligibles e) {
                // B1: ya avisado en pedirCentral; el hilo de vigilancia vuelve a autenticar con clave nueva
                centralConectada = false;
                centralPerdida = true;
                cerrarSocketCentral();
            } catch (Exception e) {
                centralConectada = false;
                centralPerdida = true;
                cerrarSocketCentral();
                System.out.println("[ERROR] Imposible conectar con WM_Central (" + ipCentral + ":" + puertoCentral + "). Modo autónomo activo.");
            }
            return ResultadoAuth.HECHO;
        }
    }

    /** B1: aviso de la rúbrica "Unintelligible messages with WM_Central", distinto del fallo de red. */
    private static void avisarIninteligible(String detalle) {
        System.out.println("[ERROR] Mensajes ininteligibles con WM_Central (" + detalle + ")");
    }

    private static MensajesIninteligibles ininteligible(String detalle) {
        avisarIninteligible(detalle);
        return new MensajesIninteligibles(detalle);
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
            synchronized (lockEngine) {
                flujoSalida.writeUTF(ProtocoloUtil.empaquetar("HELLO#" + idWS));
                salidaEngine = flujoSalida;
                claveEnEngine = null;   // Engine recién conectado: todavía no tiene clave
            }

            String ultimaRespuesta = null;
            while (true) {
                // #19/#20: si la clave ha cambiado (AUTH nuevo) o se ha revocado, se le dice al Engine (D6)
                sincronizarClaveEngine();
                Thread.sleep(1000);

                synchronized (lockEngine) {
                    flujoSalida.writeUTF(ProtocoloUtil.empaquetar("STATUS_CHECK"));
                }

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
            synchronized (lockEngine) {
                salidaEngine = null;
            }
            System.out.println("Conexión con Engine [" + idWS + "] perdida. Reportando avería (fuga) a WM_Central...");
            if (!enFuga) {
                enFuga = true;
                reportarFuga();
            }
        }
    }

    private static void reportarFuga() {
        synchronized (lockCentral) {
            if (centralConectada && salidaCentral != null && claveAES != null) {
                try {
                    String resp = pedirCentral("FUGA#" + idWS);
                    if (resp != null) {
                        System.out.println("Avería (fuga) reportada a WM_Central de forma inmediata -> Respuesta: " + resp);
                    }
                } catch (Exception ex) {
                    centralConectada = false;
                    centralPerdida = true;
                    if (!(ex instanceof MensajesIninteligibles)) {   // el ininteligible ya se ha avisado (B1)
                        System.out.println("[ERROR] Imposible conectar con WM_Central al reportar fuga: " + ex.getMessage());
                    }
                }
            } else {
                System.out.println("[ERROR] Imposible conectar con WM_Central: Avería detectada localmente en [" + idWS + "]. Se notificará al reconectar.");
            }
        }
    }

    private static void reportarRecuperacion() {
        synchronized (lockCentral) {
            if (centralConectada && salidaCentral != null && claveAES != null) {
                try {
                    String resp = pedirCentral("FIN_FUGA#" + idWS);
                    if (resp != null) {
                        System.out.println("Contingencia resuelta notificada a WM_Central [" + idWS + "] -> Respuesta: " + resp);
                    }
                } catch (Exception ex) {
                    centralConectada = false;
                    centralPerdida = true;
                    if (!(ex instanceof MensajesIninteligibles)) {
                        System.out.println("[ERROR] Imposible conectar con WM_Central al reportar recuperación: " + ex.getMessage());
                    }
                }
            } else {
                System.out.println("[ERROR] Imposible conectar con WM_Central: Recuperación registrada localmente en [" + idWS + "].");
            }
        }
    }

    /**
     * #20: envía un mensaje a Central cifrado con la clave de la WS (ENC#... dentro de la trama STX/ETX/LRC)
     * y devuelve la respuesta descifrada. Hay que llamarlo con lockCentral cogido.
     * Si Central contesta <NACK>#REAUTH (clave revocada, D7) lo gestiona y devuelve null.
     * B1: un fallo de lectura es de red (IOException); una respuesta que llega pero no se entiende lanza
     * MensajesIninteligibles (ya avisada por consola).
     */
    private static String pedirCentral(String plano) throws Exception {
        String clave = claveAES;
        if (clave == null) throw new IOException("Sin clave AES: hay que autenticarse");
        salidaCentral.writeUTF(ProtocoloUtil.empaquetar(CryptoUtil.cifrar(clave, plano)));
        String trama = entradaCentral.readUTF();   // aquí sí: si falla, es la red
        String resp;
        try {
            resp = ProtocoloUtil.desempaquetar(trama);
        } catch (Exception e) {
            throw ininteligible("trama de respuesta no válida: " + e.getMessage());
        }
        if (resp == null) throw new IOException("Sin respuesta de Central");
        if (resp.startsWith("<NACK>#REAUTH")) {
            claveRevocada(clave);
            return null;
        }
        if (CryptoUtil.esCifrado(resp)) {
            try {
                return CryptoUtil.descifrar(clave, resp);
            } catch (Exception e) {
                throw ininteligible("la respuesta no se puede descifrar con la clave de " + idWS);
            }
        }
        if (resp.equals("<NACK>")) {
            // HiloServidor responde <NACK> en claro cuando no puede descifrar lo que le mandamos
            throw ininteligible("WM_Central no puede descifrar nuestros mensajes y responde <NACK> en claro");
        }
        return resp;
    }

    /**
     * Central ha revocado la clave: se le quita al Engine (KEY_REVOKED) y se espera a que el operario
     * re-autentique. claveVieja = la clave con la que se habló; si mientras tanto ya hay otra (el operario
     * acaba de re-autenticar), este aviso es viejo y se ignora.
     */
    private static void claveRevocada(String claveVieja) {
        if (claveAES != null && !claveAES.equals(claveVieja)) return;
        claveAES = null;
        sincronizarClaveEngine();   // KEY_REVOKED al Engine en el acto
        activa = false;    // no se re-autentica sola: lo decide el operario con la opción 3
        System.out.println("\n[SEGURIDAD] Central ha REVOCADO la clave de " + idWS + ": la estación queda FUERA DE SERVICIO.");
        System.out.println("            Re-autentícate con la opción 3 del menú para obtener una clave nueva.");
    }

    /** D6: pasa al Engine la clave actual (KEY#) o su anulación (KEY_REVOKED) si ha cambiado. */
    private static void sincronizarClaveEngine() {
        synchronized (lockEngine) {
            String clave = claveAES;
            if (salidaEngine == null || java.util.Objects.equals(clave, claveEnEngine)) return;
            try {
                salidaEngine.writeUTF(ProtocoloUtil.empaquetar(clave != null ? "KEY#" + clave : "KEY_REVOKED"));
                claveEnEngine = clave;
            } catch (IOException e) {
                // El bucle de salud detectará la caída del Engine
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
                    case "3": autenticar(true); break;
                    case "4": renovarToken(true); break;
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
        System.out.println("\n--- MONITOR " + idWS + " | credencial: " + (token != null ? "sí (" + descripcionCaducidad()
                + (credencialSinGuardar ? ", SIN GUARDAR EN DISCO" : "") + ")" : "no")
                + " | Central: " + (!centralConectada ? "no conectada" : (claveAES != null ? "conectada (clave AES)" : "clave REVOCADA")) + " ---");
        System.out.println("  1) Alta en Registry   2) Baja en Registry   3) Autenticar / Re-autenticar en Central   4) Renovar token");
    }

    /** B3: texto de la caducidad del token para el menú y los avisos. */
    private static String descripcionCaducidad() {
        Long exp = tokenExpira;
        if (exp == null) return "sin caducidad conocida";
        String fecha = FORMATO_FECHA.format(Instant.ofEpochMilli(exp).atZone(ZoneId.systemDefault()));
        return (System.currentTimeMillis() > exp ? "token CADUCADO desde " : "token caduca el ") + fecha;
    }

    /** POST /registry/ws con la clave de alta (B4). Si va bien, guarda el token (solo se recibe esta vez) y su caducidad. */
    private static synchronized boolean altaEnRegistry() {
        if (token != null) {
            System.out.println("[REGISTRY] " + idWS + " ya tiene credencial. Para generar otra: Baja (2) y luego Alta (1).");
            return false;
        }
        String json = "{\"idWS\":\"" + escapar(idWS) + "\",\"ubicacion\":\"" + escapar(ubicacion)
                    + "\",\"ciudad\":\"" + escapar(ciudad) + "\"}";
        HttpResponse<String> r = peticionRegistry("POST", "", json, "X-Api-Key", apiKeyRegistry);
        if (r == null) return false;

        if (r.statusCode() == 201) {
            String nuevo = tokenDe(r.body());
            if (nuevo == null) {
                System.out.println("[REGISTRY] Alta hecha pero la respuesta no trae token: " + r.body());
                return false;
            }
            token = nuevo;
            tokenExpira = expiraDe(r.body());
            if (guardarCredencialONotificar(token, tokenExpira, "Alta correcta (201)")) {
                System.out.println("[REGISTRY] Alta correcta (201). Credencial guardada en " + ficheroCredencial()
                        + " (" + descripcionCaducidad() + ").");
            }
            return true;   // el token en memoria vale: se puede autenticar aunque no se haya podido guardar
        }
        if (r.statusCode() == 401) {
            autoAlta = false;   // con una clave de alta mala no tiene sentido reintentar cada 2,5 s
            System.out.println("[REGISTRY] Alta rechazada (401): la clave de alta (variable REGISTRY_API_KEY) "
                    + (apiKeyRegistry == null ? "no está definida en este Monitor" : "no coincide con la del Registry") + ".");
            return false;
        }
        if (r.statusCode() == 409) {
            autoAlta = false;   // no tiene sentido seguir reintentando
            System.out.println("[REGISTRY] " + idWS + " ya está registrada (409) y aquí no está su credencial. "
                    + (apiKeyRegistry != null
                        ? "Haz Baja (2) (va con la clave REGISTRY_API_KEY) y luego Alta (1)."
                        : "Para la baja hace falta su token o la clave REGISTRY_API_KEY: define REGISTRY_API_KEY en este Monitor, y luego Baja (2) y Alta (1)."));
            return false;
        }
        System.out.println("[REGISTRY] Alta rechazada (" + r.statusCode() + "): " + r.body());
        return false;
    }

    /**
     * B3: POST /registry/ws/{id}/token con el token actual (aunque haya caducado). El Registry devuelve
     * uno nuevo con caducidad nueva; el anterior deja de valer.
     * H2/H4: OK = renovado (en memoria; si no se pudo guardar ya se ha avisado), TRANSITORIO = sin respuesta o 5xx
     * (se puede reintentar), RECHAZADO = 401/403/404 u otra respuesta que reintentar no arregla.
     * avisar = false: reintento automático ya avisado; no se repiten los mensajes de fallo pasajero.
     */
    private static synchronized Renovacion renovarToken(boolean avisar) {
        if (token == null) {
            System.out.println("[REGISTRY] No hay credencial que renovar: primero da de alta la estación (opción 1).");
            return Renovacion.RECHAZADO;
        }
        HttpResponse<String> r = peticionRegistry("POST", "/" + idWS + "/token", null, "Authorization", "Bearer " + token);
        if (r == null) {
            // H1/H3: la petición pudo llegar y la respuesta perderse: entonces el token guardado ya no vale
            if (avisar) {
                System.out.println("[REGISTRY] Renovación sin respuesta: no se sabe si el Registry llegó a renovar el token; "
                        + "si la autenticación falla, haz Baja (2) y Alta (1).");
            }
            return Renovacion.TRANSITORIO;
        }

        if (r.statusCode() == 200) {
            String nuevo = tokenDe(r.body());
            if (nuevo == null) {
                // El Registry ya ha cambiado el token y no sabemos el nuevo: el guardado no vale
                System.out.println("[REGISTRY] Renovación hecha pero la respuesta no trae token: " + r.body()
                        + ". " + textoBajaAlta());
                return Renovacion.RECHAZADO;
            }
            token = nuevo;
            tokenExpira = expiraDe(r.body());
            if (guardarCredencialONotificar(token, tokenExpira, "Token renovado (200)")) {
                System.out.println("[REGISTRY] Token renovado (200) y guardado en " + ficheroCredencial()
                        + " (" + descripcionCaducidad() + ").");
            }
            return Renovacion.OK;
        }
        if (r.statusCode() >= 500) {
            if (avisar) System.out.println("[REGISTRY] Renovación fallida (" + r.statusCode() + ", error del Registry): se puede reintentar.");
            return Renovacion.TRANSITORIO;
        }
        if (r.statusCode() == 404) {
            System.out.println("[REGISTRY] " + idWS + " no existe en el Registry (404): hay que darla de alta (opción 1).");
        } else if (r.statusCode() == 401 || r.statusCode() == 403) {
            System.out.println("[REGISTRY] Renovación rechazada (" + r.statusCode() + "): el Registry no acepta el token guardado. "
                    + textoBajaAlta());
        } else {
            System.out.println("[REGISTRY] Renovación rechazada (" + r.statusCode() + "): " + r.body());
        }
        return Renovacion.RECHAZADO;
    }

    /** H1/H3: qué hacer cuando el token ya no vale; solo promete la baja si este Monitor puede pedirla. */
    private static String textoBajaAlta() {
        return apiKeyRegistry != null
                ? "Haz Baja (2) y Alta (1) para obtener uno nuevo (la baja va también con la clave REGISTRY_API_KEY)."
                : "Sin un token válido la baja exige la clave REGISTRY_API_KEY: defínela en este Monitor y haz Baja (2) y Alta (1).";
    }

    /**
     * DELETE /registry/ws/{id} con Bearer (B4) y, si la hay, la X-Api-Key de administración: así la baja sale
     * aunque el token guardado ya no valga (renovación perdida). Borra la credencial local y corta con Central.
     */
    private static synchronized void bajaEnRegistry() {
        if (token == null && apiKeyRegistry == null) {
            // B4: el Registry solo da de baja con el token de ESA estación o con la clave de administración
            System.out.println("[REGISTRY] Sin credencial local ni REGISTRY_API_KEY: no se puede pedir la baja "
                    + "(el Registry exige el token de la estación o la clave de administración).");
            return;
        }
        HttpResponse<String> r = peticionRegistry("DELETE", "/" + idWS, null,
                "Authorization", token != null ? "Bearer " + token : null,
                "X-Api-Key", apiKeyRegistry);
        if (r == null) return;

        if (r.statusCode() == 204 || r.statusCode() == 404) {
            autoAlta = false;            // una baja pedida a mano no se deshace sola
            activa = false;
            token = null;
            tokenExpira = null;
            claveAES = null;
            credencialSinGuardar = false;
            borrarCredencial();
            synchronized (lockCentral) {
                centralConectada = false;
                cerrarSocketCentral();
            }
            System.out.println(r.statusCode() == 204
                    ? "[REGISTRY] Baja correcta (204). Credencial borrada y conexión con Central cerrada."
                    : "[REGISTRY] " + idWS + " no estaba registrada (404). Credencial local borrada.");
        } else if (r.statusCode() == 401 || r.statusCode() == 403) {
            System.out.println("[REGISTRY] Baja rechazada (" + r.statusCode() + "): el Registry no acepta "
                    + (token != null ? "el token guardado de " + idWS : "la petición sin token")
                    + (apiKeyRegistry != null ? " ni la clave REGISTRY_API_KEY de este Monitor." : " (y este Monitor no tiene REGISTRY_API_KEY)."));
        } else {
            System.out.println("[REGISTRY] Baja rechazada (" + r.statusCode() + "): " + r.body());
        }
    }

    /** Conecta (o reconecta) con Central usando la credencial. Desde aquí el hilo de vigilancia mantiene la conexión. */
    private static void autenticar() {
        autenticar(false);
    }

    /** manual = opción 3 del menú: además de reconectar, puede levantar una revocación (D7). */
    private static void autenticar(boolean manual) {
        if (token == null) {
            System.out.println("[" + idWS + "] No hay credencial: primero da de alta la estación (opción 1).");
            return;
        }
        activa = true;   // para que el hilo de vigilancia reintente si Central no está
        conectarConCentral(manual);
    }

    /**
     * Petición HTTPS al Registry. Devuelve null si no se pudo hacer (y ya ha explicado por qué).
     * El certificado del servidor se comprueba contra nuestro truststore: no se desactiva nada.
     * B4: cabeceras = pares nombre, valor con la autenticación (X-Api-Key y/o Authorization: Bearer); valor null = no se manda.
     */
    private static HttpResponse<String> peticionRegistry(String metodo, String sufijo, String json, String... cabeceras) {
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
            HttpRequest.Builder peticion = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofSeconds(5))
                    .header("Content-Type", "application/json; charset=UTF-8")
                    .method(metodo, cuerpo);
            for (int i = 0; i + 1 < cabeceras.length; i += 2) {
                if (cabeceras[i] != null && cabeceras[i + 1] != null) peticion.header(cabeceras[i], cabeceras[i + 1]);
            }
            HttpResponse<String> r = clienteHttps.send(peticion.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (registryCaido) {   // B7: mensaje de restauración en la primera respuesta tras un fallo
                registryCaido = false;
                System.out.println("[REGISTRY] WM_Registry disponible de nuevo");
            }
            return r;
        } catch (SSLException e) {
            System.out.println("[REGISTRY] Conexión HTTPS rechazada: el certificado de " + ipRegistry
                    + " no es de confianza o no vale para esa dirección (" + e.getMessage() + ")");
        } catch (FileNotFoundException e) {
            System.out.println("[REGISTRY] " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException e) {
            // B1: conexión rechazada, sin respuesta a tiempo o cortada: el mensaje de la rúbrica, sin la traza
            registryCaido = true;
            System.out.println("[ERROR] WM_Registry no responde (" + ipRegistry + ":" + puertoRegistry + ")");
        } catch (Exception e) {
            System.out.println("[REGISTRY] No se puede contactar con " + url + " (" + e + ")");
        }
        return null;
    }

    /** "token" de una respuesta JSON del Registry, o null. */
    private static String tokenDe(String json) {
        Matcher m = Pattern.compile("\"token\"\\s*:\\s*\"([^\"]+)\"").matcher(json == null ? "" : json);
        return m.find() ? m.group(1) : null;
    }

    /** "expira" (epoch ms) de una respuesta JSON del Registry; null si viene null o no viene (no caduca). */
    private static Long expiraDe(String json) {
        Matcher m = Pattern.compile("\"expira\"\\s*:\\s*(\\d+)").matcher(json == null ? "" : json);
        return m.find() ? Long.valueOf(m.group(1)) : null;
    }

    // --- Credencial en disco: cred_<ID>.txt (en DIR_CRED si está definida; si no, en la carpeta actual) ---
    // B3: la caducidad va aparte, en cred_<ID>_expira.txt, para que cred_<ID>.txt siga siendo SOLO el token
    // (lo leen así las pruebas y los ficheros de antes). Si falta, se trata como "sin caducidad conocida".

    private static Path ficheroCredencial() {
        return Paths.get(dirCredencial(), "cred_" + idWS + ".txt");
    }

    private static Path ficheroCaducidad() {
        return Paths.get(dirCredencial(), "cred_" + idWS + "_expira.txt");
    }

    private static String dirCredencial() {
        String dir = System.getenv("DIR_CRED");
        return (dir == null || dir.isBlank()) ? "." : dir;
    }

    private static String leerCredencial() {
        try {
            Path f = ficheroCredencial();
            if (!Files.isRegularFile(f)) return null;
            String t = Files.readString(f, StandardCharsets.UTF_8).trim();
            int salto = t.indexOf('\n');   // por si alguien la guardó con más líneas: el token es la primera
            if (salto >= 0) t = t.substring(0, salto).trim();
            return t.isEmpty() ? null : t;
        } catch (IOException e) {
            System.out.println("[" + idWS + "] No se puede leer la credencial: " + e.getMessage());
            return null;
        }
    }

    private static Long leerCaducidad() {
        try {
            Path f = ficheroCaducidad();
            if (!Files.isRegularFile(f)) return null;
            String t = Files.readString(f, StandardCharsets.UTF_8).trim();
            return t.isEmpty() ? null : Long.valueOf(t);
        } catch (IOException | NumberFormatException e) {
            return null;   // no es crítico: Central es quien decide si ha caducado
        }
    }

    /**
     * H1/H3: guarda la credencial y, si no puede, lo avisa a lo grande y deja al hilo de vigilancia reintentándolo.
     * Tras un 200/201 el token anterior ya no vale: perder el nuevo al cerrar el Monitor deja la estación sin acceso.
     */
    private static boolean guardarCredencialONotificar(String t, Long expira, String que) {
        try {
            guardarCredencial(t, expira);
            credencialSinGuardar = false;
            return true;
        } catch (IOException e) {
            credencialSinGuardar = true;
            String raya = "!".repeat(100);
            System.out.println(raya);
            System.out.println("!!! [" + idWS + "] " + que + " PERO NO SE HA PODIDO GUARDAR LA CREDENCIAL en " + ficheroCredencial());
            System.out.println("!!! Motivo: " + e);
            System.out.println("!!! El token nuevo SOLO está en memoria y el que hubiera en disco YA NO VALE.");
            System.out.println("!!! NO CIERRES este Monitor: se reintenta guardar cada pocos segundos y se avisará al conseguirlo.");
            System.out.println("!!! Si se cierra antes, haz Baja (2) y Alta (1) (la baja necesitará REGISTRY_API_KEY).");
            System.out.println(raya);
            return false;
        }
    }

    /** H1/H3: lo llama el hilo de vigilancia mientras haya una credencial sin guardar. */
    private static synchronized void reintentarGuardarCredencial() {
        if (!credencialSinGuardar || token == null) return;
        try {
            guardarCredencial(token, tokenExpira);
            credencialSinGuardar = false;
            System.out.println("[" + idWS + "] Credencial guardada por fin en " + ficheroCredencial() + ".");
        } catch (IOException ignored) {
            // sigue sin poder: ya se avisó; se reintenta en la siguiente vuelta
        }
    }

    /**
     * Escritura atómica (H1/H3): fichero temporal en el mismo directorio + move. Un corte a medias deja el
     * fichero anterior entero, nunca uno vacío o truncado.
     */
    private static void guardarCredencial(String t, Long expira) throws IOException {
        escribirAtomico(ficheroCredencial(), t);
        if (expira != null) {
            escribirAtomico(ficheroCaducidad(), String.valueOf(expira));
        } else {
            Files.deleteIfExists(ficheroCaducidad());
        }
    }

    private static void escribirAtomico(Path destino, String contenido) throws IOException {
        Path dir = destino.toAbsolutePath().getParent();
        // mismo directorio: el move es un rename y no cruza sistemas de ficheros
        Path tmp = Files.createTempFile(dir, destino.getFileName().toString(), ".tmp");
        try {
            try {   // solo el dueño puede leerla, antes de escribir el secreto (en Windows no hay permisos POSIX: se ignora)
                Files.setPosixFilePermissions(tmp, PosixFilePermissions.fromString("rw-------"));
            } catch (UnsupportedOperationException ignored) {}
            Files.writeString(tmp, contenido, StandardCharsets.UTF_8);
            try {
                Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                // sistema de ficheros sin rename atómico: al menos se sustituye de una vez
                Files.move(tmp, destino, StandardCopyOption.REPLACE_EXISTING);
            }
        } finally {
            Files.deleteIfExists(tmp);   // si el move fue bien ya no existe; si falló, no se deja basura
        }
    }

    private static void borrarCredencial() {
        try { Files.deleteIfExists(ficheroCredencial()); } catch (IOException ignored) {}
        try { Files.deleteIfExists(ficheroCaducidad()); } catch (IOException ignored) {}
    }

    private static String escapar(String s) {
        return s == null ? "" : s.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
