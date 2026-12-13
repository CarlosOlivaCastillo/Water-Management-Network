import java.io.*;
import java.net.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import javax.net.ssl.SSLContext;
import javax.net.ssl.*;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;

public class WM_Central {

    private static int puertoEscucha;
    private static String ipKafka;
    private static int puertoKafka;
    private static ServerSocket skServidor;
    private static volatile boolean ejecutando = true;

    // Productor y consumidores de Kafka
    private static KafkaProducer<String, String> productorKafka;
    private static KafkaConsumer<String, String> consumidorTelemetria;
    private static KafkaConsumer<String, String> consumidorFO;

    // Planificador de tareas para controlar los tiempos de riego
    private static final ScheduledExecutorService temporizadorRiego = Executors.newScheduledThreadPool(4);
    private static final ConcurrentHashMap<String, ScheduledFuture<?>> tareasTemporizadas = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, Queue<String>> colasFO = new ConcurrentHashMap<>();

    private static final String TOPIC_PETICIONES_FO = "peticiones_riego";
    private static final String TOPIC_ORDENES_ENGINE = "ordenes-riego";
    private static final String TOPIC_RESPUESTAS_FO = "respuestas_riego";
    private static final String TOPIC_TELEMETRIA = "telemetria-estaciones";

    // Caché en memoria de caudal y volumen por estación
    private static final ConcurrentHashMap<String, Double> caudalActual = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, Double> volumenActual = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, String> ultimoResultadoFO = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, String> ultimoOperarioFuga = new ConcurrentHashMap<>();
    // Última IP vista de cada emisor Kafka (cabecera "ip", #5): la usa la auditoría de las órdenes encoladas
    private static final ConcurrentHashMap<String, String> ultimaIp = new ConcurrentHashMap<>();

    static {
        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "off");
    }

    public static void main(String[] args) {
        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "off");
        if (args.length < 3) {
            System.out.println("Uso incorrecto de WM_Central.");
            System.out.println("Sintaxis: java WM_Central <puerto_central> <ip_kafka> <puerto_kafka> [puerto_web]");
            System.exit(1);
        }

        puertoEscucha = Integer.parseInt(args[0]);
        ipKafka = args[1];
        puertoKafka = Integer.parseInt(args[2]);

        System.out.println("==================================================");
        System.out.println("      INICIANDO WATER MANAGEMENT CENTRAL          ");
        System.out.println("==================================================");

        // 1. Inicializar y resetear estados en base de datos
        if (GestorCentral.getInstance().cargarDatos()) {
            System.out.println("[BD] Base de datos conectada e inicializada correctamente.");
        } else {
            System.err.println("[BD] Error crítico al inicializar la base de datos.");
            System.exit(1);
        }

        // 2. Registrar hook para cierre ordenado
        Runtime.getRuntime().addShutdownHook(new Thread(WM_Central::detener));

        // 3. Iniciar Productor y Consumidores de Kafka
        iniciarProductorKafka();
        iniciarConsumidorKafkaFO();
        iniciarConsumidorTelemetria();

        // 4. Iniciar Servidor de Sockets TCP en segundo plano
        Thread hiloSockets = new Thread(() -> iniciarServidorSockets(puertoEscucha), "Hilo-ServidorSockets");
        hiloSockets.setDaemon(true);
        hiloSockets.start();

        // 5. Iniciar Servidor Web Dashboard (HTTP)
        int puertoWeb = (args.length >= 4) ? Integer.parseInt(args[3]) : 8081;
        ApiCentral.iniciar(puertoWeb);

        // 6. Menú interactivo por consola en hilo principal
        Scanner scanner = new Scanner(System.in);
        mostrarMenu();

        while (ejecutando) {
            if (scanner.hasNextLine()) {
                System.out.print("\n[CENTRAL] Comandante > ");
                String comando = scanner.nextLine().trim();
                String[] tokens = comando.split("\\s+");
                String cmdBase = tokens[0].toUpperCase();

                if (cmdBase.equals("1") || cmdBase.equals("ESTACIONES")) {
                    mostrarEstadoEstaciones();
                } else if (cmdBase.equals("2") || cmdBase.equals("REGAR")) {
                    String idWS = (tokens.length >= 2) ? tokens[1].trim() : "";
                    String durStr = (tokens.length >= 3) ? tokens[2].trim() : "";
                    if (idWS.isEmpty()) {
                        System.out.print("ID de estación (ej. WS_01 o ALL para todas): ");
                        idWS = scanner.nextLine().trim();
                    }
                    if (durStr.isEmpty()) {
                        System.out.print("Duración en segundos (0 = indefinido): ");
                        durStr = scanner.nextLine().trim();
                    }
                    procesarPeticionFO("START_RIEGO#" + idWS + "#CENTRAL#" + durStr, "consola");
                } else if (cmdBase.equals("8") || cmdBase.equals("REVOCAR")) {
                    String idWS = (tokens.length >= 2) ? tokens[1].trim() : "";
                    if (idWS.isEmpty()) {
                        System.out.print("ID de la estación cuya clave quieres revocar (ej. WS_01): ");
                        idWS = scanner.nextLine().trim();
                    }
                    revocarClave(idWS, "CENTRAL", "consola");
                } else if (cmdBase.equals("3") || cmdBase.equals("BLOQUEAR")) {
                    String idWS = (tokens.length >= 2) ? tokens[1].trim() : "";
                    if (idWS.isEmpty()) {
                        System.out.print("ID de estación a bloquear (ej. WS_01 o ALL para todas): ");
                        idWS = scanner.nextLine().trim();
                    }
                    bloquearEstacion(idWS, "CENTRAL", "consola");
                } else if (cmdBase.equals("4") || cmdBase.equals("ACTIVAR")) {
                    String idWS = (tokens.length >= 2) ? tokens[1].trim() : "";
                    if (idWS.isEmpty()) {
                        System.out.print("ID de estación a activar (ej. WS_01 o ALL para todas): ");
                        idWS = scanner.nextLine().trim();
                    }
                    activarEstacion(idWS, "CENTRAL", "consola");
                } else if (cmdBase.equals("PARAR") || cmdBase.equals("STOP")) {
                    String idWS = (tokens.length >= 2) ? tokens[1].trim() : "ALL";
                    procesarPeticionFO("STOP_RIEGO#" + idWS + "#CENTRAL", "consola");
                } else if (cmdBase.equals("5") || cmdBase.equals("MENU") || cmdBase.equals("AYUDA")) {
                    mostrarMenu();
                } else if (cmdBase.equals("6") || cmdBase.equals("LIMPIAR")) {
                    System.out.print("\033[H\033[2J");
                    System.out.flush();
                } else if (cmdBase.equals("7") || cmdBase.equals("SALIR") || cmdBase.equals("EXIT")) {
                    System.out.println("[CENTRAL] Apagando Central de Gestión de Agua...");
                    ejecutando = false;
                    break;
                } else if (!comando.isEmpty()) {
                    System.out.println("Comando desconocido. Escribe 'menu' para ver las opciones disponibles.");
                }
            } else {
                try {
                    Thread.sleep(5000);
                } catch (InterruptedException e) {
                    break;
                }
            }
        }

        scanner.close();
        detener();
        System.out.println("[CENTRAL] Central detenida.");
    }

    public static void iniciarServidorSockets(int puerto) {
        try {
            SSLContext ctx = TlsUtil.contextoServidor();
            skServidor = ctx.getServerSocketFactory().createServerSocket(puerto);
            System.out.println("[SOCKETS] Servidor escuchando en el puerto " + puerto + " para peticiones de clientes (WS_M, WM_FO).");

            while (ejecutando && !skServidor.isClosed()) {
                try {
                    Socket skCliente = skServidor.accept();
                    Thread t = new HiloServidor(skCliente);
                    t.start();
                } catch (SocketException se) {
                    if (!ejecutando) break;
                    System.err.println("[SOCKETS] Socket del servidor cerrado.");
                } catch (Exception e) {
                    System.err.println("[SOCKETS] Error al aceptar cliente: " + e.getMessage());
                }
            }
        } catch (Exception e) {
            System.err.println("[SOCKETS] Error fatal al iniciar ServerSocket en puerto " + puerto + ": " + e.getMessage());
        }
    }

    private static void iniciarProductorKafka() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, ipKafka + ":" + puertoKafka);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");

        try {
            productorKafka = new KafkaProducer<>(props);
            System.out.println("[KAFKA] Productor de Central conectado a " + ipKafka + ":" + puertoKafka);
        } catch (Exception e) {
            System.err.println("[KAFKA] Error al conectar el productor: " + e.getMessage());
        }
    }

    private static void iniciarConsumidorKafkaFO() {
        Thread hiloConsumidor = new Thread(() -> {
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, ipKafka + ":" + puertoKafka);
            props.put(ConsumerConfig.GROUP_ID_CONFIG, "grupo-central-peticiones");
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

            try {
                consumidorFO = new KafkaConsumer<>(props);
                consumidorFO.subscribe(Collections.singletonList(TOPIC_PETICIONES_FO));
                System.out.println("[KAFKA] Central suscrita al topic '" + TOPIC_PETICIONES_FO + "'");

                while (ejecutando) {
                    ConsumerRecords<String, String> records = consumidorFO.poll(Duration.ofMillis(1000));
                    for (ConsumerRecord<String, String> record : records) {
                        String mensaje = record.value();
                        if (mensaje == null || mensaje.trim().isEmpty()) {
                            continue;
                        }
                        // Quién y desde dónde (#5): clave = emisor (idFO o idWS), cabecera "ip" = su IP
                        String ipOrigen = leerIpOrigen(record);
                        String emisor = record.key();
                        if (emisor != null) ultimaIp.put(emisor, ipOrigen);

                        // #19: lo que manda una WS va cifrado con su clave. Lo del FO, en claro (no tiene clave).
                        if (GestorCentral.getInstance().existeEstacion(emisor)) {
                            mensaje = descifrarDeEstacion(emisor, mensaje, ipOrigen, TOPIC_PETICIONES_FO);
                            if (mensaje == null) continue;
                            // Una WS solo pide sobre sí misma, de una en una (los lotes con ';' son cosa del FO)
                            String[] p = mensaje.split("#");
                            if (mensaje.contains(";") || p.length < 2 || !emisor.equals(p[1].trim())) {
                                AuditLog.registrar(emisor, ipOrigen, AuditLog.ERROR, "Petición de la WS no permitida (otra estación o lote): " + mensaje, AuditLog.DENEGADO);
                                continue;
                            }
                            System.out.println("[KAFKA <- " + emisor + " @ " + ipOrigen + "] (descifrado) " + mensaje);
                        } else {
                            System.out.println("[KAFKA <- " + emisor + " @ " + ipOrigen + "] " + mensaje);
                        }
                        String[] ordenes = mensaje.split(";");
                        if (ordenes.length > 1) {
                            encolarDoc(ordenes, emisor);
                        } else {
                            procesarPeticionFO(ordenes[0].trim(), ipOrigen, emisor);
                        }
                    }
                }
            } catch (Exception e) {
                if (ejecutando) {
                    System.err.println("[KAFKA] Error en consumidor de peticiones FO: " + e.getMessage());
                }
            } finally {
                if (consumidorFO != null) {
                    try { consumidorFO.close(); } catch (Exception ignored) {}
                }
            }
        }, "Hilo-ConsumidorKafkaFO");
        hiloConsumidor.setDaemon(true);
        hiloConsumidor.start();
    }

    // IP del emisor que viene en la cabecera "ip" del mensaje Kafka (#5). La usará la auditoría (#27).
    /**
     * #19: descifra un mensaje Kafka de una WS con SU clave. Si no tiene clave, no viene cifrado o no se puede
     * descifrar, se descarta y queda en la auditoría (MSG_NO_DESCIFRABLE). Devuelve el texto o null.
     */
    private static String descifrarDeEstacion(String idWS, String valor, String ip, String topic) {
        String clave = GestorCentral.getInstance().obtenerClaveAES(idWS);
        String motivo = null;
        if (clave == null) {
            motivo = "la WS no tiene clave (sin autenticar o revocada)";
        } else if (!CryptoUtil.esCifrado(valor)) {
            motivo = "llegó en claro";
        } else {
            try {
                return CryptoUtil.descifrar(clave, valor);
            } catch (Exception e) {
                motivo = "no se puede descifrar con la clave de la WS";
            }
        }
        System.out.println("[KAFKA] Mensaje de " + idWS + " en '" + topic + "' DESCARTADO: " + motivo);
        AuditLog.registrar(idWS, ip, AuditLog.MSG_NO_DESCIFRABLE, "Kafka '" + topic + "': " + motivo, AuditLog.DENEGADO);
        return null;
    }

    private static String leerIpOrigen(ConsumerRecord<String, String> record) {
        org.apache.kafka.common.header.Header h = record.headers().lastHeader(RedUtil.CABECERA_IP);
        return (h != null) ? new String(h.value(), java.nio.charset.StandardCharsets.UTF_8) : "desconocida";
    }

    private static void encolarDoc(String[] ordenes, String key) {
        Queue<String> cola = new LinkedList<>();
        String idFO = key;

        for (String p : ordenes) {
            String peticion = p.trim();
            if (!peticion.isEmpty()) {
                cola.add(peticion);
                if (idFO == null && peticion.split("#").length >= 3) {
                    idFO = peticion.split("#")[2].trim();
                }
            }
        }

        if (idFO != null && !cola.isEmpty()) {
            colasFO.put(idFO, cola);
            siguienteTareaDoc(idFO);
        }
    }

    private static void siguienteTareaDoc(String idFO) {
        Queue<String> cola = colasFO.get(idFO);
        if (cola != null && !cola.isEmpty()) {
            String peticion = cola.poll();
            procesarPeticionFO(peticion, ultimaIp.get(idFO));
        } else {
            colasFO.remove(idFO);
        }
    }

    private static void espera(String idFO) {
        if (idFO != null && colasFO.containsKey(idFO) && !colasFO.get(idFO).isEmpty()) {
            temporizadorRiego.schedule(() -> {
                siguienteTareaDoc(idFO);
            }, 4, TimeUnit.SECONDS);
        }
    }

    private static void iniciarConsumidorTelemetria() {
        Thread hiloTelemetria = new Thread(() -> {
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, ipKafka + ":" + puertoKafka);
            props.put(ConsumerConfig.GROUP_ID_CONFIG, "grupo-central-telemetria");
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

            try {
                consumidorTelemetria = new KafkaConsumer<>(props);
                consumidorTelemetria.subscribe(Collections.singletonList(TOPIC_TELEMETRIA));
                System.out.println("[KAFKA] Central suscrita al topic '" + TOPIC_TELEMETRIA + "'");

                while (ejecutando) {
                    ConsumerRecords<String, String> records = consumidorTelemetria.poll(Duration.ofMillis(1000));
                    for (ConsumerRecord<String, String> record : records) {
                        // #19: la telemetría viene cifrada con la clave de la WS (clave Kafka = idWS, en claro)
                        String idWS = record.key();
                        if (idWS == null || record.value() == null) continue;
                        String trama = descifrarDeEstacion(idWS, record.value(), leerIpOrigen(record), TOPIC_TELEMETRIA);
                        if (trama == null) continue;
                        String[] p = trama.split("#");
                        if (p.length < 2 || !idWS.equals(p[1].trim())) {
                            AuditLog.registrar(idWS, leerIpOrigen(record), AuditLog.ERROR, "Telemetría con otro idWS dentro: " + trama, AuditLog.DENEGADO);
                            continue;
                        }
                        procesarTramaTelemetria(trama);
                    }
                }
            } catch (Exception e) {
                if (ejecutando) {
                    System.err.println("[KAFKA] Error en consumidor de telemetría: " + e.getMessage());
                }
            } finally {
                if (consumidorTelemetria != null) {
                    try { consumidorTelemetria.close(); } catch (Exception ignored) {}
                }
            }
        }, "Hilo-ConsumidorTelemetria");
        hiloTelemetria.setDaemon(true);
        hiloTelemetria.start();
    }

    private static void procesarTramaTelemetria(String trama) {
        try {
            String[] partes = trama.split("#");
            if (partes.length >= 4 && partes[0].equals("TELEMETRIA")) {
                String idWS = partes[1].trim();
                double caudal = Double.parseDouble(partes[2].trim());
                double volAcumulado = Double.parseDouble(partes[3].trim());
                long timestamp = (partes.length >= 5) ? Long.parseLong(partes[4].trim()) : System.currentTimeMillis();

                caudalActual.put(idWS, caudal);
                volumenActual.put(idWS, volAcumulado);

                ApiCentral.actualizarTelemetria(idWS, caudal, volAcumulado, timestamp);

                System.out.printf("\n[TELEMETRÍA KAFKA] Estación: %-7s | Caudal: %6.2f L/s | Consumo Total: %8.2f L\n[CENTRAL] Comandante > ",
                        idWS, caudal, volAcumulado);
            }
        } catch (Exception e) {
            System.err.println("[TELEMETRÍA] Error al parsear trama: " + trama);
        }
    }

    private static void procesarPeticionFO(String mensaje) {
        procesarPeticionFO(mensaje, null);
    }

    private static void procesarPeticionFO(String mensaje, String ip) {
        procesarPeticionFO(mensaje, ip, null);
    }

    /**
     * ip = desde dónde llega la orden (cabecera Kafka, IP del cliente de la API o "consola");
     * actor = quién la da (FO, WS, API...). Si es null se deduce del mensaje. Los dos van a la auditoría.
     */
    private static void procesarPeticionFO(String mensaje, String ip, String actor) {
        if (mensaje == null) return;
        String[] partes = mensaje.split("#");
        if (partes.length < 2) return;

        String accion = partes[0].trim();
        String idWS = partes[1].trim();

        if (accion.equals("START_RIEGO") && partes.length == 4) {
            String idFO = partes[2].trim();
            String durStr = partes[3].trim();
            if (idWS.equalsIgnoreCase("ALL")) {
                for (String estId : GestorCentral.getInstance().obtenerIdsEstaciones()) {
                    procesarPeticionFO("START_RIEGO#" + estId + "#" + idFO + "#" + durStr, ip, actor);
                }
                return;
            }
            try {
                int duracion = Integer.parseInt(durStr);

                String valido = GestorCentral.getInstance().procesarPeticion(mensaje);
                if (valido.equals("<ACK>")) {
                    volumenActual.put(idWS, 0.0);
                    enviarEngine("INICIAR_RIEGO#" + idWS + "#" + duracion, idWS);
                    enviarFO(idWS, idFO, "ACK#" + idWS);
                    ApiCentral.registrarEvento("Riego autorizado en " + idWS + " para operario " + idFO + " (" + duracion + "s)");
                    AuditLog.registrar(actor != null ? actor : idFO, ip, AuditLog.RIEGO_INI, "Riego en " + idWS + " (" + duracion + " s, operario " + idFO + ")", AuditLog.OK);

                    if (duracion > 0) {
                        tiempoRiego(idWS, idFO, duracion);
                    } else if (duracion == 0) {
                        espera(idFO);
                    }
                } else {
                    System.out.println("\n[CENTRAL] Riego rechazado para " + idWS + " (solicitado por " + idFO + ")");
                    ApiCentral.registrarEvento("Riego denegado en " + idWS + " para operario " + idFO);
                    AuditLog.registrar(actor != null ? actor : idFO, ip, AuditLog.RIEGO_INI, "Riego en " + idWS + " rechazado (no disponible u operario no válido)", AuditLog.DENEGADO);
                    enviarFO(idWS, idFO, "NACK#" + idWS);
                    espera(idFO);
                }
            } catch (NumberFormatException e) {
                System.out.println("[CENTRAL] Error en el formato de la duración.");
                espera(idFO);
            }
        } else if (accion.equals("STOP_RIEGO") && partes.length >= 2) {
            String idFOParam = (partes.length >= 3) ? partes[2].trim() : null;
            if (idWS.equalsIgnoreCase("ALL")) {
                for (String estId : GestorCentral.getInstance().obtenerIdsEstaciones()) {
                    if (GestorCentral.getInstance().estaRegando(estId)) {
                        procesarPeticionFO("STOP_RIEGO#" + estId + (idFOParam != null ? "#" + idFOParam : ""), ip, actor);
                    }
                }
                return;
            }
            String idFO = (idFOParam != null) ? idFOParam : GestorCentral.getInstance().obtenerOperario(idWS);
            if (idFO == null) idFO = "DESCONOCIDO";

            cancelarTiempo(idWS);
            GestorCentral.getInstance().procesarPeticion(mensaje);
            enviarEngine("PARAR_RIEGO#" + idWS, idWS);
            double litrosTotales = volumenActual.getOrDefault(idWS, 0.0);
            caudalActual.put(idWS, 0.0);
            ApiCentral.actualizarTelemetria(idWS, 0.0, litrosTotales, System.currentTimeMillis());
            ApiCentral.registrarEvento("Riego finalizado en " + idWS + " (Total: " + litrosTotales + " L)");
            String quienPara = (actor != null) ? actor : (idFOParam != null ? idFOParam : "CENTRAL");
            AuditLog.registrar(quienPara, ip, AuditLog.RIEGO_FIN, "Parada de riego en " + idWS + " (operario " + idFO + ", " + litrosTotales + " L)", AuditLog.OK);
            avisarSiFueraPorClima(idWS);
            String msgFin = "FIN_RIEGO#" + idWS + "#" + litrosTotales;
            ultimoResultadoFO.put(idFO, msgFin);
            enviarFO(idWS, idFO, msgFin);
            espera(idFO);
        } else if (accion.equals("LISTAR") && partes.length >= 2) {
            String idFO = partes[1].trim();
            List<String> estaciones = GestorCentral.getInstance().obtenerEstaciones();
            String payload = String.join("|", estaciones);
            enviarFO("CENTRAL", idFO, "LISTA#" + payload);
            String pendiente = ultimoResultadoFO.remove(idFO);
            if (pendiente != null) {
                enviarFO("CENTRAL", idFO, "RECUPERACION#" + pendiente);
            }
        }
    }

    private static void tiempoRiego(String idWS, String idFO, int duracion) {
        cancelarTiempo(idWS);

        ScheduledFuture<?> tarea = temporizadorRiego.schedule(() -> {
            GestorCentral.getInstance().finalizarRiego(idWS);
            enviarEngine("PARAR_RIEGO#" + idWS, idWS);
            double litrosTotales = volumenActual.getOrDefault(idWS, 0.0);
            caudalActual.put(idWS, 0.0);
            ApiCentral.actualizarTelemetria(idWS, 0.0, litrosTotales, System.currentTimeMillis());
            ApiCentral.registrarEvento("Fin temporizado de riego en " + idWS + " (Total: " + litrosTotales + " L)");
            AuditLog.registrar("CENTRAL", "local", AuditLog.RIEGO_FIN, "Fin temporizado en " + idWS + " (operario " + idFO + ", " + litrosTotales + " L)", AuditLog.OK);
            avisarSiFueraPorClima(idWS);
            String msgFin = "FIN_RIEGO#" + idWS + "#" + litrosTotales;
            ultimoResultadoFO.put(idFO, msgFin);
            enviarFO(idWS, idFO, msgFin);
            tareasTemporizadas.remove(idWS);
            espera(idFO);
        }, duracion, TimeUnit.SECONDS);

        tareasTemporizadas.put(idWS, tarea);
    }

    private static void cancelarTiempo(String idWS) {
        ScheduledFuture<?> tarea = tareasTemporizadas.remove(idWS);
        if (tarea != null && !tarea.isDone()) {
            tarea.cancel(false);
        }
    }

    // PUNTO UNCIO DE ORDRE
    // Cualquier origen inicia o para riegos aquí
    public static boolean iniciarRiego(String idWS, String idFO, int duracion) {
        return iniciarRiego(idWS, idFO, duracion, null);
    }

    public static boolean iniciarRiego(String idWS, String idFO, int duracion, String ip) {
        procesarPeticionFO("START_RIEGO#"+ idWS + "#" + idFO + "#" + duracion, ip, "API");
        return GestorCentral.getInstance().estaRegando(idWS);
    }

    public static boolean pararRiego(String idWS) {
        return pararRiego(idWS, null);
    }

    public static boolean pararRiego(String idWS, String ip) {
        return pararRiego(idWS, "API", ip);
    }

    public static boolean pararRiego(String idWS, String actor, String ip) {
        if (!GestorCentral.getInstance().estaRegando(idWS)) return false;
        procesarPeticionFO("STOP_RIEGO#" + idWS, ip, actor);
        return true;
    }

    // ---------------------------------------------------------------- Revocación de claves (#20, D7)

    /**
     * Revoca la clave AES de una WS: si estaba regando se para primero (con la clave que aún tiene el Engine),
     * después se borra la clave y la WS queda FUERA_DE_SERVICIO (REVOCADA). En su siguiente PING el Monitor
     * recibirá <NACK>#REAUTH, pasará KEY_REVOKED al Engine y tendrá que re-autenticarse desde su menú.
     */
    public static boolean revocarClave(String idWS, String actor, String ip) {
        GestorCentral g = GestorCentral.getInstance();
        if (idWS == null || !g.existeEstacion(idWS)) {
            System.out.println("[CENTRAL] No existe la estación " + idWS + ".");
            return false;
        }
        if (g.obtenerClaveAES(idWS) == null) {
            System.out.println("[CENTRAL] " + idWS + " no tiene clave que revocar (no está autenticada).");
            AuditLog.registrar(actor, ip, AuditLog.REVOCAR, "Revocación de " + idWS + ": no tenía clave", AuditLog.DENEGADO);
            return false;
        }
        boolean ok;
        // Con el candado de GestorCentral: ningún riego puede empezar entre parar el actual y borrar la clave
        synchronized (g) {
            if (g.estaRegando(idWS)) {
                pararRiego(idWS, actor, ip);   // PARAR_RIEGO sale cifrado con la clave que aún tiene el Engine
            }
            ok = g.revocarClave(idWS);
        }
        AuditLog.registrar(actor, ip, AuditLog.REVOCAR, "Clave AES de " + idWS + " revocada: FUERA DE SERVICIO (REVOCADA)", ok ? AuditLog.OK : AuditLog.ERROR);
        ApiCentral.registrarEvento("🔑 Clave de " + idWS + " REVOCADA: fuera de servicio hasta que se re-autentique");
        System.out.println("[CENTRAL] Clave de " + idWS + " revocada. Tendrá que re-autenticarse desde su Monitor.");
        return ok;
    }

    // ---------------------------------------------------------------- Alertas de clima (#23)

    /**
     * WM_W avisa de mal tiempo en la ciudad de esta WS (PUT /api/alertas/{id}).
     * Devuelve NO_EXISTE, FUERA_DE_SERVICIO, PENDIENTE o SIN_CAMBIO (ver GestorCentral.aplicarAlertaClima).
     */
    public static String alertaClima(String idWS, String detalle) {
        return alertaClima(idWS, detalle, null);
    }

    public static String alertaClima(String idWS, String detalle, String ip) {
        String resultado = GestorCentral.getInstance().aplicarAlertaClima(idWS);
        if (!"NO_EXISTE".equals(resultado)) {
            AuditLog.registrar("WM_W", ip, AuditLog.ALERTA_CLIMA, "Alerta de clima en " + idWS + (detalle != null ? " (" + detalle + ")" : "") + " -> " + resultado, AuditLog.OK);
        }
        String extra = (detalle == null || detalle.isEmpty()) ? "" : " [" + detalle + "]";
        switch (resultado) {
            case "FUERA_DE_SERVICIO":
                // No estaba regando, pero se manda la parada igualmente: el Engine debe quedar cerrado seguro
                enviarEngine("PARAR_RIEGO#" + idWS, idWS);
                caudalActual.put(idWS, 0.0);
                ApiCentral.registrarEvento("🌧️ Alerta de clima en " + idWS + extra + ": pasa a FUERA DE SERVICIO (CLIMA)");
                break;
            case "PENDIENTE":
                ApiCentral.registrarEvento("🌧️ Alerta de clima en " + idWS + extra + " durante un riego: terminará y después quedará FUERA DE SERVICIO");
                break;
            case "SIN_CAMBIO":
                ApiCentral.registrarEvento("🌧️ Alerta de clima en " + idWS + extra + ": apuntada (la estación no estaba disponible)");
                break;
            default:
                break;
        }
        System.out.println("[CLIMA] Alerta en " + idWS + " -> " + resultado);
        return resultado;
    }

    /** WM_W avisa de que el tiempo vuelve a ser bueno (DELETE /api/alertas/{id}). Devuelve NO_EXISTE, DISPONIBLE o SIN_CAMBIO. */
    public static String finAlertaClima(String idWS) {
        return finAlertaClima(idWS, null);
    }

    public static String finAlertaClima(String idWS, String ip) {
        String resultado = GestorCentral.getInstance().cancelarAlertaClima(idWS);
        if (!"NO_EXISTE".equals(resultado)) {
            AuditLog.registrar("WM_W", ip, AuditLog.FIN_ALERTA, "Fin de la alerta de clima en " + idWS + " -> " + resultado, AuditLog.OK);
        }
        if ("DISPONIBLE".equals(resultado)) {
            ApiCentral.registrarEvento("☀️ Fin de la alerta de clima en " + idWS + ": vuelve a DISPONIBLE");
        } else if ("SIN_CAMBIO".equals(resultado)) {
            ApiCentral.registrarEvento("☀️ Fin de la alerta de clima en " + idWS + " (su estado no dependía del clima: no cambia)");
        }
        System.out.println("[CLIMA] Fin de alerta en " + idWS + " -> " + resultado);
        return resultado;
    }

    /** Tras acabar un riego: si había una alerta de clima esperando, la WS ha quedado fuera de servicio. */
    private static void avisarSiFueraPorClima(String idWS) {
        if ("CLIMA".equals(GestorCentral.getInstance().obtenerMotivoFS(idWS))) {
            ApiCentral.registrarEvento("🌧️ " + idWS + " terminó su riego con una alerta de clima activa: pasa a FUERA DE SERVICIO (CLIMA)");
        }
    }

    public static void bloquearEstacion(String idWS) {
        bloquearEstacion(idWS, "CENTRAL", "local");
    }

    public static void bloquearEstacion(String idWS, String actor, String ip) {
        if (idWS != null && idWS.equalsIgnoreCase("ALL")) {
            for (String info : GestorCentral.getInstance().obtenerEstaciones()) {
                String[] p = info.split("#");
                if (p.length >= 2 && !"DESCONECTADA".equalsIgnoreCase(p[1].trim())) {
                    bloquearEstacion(p[0].trim(), actor, ip);
                }
            }
            return;
        }
        String operarioActivo = GestorCentral.getInstance().obtenerOperario(idWS);
        String res = GestorCentral.getInstance().procesarPeticion("BLOQUEAR#" + idWS);
        if (res.startsWith("<ACK>")) {
            cancelarTiempo(idWS);
            enviarEngine("PARAR_RIEGO#" + idWS, idWS);
            caudalActual.put(idWS, 0.0);
            if (res.endsWith("#R")) {
                AuditLog.registrar(actor, ip, AuditLog.RIEGO_FIN, "Riego en " + idWS + " cortado por bloqueo (operario " + operarioActivo + ")", AuditLog.OK);
            }
            if (res.endsWith("#R") && operarioActivo != null) {
                double litros = volumenActual.getOrDefault(idWS, 0.0);
                String msgFin = "FIN_RIEGO#" + idWS + "#" + litros;
                ultimoResultadoFO.put(operarioActivo, msgFin);
                enviarFO(idWS, operarioActivo, msgFin);
            }
            ApiCentral.registrarEvento("Central: Estación " + idWS + " BLOQUEADA (Out of Service)");
            AuditLog.registrar(actor, ip, AuditLog.BLOQUEO, idWS + " puesta FUERA DE SERVICIO (CENTRAL)", AuditLog.OK);
            System.out.println("[CENTRAL] Estación " + idWS + " puesta en Out of Service (FUERA DE SERVICIO).");
        } else {
            System.out.println("[CENTRAL] No se pudo bloquear la estación " + idWS + ".");
            AuditLog.registrar(actor, ip, AuditLog.BLOQUEO, "No se pudo bloquear " + idWS, AuditLog.ERROR);
        }
    }

    public static void activarEstacion(String idWS) {
        activarEstacion(idWS, "CENTRAL", "local");
    }

    public static void activarEstacion(String idWS, String actor, String ip) {
        if (idWS != null && idWS.equalsIgnoreCase("ALL")) {
            for (String info : GestorCentral.getInstance().obtenerEstaciones()) {
                String[] p = info.split("#");
                if (p.length >= 2 && !"DESCONECTADA".equalsIgnoreCase(p[1].trim())) {
                    activarEstacion(p[0].trim(), actor, ip);
                }
            }
            return;
        }
        String res = GestorCentral.getInstance().procesarPeticion("ACTIVAR#" + idWS);
        if (res.startsWith("<ACK>")) {
            String motivo = GestorCentral.getInstance().obtenerMotivoFS(idWS);
            ApiCentral.registrarEvento("Central: Estación " + idWS + (motivo == null ? " ACTIVADA (Disponible)" : " sigue FUERA DE SERVICIO (" + motivo + ")"));
            AuditLog.registrar(actor, ip, AuditLog.ACTIVAR, idWS + (motivo == null ? " activada" : " sigue fuera de servicio por " + motivo), AuditLog.OK);
            System.out.println("[CENTRAL] Estación " + idWS + " activada (DISPONIBLE).");
        } else {
            System.out.println("[CENTRAL] No se pudo activar la estación " + idWS + ".");
            AuditLog.registrar(actor, ip, AuditLog.ACTIVAR, "No se pudo activar " + idWS + " (revocada o con alerta de clima)", AuditLog.DENEGADO);
        }
    }

    /**
     * Único punto de envío de órdenes a los Engine (#4). #19: el valor va cifrado con la clave AES de esa WS
     * (ENC#...); la clave del mensaje Kafka es el idWS, en claro, para que cada Engine sepa cuál es suya.
     * Sin clave no se envía: un Engine sin autenticar no puede recibir órdenes.
     */
    public static void enviarEngine(String com, String idWS) {
        if (productorKafka == null) return;
        String clave = GestorCentral.getInstance().obtenerClaveAES(idWS);
        if (clave == null) {
            System.out.println("[KAFKA -> Engine] NO se envía " + com + ": " + idWS + " no tiene clave AES (sin autenticar o revocada)");
            return;
        }
        String cifrado;
        try {
            cifrado = CryptoUtil.cifrar(clave, com);
        } catch (Exception e) {
            System.out.println("[KAFKA -> Engine] Error al cifrar la orden para " + idWS + ": " + e.getMessage());
            AuditLog.registrar("CENTRAL", "local", AuditLog.ERROR, "No se pudo cifrar la orden " + com + " para " + idWS, AuditLog.ERROR);
            return;
        }
        ProducerRecord<String, String> ticket = new ProducerRecord<>(TOPIC_ORDENES_ENGINE, idWS, cifrado);
        productorKafka.send(ticket, (metadata, exception) -> {
            if (exception == null) {
                System.out.println("[KAFKA -> Engine] Enviado " + com + " a topic " + TOPIC_ORDENES_ENGINE + " (cifrado AES-GCM)");
            } else {
                System.out.println("[KAFKA] ERROR al enviar orden al Engine: " + exception.getMessage());
            }
        });
    }

    public static void enviarFO(String idWS, String idFO, String res) {
        if (productorKafka == null) return;
        ProducerRecord<String, String> ticket = new ProducerRecord<>(TOPIC_RESPUESTAS_FO, idFO, res);
        productorKafka.send(ticket, (metadata, exception) -> {
            if (exception == null) {
                System.out.println("[KAFKA -> FO (" + idFO + ")] Respuesta enviada: " + res);
            }
        });
    }

    public static void cortarAguaFuga(String idWS) {
        cortarAguaFuga(idWS, null);
    }

    public static void cortarAguaFuga(String idWS, String operario) {
        System.out.println("\n¡ALERTA! Fuga detectada en " + idWS + " durante riego. Cortando suministro inmediatamente...");
        String idFO = (operario != null && !operario.isEmpty()) ? operario : GestorCentral.getInstance().obtenerOperario(idWS);
        cancelarTiempo(idWS);
        enviarEngine("PARAR_RIEGO#" + idWS, idWS);
        caudalActual.put(idWS, 0.0);
        double litrosRegados = volumenActual.getOrDefault(idWS, 0.0);
        ApiCentral.registrarEvento("🚨 ¡ALERTA! Fuga en " + idWS + ". Riego cortado (Volumen previo: " + litrosRegados + " L).");
        AuditLog.registrar("CENTRAL", "local", AuditLog.RIEGO_FIN, "Riego en " + idWS + " cortado por fuga (operario " + idFO + ", " + litrosRegados + " L)", AuditLog.OK);
        if (idFO != null) {
            ultimoOperarioFuga.put(idWS, idFO);
            String msgFuga = "FUGA#" + idWS + "#" + litrosRegados;
            ultimoResultadoFO.put(idFO, msgFuga);
            enviarFO(idWS, idFO, msgFuga);
            espera(idFO);
        }
    }

    public static void pararRiegoPorCaidaMonitor(String idWS, String operario) {
        System.out.println("\n[ALERTA RESILIENCIA] Monitor de " + idWS + " caído durante riego. Finalizando riego en Engine...");
        String idFO = (operario != null && !operario.isEmpty()) ? operario : "CENTRAL";
        cancelarTiempo(idWS);
        enviarEngine("PARAR_RIEGO#" + idWS, idWS);
        caudalActual.put(idWS, 0.0);
        double litrosRegados = volumenActual.getOrDefault(idWS, 0.0);
        ApiCentral.registrarEvento("⚠️ Monitor de " + idWS + " caído durante riego. Suministro detenido (" + litrosRegados + " L).");
        AuditLog.registrar("CENTRAL", "local", AuditLog.RIEGO_FIN, "Riego en " + idWS + " parado por caída del Monitor (operario " + idFO + ", " + litrosRegados + " L)", AuditLog.OK);
        String msgFin = "FIN_RIEGO#" + idWS + "#" + litrosRegados;
        ultimoResultadoFO.put(idFO, msgFin);
        enviarFO(idWS, idFO, msgFin);
        espera(idFO);
    }

    public static void notificarRecuperacionEstacion(String idWS) {
        double litrosPrevios = volumenActual.getOrDefault(idWS, 0.0);
        String idFO = ultimoOperarioFuga.remove(idWS);
        if (idFO != null || litrosPrevios > 0.0) {
            String destinoFO = (idFO != null) ? idFO : "CENTRAL";
            String msgEstadoFinal = "FIN_RIEGO#" + idWS + "#" + litrosPrevios;
            ultimoResultadoFO.put(destinoFO, msgEstadoFinal);
            enviarFO(idWS, destinoFO, msgEstadoFinal);
            System.out.println("[CENTRAL] Estación " + idWS + " recuperada. Estado final del riego previo enviado a " + destinoFO + " (" + litrosPrevios + " L).");
        }
    }

    private static void mostrarEstadoEstaciones() {
        List<String> estaciones = GestorCentral.getInstance().obtenerEstaciones();
        System.out.println("\n==========================================================================================");
        System.out.println("                         ESTADO DE LAS ESTACIONES DE RIEGO                                ");
        System.out.println("==========================================================================================");
        System.out.printf("%-8s | %-18s | %-24s | %-10s | %-10s\n", "ID_WS", "ESTADO", "UBICACIÓN", "OPERADOR", "VOLUMEN(L)");
        System.out.println("------------------------------------------------------------------------------------------");

        if (estaciones.isEmpty()) {
            System.out.println("  (No hay estaciones registradas todavía en la base de datos)");
        } else {
            for (String info : estaciones) {
                String[] partes = info.split("#");
                String id = partes.length > 0 ? partes[0] : "-";
                String estado = partes.length > 1 ? partes[1] : "-";
                String ubicacion = partes.length > 2 ? partes[2] : "-";
                String operador = partes.length > 3 ? partes[3] : "-";
                double vol = volumenActual.getOrDefault(id, 0.0);

                System.out.printf("%-8s | %-18s | %-24s | %-10s | %8.2f L\n", id, estado, ubicacion, operador, vol);
            }
        }
        System.out.println("==========================================================================================");
    }

    private static void mostrarMenu() {
        System.out.println("\n--- COMANDOS DISPONIBLES EN CENTRAL ---");
        System.out.println("  1 / estaciones  : Listar estaciones y sus estados actuales en BD");
        System.out.println("  2 / regar       : Iniciar riego en una estación desde Central");
        System.out.println("  3 / bloquear    : Bloquear estación (poner Fuera de Servicio)");
        System.out.println("  4 / activar     : Activar estación (volver a Disponible)");
        System.out.println("  5 / menu        : Mostrar este menú de ayuda");
        System.out.println("  6 / limpiar     : Limpiar consola");
        System.out.println("  7 / salir       : Detener la Central y salir");
        System.out.println("  8 / revocar     : Revocar la clave AES de una estación (tendrá que re-autenticarse)");
        System.out.println("  🌐 Panel web (Front): http://localhost:3000/   API: http://localhost:8081/api/...");
        System.out.println("---------------------------------------");
    }

    public static void detener() {
        ejecutando = false;
        temporizadorRiego.shutdownNow();
        ApiCentral.detener();
        if (productorKafka != null) {
            try {
                productorKafka.flush();
                productorKafka.close();
            } catch (Exception ignored) {}
        }
        if (skServidor != null && !skServidor.isClosed()) {
            try {
                skServidor.close();
            } catch (IOException ignored) {}
        }
        if (consumidorTelemetria != null) {
            try { consumidorTelemetria.wakeup(); } catch (Exception ignored) {}
        }
        if (consumidorFO != null) {
            try { consumidorFO.wakeup(); } catch (Exception ignored) {}
        }
    }

    public static void revocarEstacion(String idWS) {
        if (GestorCentral.getInstance().revocarClave(idWS)) {
            ApiCentral.registrarEvento("Clave AES REVOCADA para " + idWS + " (FUERA_DE_SERVICIO)");
            System.out.println("[CENTRAL] Clave revocada para " + idWS + ". Requerirá re-autenticación.");
        } else {
            System.out.println("[CENTRAL] No se pudo revocar la clave de " + idWS + ".");
        }
    }
}
