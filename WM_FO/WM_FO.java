import java.io.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;

public class WM_FO {
    private static String ipKafka;
    private static String puertoKafka;
    private static String idFO;
    private static String ipOrigen;   // IP de este FO, viaja en la cabecera "ip" (#5)
    private static KafkaProducer<String, String> productor;

    private static final String TOPIC_PETICIONES_FO = "peticiones_riego";
    private static final String TOPIC_RESPUESTAS_FO = "respuestas_riego";

    static {
        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "off");
    }

    public static void main(String[] args) {
        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "off");
        if (args.length < 3) {
            System.out.println("=================================================================");
            System.out.println("  Uso de WM_FO (Field Operator):");
            System.out.println("  1. Modo Consola:   java WM_FO <ip_kafka> <puerto_kafka> <idFO>");
            System.out.println("  2. Modo Fichero:   java WM_FO <ip_kafka> <puerto_kafka> <idFO> <ruta_fichero>");
            System.out.println("  3. Modo Directo:   java WM_FO <ip_kafka> <puerto_kafka> <idFO> <idWS> <duracion>");
            System.out.println("=================================================================");
            System.exit(1);
        }

        ipKafka = args[0];
        puertoKafka = args[1];
        idFO = args[2];
        ipOrigen = RedUtil.ipLocal(ipKafka);
        System.out.println("[WM_FO] Operario " + idFO + " con IP de origen " + ipOrigen);

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, ipKafka + ":" + puertoKafka);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        // Con Kafka caído el FO no se queda colgado: avisa en pocos segundos y sigue con el menú
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 15000);
        productor = new KafkaProducer<>(props);

        // Asegurar cierre limpio al terminar
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\nCerrando productor de Kafka de forma segura...");
            if (productor != null) {
                productor.close();
            }
        }));

        iniciarConsumidor();

        // Esperar a que el consumidor de Kafka esté asignado y posicionado antes de enviar LISTAR
        try { consumidorListo.await(6, TimeUnit.SECONDS); } catch (InterruptedException ignored) {}

        if (args.length == 4) {
            ejecutarFichero(args[3]);
        } else if (args.length >= 5) {
            ejecutarTarea(args[3].trim(), args[4].trim());
        } else {
            ejecutarInteractivo();
        }
    }

    public static void ejecutarFichero(String dirDoc) {
        File f = new File(dirDoc);
        if (!f.exists()) {
            System.out.println("ERROR. No se ha encontrado el archivo " + dirDoc);
            return;
        }

        System.out.println("[WM_FO] Procesando fichero de órdenes: " + dirDoc);
        try (Scanner sc = new Scanner(f)) {
            List<String> ordenesDoc = new ArrayList<>();
            int numlinea = 0;

            while (sc.hasNextLine()) {
                numlinea++;
                String linea = sc.nextLine().trim();
                if (linea.isEmpty() || linea.startsWith("#")) {
                    continue;
                }

                if (linea.toUpperCase().startsWith("STOP#")) {
                    String[] partes = linea.split("#");
                    if (partes.length == 2) {
                        ordenesDoc.add("STOP_RIEGO#" + partes[1].trim() + "#" + idFO);
                    }
                } else {
                    String[] partes = linea.split("[,#\\s]+");
                    if (partes.length >= 2) {
                        String idWS = partes[0].trim();
                        String duracion = partes[1].trim();
                        if (numeroValido(duracion)) {
                            ordenesDoc.add("START_RIEGO#" + idWS + "#" + idFO + "#" + duracion);
                        } else {
                            System.out.println("AVISO. Duración inválida en la línea: " + numlinea);
                        }
                    } else if (partes.length == 1) {
                        ordenesDoc.add("START_RIEGO#" + partes[0].trim() + "#" + idFO + "#0");
                    }
                }
            }

            if (!ordenesDoc.isEmpty()) {
                String mensajeFichero = String.join(";", ordenesDoc);
                System.out.println("[WM_FO] Enviando lote de " + ordenesDoc.size() + " órdenes a Central...");
                enviarKafka(mensajeFichero);
                System.out.println("[WM_FO] Lote enviado. Central procesará las órdenes secuencialmente con pausas de 4s.");
            }
        } catch (FileNotFoundException e) {
            System.out.println("ERROR. No se ha encontrado el archivo " + dirDoc);
        } catch (Exception e) {
            System.out.println("ERROR durante la ejecución del fichero: " + e.getMessage());
        }
    }

    public static void ejecutarTarea(String idWS, String duracion) {
        String mensaje = "START_RIEGO#" + idWS + "#" + idFO + "#" + duracion;
        enviarKafka(mensaje);
    }

    public static void ejecutarInteractivo() {
        Scanner consola = new Scanner(System.in);
        System.out.println("=== PANEL FIELD OPERATOR [" + idFO + "] ===");
        System.out.println("Modo interactivo. Escriba 'AYUDA' para ver comandos o 'LISTAR' para ver estaciones disponibles.");

        // Solicitar automáticamente a Central las estaciones disponibles al arrancar
        listarEstaciones();

        while (true) {
            System.out.print("\n[" + idFO + "] => ");
            String linea = consola.nextLine().trim();

            if (linea.isEmpty()) {
                continue;
            }

            if (linea.equalsIgnoreCase("EXIT") || linea.equalsIgnoreCase("SALIR")) {
                System.out.println("Saliendo del operador de campo...");
                break;
            }

            if (linea.equalsIgnoreCase("AYUDA") || linea.equalsIgnoreCase("HELP")) {
                System.out.println("\n--- COMANDOS DISPONIBLES ---");
                System.out.println(" 1. Ver disponibles    : LISTAR o DISPONIBLES");
                System.out.println(" 2. Riego con duración : <idWS>#<segundos>   (Ej: WS_01#10)");
                System.out.println(" 3. Riego indefinido   : <idWS>              (Ej: WS_01)");
                System.out.println(" 4. Parar riego manual : STOP#<idWS>         (Ej: STOP#WS_01)");
                System.out.println(" 5. Cargar fichero     : FILE#<ruta>         (Ej: FILE#tareas.txt)");
                System.out.println(" 6. Salir del programa : SALIR o EXIT");
                continue;
            }

            if (linea.equalsIgnoreCase("LISTAR") || linea.equalsIgnoreCase("DISPONIBLES")
                    || linea.equalsIgnoreCase("ESTACIONES") || linea.equalsIgnoreCase("ESTADO")) {
                listarEstaciones();
                continue;
            }

            if (linea.toUpperCase().startsWith("FILE#") || linea.toUpperCase().startsWith("CARGAR#")) {
                String[] partes = linea.split("#");
                if (partes.length == 2 && !partes[1].trim().isEmpty()) {
                    ejecutarFichero(partes[1].trim());
                } else {
                    System.out.println("[AVISO] Formato incorrecto. Uso: FILE#ruta_archivo.txt");
                }
                continue;
            }

            if (linea.toUpperCase().startsWith("STOP#")) {
                String[] partes = linea.split("#");
                if (partes.length == 2 && !partes[1].trim().isEmpty()) {
                    stopRiego(partes[1].trim());
                } else {
                    System.out.println("[AVISO] Formato incorrecto. Uso: STOP#idWS");
                }
                continue;
            }

            String[] partes = linea.split("#");
            if (partes.length == 2) {
                String idWS = partes[0].trim();
                String duracion = partes[1].trim();

                if (numeroValido(duracion)) {
                    ejecutarTarea(idWS, duracion);
                } else {
                    System.out.println("ERROR. La duración debe ser un número entero mayor o igual a 0.");
                }
            } else if (partes.length == 1) {
                String idWS = partes[0].trim();
                ejecutarTarea(idWS, "0");
            } else {
                System.out.println("ERROR. Formato no válido. Escriba 'AYUDA' para ver los comandos.");
            }
        }
        consola.close();
    }

    private static volatile boolean esperandoRespuesta = false;
    private static volatile long timestampUltimaPeticion = 0L;

    public static void listarEstaciones() {
        String mensaje = "LISTAR#" + idFO;
        enviarKafka(mensaje);
    }

    public static void stopRiego(String idWS) {
        String mensaje = "STOP_RIEGO#" + idWS + "#" + idFO;
        enviarKafka(mensaje);
    }

    // Todas las peticiones del FO salen por aquí (#5):
    //  - clave Kafka = idFO siempre (antes, en modo directo y STOP iba el idWS: bug)
    //  - cabecera "ip" con la IP de este FO, para la auditoría ("desde dónde")
    private static volatile boolean kafkaCaido = false;   // para anunciar la vuelta de Kafka una sola vez

    private static void enviarKafka(String mensaje) {
        ProducerRecord<String, String> ticket = new ProducerRecord<>(TOPIC_PETICIONES_FO, idFO, mensaje);
        ticket.headers().add(RedUtil.CABECERA_IP, ipOrigen.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        try {
            esperandoRespuesta = true;
            timestampUltimaPeticion = System.currentTimeMillis();
            productor.send(ticket).get(3, TimeUnit.SECONDS);
            if (kafkaCaido) {
                kafkaCaido = false;
                System.out.println("[FO] Conexión con Kafka restablecida");
            }
            System.out.println("[WM_FO -> Kafka] Petición enviada: " + mensaje);
        } catch (Exception e) {
            esperandoRespuesta = false;
            kafkaCaido = true;
            System.out.println("[ERROR] Imposible conectar con WM_Central / Broker Kafka: " + e.getMessage());
        }
    }

    public static boolean numeroValido(String num) {
        try {
            int duracion = Integer.parseInt(num);
            return duracion >= 0;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private static final CountDownLatch consumidorListo = new CountDownLatch(1);

    public static void iniciarConsumidor() {
        Thread hiloConsumidor = new Thread(() -> {
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, ipKafka + ":" + puertoKafka);
            props.put(ConsumerConfig.GROUP_ID_CONFIG, "grupo-fo-" + idFO);
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

            try (KafkaConsumer<String, String> consumidor = new KafkaConsumer<>(props)) {
                List<org.apache.kafka.common.PartitionInfo> infos = consumidor.partitionsFor(TOPIC_RESPUESTAS_FO, Duration.ofSeconds(5));
                List<org.apache.kafka.common.TopicPartition> particiones = new ArrayList<>();
                if (infos != null && !infos.isEmpty()) {
                    for (org.apache.kafka.common.PartitionInfo info : infos) {
                        particiones.add(new org.apache.kafka.common.TopicPartition(TOPIC_RESPUESTAS_FO, info.partition()));
                    }
                } else {
                    particiones.add(new org.apache.kafka.common.TopicPartition(TOPIC_RESPUESTAS_FO, 0));
                }
                consumidor.assign(particiones);
                consumidor.seekToEnd(particiones);
                for (org.apache.kafka.common.TopicPartition tp : particiones) {
                    consumidor.position(tp);
                }
                consumidorListo.countDown();

                while (true) {
                    ConsumerRecords<String, String> records = consumidor.poll(Duration.ofMillis(300));
                    for (ConsumerRecord<String, String> record : records) {
                        if (record.key() == null || !record.key().equals(idFO)) {
                            continue;
                        }
                        esperandoRespuesta = false;
                        String mensaje = record.value();
                        String pantalla = gestionarMensaje(mensaje);
                        System.out.println("\n[CENTRAL => " + idFO + "] " + pantalla);
                        System.out.print("[" + idFO + "] => ");
                    }

                    if (esperandoRespuesta && (System.currentTimeMillis() - timestampUltimaPeticion > 8000)) {
                        esperandoRespuesta = false;
                        System.out.println("\n[ERROR] Imposible conectar con WM_Central: el servidor central está fuera de servicio o no responde.");
                        System.out.print("[" + idFO + "] => ");
                    }
                }
            } catch (Exception e) {
                consumidorListo.countDown();
                System.out.println("[ERROR] Imposible conectar con WM_Central / Kafka en el hilo consumidor: " + e.getMessage());
            }
        });

        hiloConsumidor.setDaemon(true);
        hiloConsumidor.start();
    }

    public static String gestionarMensaje(String msg) {
        if (msg.startsWith("RECUPERACION#")) {
            String interno = msg.substring("RECUPERACION#".length());
            return "[RECUPERACIÓN DE SESIÓN] Resultado de su servicio mientras estaba desconectado -> " + gestionarMensaje(interno);
        }

        if (msg.startsWith("LISTA#")) {
            String payload = msg.substring("LISTA#".length());
            StringBuilder sb = new StringBuilder();
            sb.append("ESTADO DE ESTACIONES EN CENTRAL:\n");
            sb.append("  -------------------------------------------------------------------------\n");
            sb.append(String.format("  %-8s | %-18s | %-26s | %-10s\n", "ID_WS", "ESTADO", "UBICACIÓN", "OPERARIO"));
            sb.append("  -------------------------------------------------------------------------\n");

            List<String> disponibles = new ArrayList<>();
            if (!payload.trim().isEmpty()) {
                String[] filas = payload.split("\\|");
                for (String fila : filas) {
                    String[] cols = fila.split("#");
                    if (cols.length >= 3) {
                        String estId = cols[0].trim();
                        String estado = cols[1].trim();
                        String ubicacion = cols[2].trim();
                        String op = (cols.length >= 4) ? cols[3].trim() : "-";
                        sb.append(String.format("  %-8s | %-18s | %-26s | %-10s\n", estId, estado, ubicacion, op));
                        if ("DISPONIBLE".equalsIgnoreCase(estado)) {
                            disponibles.add(estId);
                        }
                    }
                }
            }
            sb.append("  -------------------------------------------------------------------------\n");
            if (disponibles.isEmpty()) {
                sb.append("  -> Estaciones DISPONIBLES para regar ahora: NINGUNA");
            } else {
                sb.append("  -> Estaciones DISPONIBLES para regar ahora: ").append(String.join(", ", disponibles));
            }
            return sb.toString();
        }

        String[] partes = msg.split("#");
        String res = partes[0].trim();
        String idWS = partes.length > 1 ? partes[1].trim() : "";
        String litros = partes.length >= 3 ? partes[2].trim() : "0.0";

        if (res.equals("ACK")) {
            return "Riego AUTORIZADO en estación " + idWS + ". Abriendo electroválvula...";
        } else if (res.equals("NACK")) {
            // Central manda el motivo real (p. ej. "WS WS_01 no disponible. WS fuera de servicio (CLIMA)")
            return "Riego DENEGADO en estación " + idWS + " ("
                    + (partes.length >= 3 && !partes[2].trim().isEmpty() ? partes[2].trim() : "No disponible, ocupada o en avería") + ").";
        } else if (res.equals("FUGA")) {
            return "¡ALERTA! FUGA detectada en estación " + idWS + ". Suministro cancelado inmediatamente (Volumen suministrado: " + litros + " litros).";
        } else {
            return "FIN DE RIEGO en estación " + idWS + " | Resumen volumen total consumido: " + litros + " litros.";
        }
    }
}
