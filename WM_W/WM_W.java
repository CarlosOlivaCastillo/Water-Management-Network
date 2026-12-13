import java.io.*;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.regex.*;



public class WM_W {
    private static final ConcurrentHashMap<String, String> ciudadesPorWS = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, Boolean> alertasActivas = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, String> ultimoClimaCiudad = new ConcurrentHashMap<>();

    private static final Set<String> CLIMA_ADVERSO = Set.of("Rain", "Drizzle", "Thunderstorm", "Snow");

    private static String apiKey;
    private static String apiCentralUrl;
    private static String rutaCiudades;
    private static final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(4)).build();



    public static void main(String[] args) {
        apiKey = System.getenv("OPENWEATHER_API_KEY");
        if (apiKey == null || apiKey.isEmpty()){
            System.err.println("[WM_W] ERROR: Define la variable de entorno OPENWEATHER_API_KEY");
            System.exit(1);
        }
        apiCentralUrl = env("API_CENTRAL_URL", "http://localhost:8081").replaceAll("/+$", "");
        rutaCiudades = env("CIUDADES_FILE", "WM_W/ciudades.txt");
        cargarCiudades();

        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleAtFixedRate(WM_W::consultarYNotificar, 0, 4, TimeUnit.SECONDS);

        ejecutarMenu();
        scheduler.shutdownNow();
    }


    private static void cargarCiudades() {
        try {
            Path dir = Path.of(rutaCiudades);
            if (!Files.exists(dir)) {
                System.out.println("[WM_W] No existe " + rutaCiudades + ", iniciando vacío.");
                return;
            }
            for (String linea : Files.readAllLines(dir, StandardCharsets.UTF_8)) {
                linea = linea.trim();
                if (linea.isEmpty() || linea.startsWith("#")) continue;
                String[] partes = linea.split("#", 2);
                if (partes.length == 2) {
                    ciudadesPorWS.put(partes[0].trim(), partes[1].trim());
                }
            }
            System.out.println("[WM_W] Cargadas " + ciudadesPorWS.size() + " estaciones desde " + rutaCiudades);
        } catch (IOException e) {
            System.err.println("[WM_W] Error leyendo " + rutaCiudades + ": " + e.getMessage());
        }
    }

    private static void consultarYNotificar() {
        if (ciudadesPorWS.isEmpty()) return;

        // Consultar una sola vez cada ciudad
        Set<String> ciudadesUnicas = new HashSet<>(ciudadesPorWS.values());
        Map<String, String> motivoPorCiudad = new HashMap<>();

        for (String ciudad : ciudadesUnicas) {
            String motivo = consultarOpenWeather(ciudad);
            if (motivo != null && !motivo.equals("ERROR")) {
                motivoPorCiudad.put(ciudad, motivo);
            }
        }

        // NOTIFICAR SOLO SI CAMBIA SU ESTADO
        for (Map.Entry<String, String> entry : ciudadesPorWS.entrySet()) {
            String idWS = entry.getKey();
            String ciudad = entry.getValue();
            if (!motivoPorCiudad.containsKey(ciudad)) continue;

            String motivo = motivoPorCiudad.get(ciudad);
            boolean hayAlerta = !motivo.isEmpty();
            boolean alertaPrevia = alertasActivas.getOrDefault(idWS, false);

            if (hayAlerta != alertaPrevia) {
                if (enviarAlertaCentral(idWS, hayAlerta, motivo)) {
                    alertasActivas.put(idWS, hayAlerta);
                }
            }
        }
    }

    private static String consultarOpenWeather(String ciudad) {
        try {
            String q = URLEncoder.encode(ciudad, StandardCharsets.UTF_8);
            String url = "https://api.openweathermap.org/data/2.5/weather?q=" + q + "&units=metric&appid=" + apiKey;
            HttpRequest req = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(4)).GET().build();
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());

            if (resp.statusCode() != 200) {
                ultimoClimaCiudad.put(ciudad, "HTTP " + resp.statusCode());
                return "ERROR";
            }

            String body = resp.body();
            Double temp = extraerDouble(body, "\"temp\"\\s*:\\s*(-?\\d+(?:\\.\\d+)?)");
            String mainWeather = extraerString(body, "\"weather\"\\s*:\\s*\\[\\s*\\{[^}]*\"main\"\\s*:\\s*\"([^\"]+)\"");

            ultimoClimaCiudad.put(ciudad, String.format(Locale.US, "%.1f C (%s)", temp != null ? temp : 0.0, mainWeather));

            if (temp != null && temp < 0.0) {
                return "Helada (" + String.format(Locale.US, "%.1fC", temp) + ")";
            }
            if (mainWeather != null && CLIMA_ADVERSO.contains(mainWeather)) {
                return mainWeather;
            }
            return "";
        } catch (Exception e) {
            return "ERROR";
        }
    }

    private static boolean enviarAlertaCentral(String idWS, boolean activar, String motivo) {
        try {
            String url = apiCentralUrl + "/api/alertas/" + URLEncoder.encode(idWS, StandardCharsets.UTF_8);
            HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(4));

            if (activar) {
                String json = "{\"motivo\":\"" + motivo.replace("\"", "") + "\"}";
                b.header("Content-Type", "application/json")
                 .PUT(HttpRequest.BodyPublishers.ofString(json));
            } else {
                b.DELETE();
            }

            HttpResponse<String> resp = http.send(b.build(), HttpResponse.BodyHandlers.ofString());

            System.out.println("\n[WM_W] " + (activar ? "ALERTA ACTIVADA" : "ALERTA CANCELADA")
                    + " -> " + idWS + " (" + (activar ? motivo : "Clima favorable") + ") [HTTP " + resp.statusCode() + "]");
            return resp.statusCode() == 200;
        } catch (Exception e) {
            System.err.println("[WM_W] Error notificando a ApiCentral (" + idWS + "): " + e.getMessage());
            return false;
        }
    }


    private static void ejecutarMenu() {
        Scanner sc = new Scanner(System.in);
        while (true) {
            System.out.println("\n=== WM_W (Weather Control Office) ===");
            System.out.println("1. Ver estado de estaciones y clima");
            System.out.println("2. Cambiar ciudad de una WS (en caliente)");
            System.out.println("3. Recargar ciudades.txt");
            System.out.println("4. Ver ciudades recomendadas para pruebas (frias/lluvia)");
            System.out.println("0. Salir");
            System.out.print("Opción: ");
            String op = sc.nextLine().trim();

            if ("1".equals(op)) {
                ciudadesPorWS.forEach((ws, ciudad) -> {
                    boolean al = alertasActivas.getOrDefault(ws, false);
                    String clima = ultimoClimaCiudad.getOrDefault(ciudad, "Sin consultar");
                    System.out.println(" - " + ws + " | " + ciudad + " | " + clima + " | Alerta: " + (al ? "SI" : "NO"));
                });
            } else if ("2".equals(op)) {
                System.out.print("ID de la WS (ej: WS_01): ");
                String id = sc.nextLine().trim();
                System.out.print("Nueva ciudad (ej: Yakutsk): ");
                String nueva = sc.nextLine().trim();
                if (!id.isEmpty() && !nueva.isEmpty()) {
                    ciudadesPorWS.put(id, nueva);
                    System.out.println("[WM_W] Ciudad de " + id + " cambiada a " + nueva + " (se aplicará en <=4s).");
                }
            } else if ("3".equals(op)) {
                cargarCiudades();
            } else if ("4".equals(op)) {
                System.out.println("Frias (<0C): Yakutsk, Norilsk, Murmansk, Fairbanks, Tromso, Yellowknife");
                System.out.println("Lluvia/Nieve: Bergen, London, Seattle, Reykjavik, Glasgow");
            } else if ("0".equals(op)) {
                break;
            }
        }
    }

    private static Double extraerDouble(String text, String regex) {
        Matcher m = Pattern.compile(regex).matcher(text);
        return m.find() ? Double.parseDouble(m.group(1)) : null;
    }

    private static String extraerString(String text, String regex) {
        Matcher m = Pattern.compile(regex).matcher(text);
        return m.find() ? m.group(1) : null;
    }

    private static String env(String k, String def) {
        String v = System.getenv(k);
        return (v == null || v.isBlank()) ? def : v;
    }

}