# Registro de Prompts de IA – Water Management Network (Curso 2026/2027)

En este documento se recogen, separados por cada integrante del grupo, las consultas puntuales realizadas a la IA para depurar errores concretos durante el desarrollo y despliegue de la práctica.

---

## 1. Prompts de Carlos Oliva Castillo (`50384072L`)

### Prompt 1 – Fallo en el cálculo del LRC cuando el mensaje contiene varios delimitadores
> **Prompt:** *"Ya tengo hecha mi clase ProtocoloUtil.java con los métodos empaquetar y desempaquetar usando <STX> (0x02) y <ETX> (0x03) y el XOR carácter a carácter. Me funciona bien con tramas normales, pero en una prueba me ha dado fallo de índice al hacer indexOf(ETX) si el carácter resultante del XOR coincide casualmente con 0x03. ¿Basta con cambiar indexOf(ETX) por lastIndexOf(ETX) al extraer la posición final de los datos?"*
* **Para qué sirvió:** Cambié `indexOf(ETX)` por `lastIndexOf(ETX)` en mi método `desempaquetar()` de `ProtocoloUtil.java` para que nunca confunda el byte del LRC con el cierre de trama.

### Prompt 2 – El Monitor (WM_WS_M) se cerraba solo cuando mataba el Engine con Ctrl+C
> **Prompt:** *"En mi código de WM_WS_M.java tengo un ServerSocket que hace accept() al Engine y entra en un while(true) enviando STATUS_CHECK cada segundo. Funciona bien cuando pulso ENTER en el Engine porque me devuelve KO, pero si cierro la terminal del Engine con Ctrl+C me salta EOFException en readUTF(), entra en el catch, manda FUGA a Central y se termina el programa del Monitor. ¿Cómo coloco el try-catch dentro del bucle del ServerSocket para que al caer el Engine solo cierre ese Socket cliente y se quede esperando otro accept() sin apagar el Monitor?"*
* **Para qué sirvió:** Reorganicé mi bucle en `WM_WS_M.java` dejando `skServidor.accept()` en un `while(true)` exterior y capturando la desconexión del Engine dentro de `iniciarBucleDeSalud()`, de forma que el Monitor avisa de la fuga pero sigue vivo esperando a que el Engine vuelva a arrancar.

### Prompt 3 – Decimales con coma en vez de punto al formatear la telemetría en Windows
> **Prompt:** *"En el hilo de telemetría de mi WM_WS_E.java estoy armando el mensaje de Kafka con String.format('TELEMETRIA#%s#%.2f#%.2f#%d', idWS, caudal, volumen, timestamp). Al probarlo en mi Windows me saca '12,50' con coma porque tengo el sistema en español, y luego en Central al hacer Double.parseDouble() me salta NumberFormatException. ¿Cómo fuerzo en String.format que use siempre punto decimal sin cambiar el idioma del PC?"*
* **Para qué sirvió:** Añadí `Locale.US` como primer parámetro de `String.format(Locale.US, ...)` en `WM_WS_E.java` para evitar el `NumberFormatException` al parsear el caudal en Central.

### Prompt 4 – Error de CORS y lectura de parámetros POST en HttpServer de Java
> **Prompt:** *"He montado un pequeño servidor web en ServidorWebCentral.java con com.sun.net.httpserver.HttpServer para ver el mapa de las estaciones. Los GET de /api/estaciones me van bien, pero al pulsar el botón de regar que hace un fetch POST desde JavaScript no me lee los parámetros del body en HttpExchange. ¿Cómo se lee el InputStream del request body en HttpExchange sin librerías externas?"*
* **Para qué sirvió:** Implementé la lectura de `exchange.getRequestBody()` con `readAllBytes()` y mi función auxiliar `parseFormBody()` en `ServidorWebCentral.java`.

### Prompt 5 – Kafka se muere con error "Cannot allocate memory (errno=12)" en la instancia t3.micro de AWS
> **Prompt:** *"He subido mi contenedor de WM_Central y el de Kafka a la instancia EC2 de AWS Academy (es una t3.micro con 1 GB de RAM). Al hacer docker run del contenedor de Kafka se apaga a los 3 segundos y en docker logs me sale: OpenJDK 64-Bit Server VM warning: os::commit_memory failed; error='Not enough space' (errno=12). ¿Qué variable de entorno tengo que pasarle a la imagen de Kafka para bajarle la RAM que reserva por defecto?"*
* **Para qué sirvió:** Le pasé `-e KAFKA_HEAP_OPTS="-Xmx350M -Xms350M"` en el `docker run` de Kafka y creé un fichero `/swapfile` de 2 GB en el Ubuntu de AWS para que no se quedara sin memoria.

### Prompt 6 – Los clientes del laboratorio intentaban conectarse a la IP antigua de AWS tras reiniciar la instancia
> **Prompt:** *"He apagado y vuelto a encender la instancia EC2 de AWS y me ha cambiado la IP pública a 54.205.199.193. Cuando arranco mi WM_FO en mi ordenador pasándole la IP nueva 54.205.199.193:9092, en los logs veo que conecta al principio pero enseguida pone 'Discovered group coordinator 18.212.204.232:9092' (que era la IP de ayer) y da timeout. ¿Por qué Kafka me devuelve la IP vieja si le estoy pasando la nueva por argumentos?"*
* **Para qué sirvió:** Entendí que Kafka devuelve a los clientes la IP configurada en `KAFKA_CFG_ADVERTISED_LISTENERS` al crear el contenedor, así que hice el script `arrancar_aws.sh` con `curl -s http://checkip.amazonaws.com` para recrear el contenedor con la IP pública del día al encender AWS.

### Prompt 7 – Error UnsupportedClassVersionError (version 70.0 vs 52.0) al pasar el .jar al otro ordenador
> **Prompt:** *"He compilado mis clases en mi portátil y al pasarle el proyecto a mi compañero para probarlo en dos ordenadores nos salta: UnsupportedClassVersionError: WM_FO has been compiled by a more recent version of the Java Runtime (class file version 70.0), this version only recognizes up to 52.0. ¿Qué flag le pongo a mi javac para que genere los .class compatibles con Java 8 y no tengamos que recompilar en los ordenadores del laboratorio?"*
* **Para qué sirvió:** Compilé el proyecto con `javac --release 8` para generar el bytecode en versión `52.0` dentro de `lib/WaterManagement.jar`, compatible con cualquier versión de Java instalada en el laboratorio.

### Prompt 8 – Reestructurar el repo guiado paso a paso: una sola copia del código, `common/` y un Dockerfile por módulo (issue #3)
> **Prompt:** *"Actúa como tutor de Sistemas Distribuidos. Voy a reestructurar a mano el repo de mi práctica (Java, Kafka, SQLite, Docker). NO edites ningún fichero ni me des el proyecto reescrito: guíame UN paso cada vez. En cada paso dime qué hacer, por qué, un fragmento corto de ejemplo si hace falta y cómo compruebo que no he roto nada. Espera a que te diga 'hecho' (o te pegue un error) antes de pasar al siguiente. En la defensa me pueden preguntar cualquier línea, así que explícame el porqué de cada decisión.*
>
> *Situación actual: los .java de la raíz (GestorCentral, HiloServidor, ServidorWebCentral, WM_Central, ProtocoloUtil, WM_FO, WM_WS_E, WM_WS_M) son copia de los de WM_Central/, WM_WS/ y WM_FO/, y ProtocoloUtil.java está 3 veces. Los Dockerfile de la raíz compilan los .java de la raíz; deploy.yml usa ./Dockerfile y los docker-compose usan esos Dockerfile. Los .ps1 del laboratorio arrancan con lib/WaterManagement.jar, precompilado para Java 8. kafka-clients.jar está en la raíz y en lib/; slf4j-api.jar y slf4j-simple.jar solo en la raíz. Todo está en el paquete por defecto y WM_FO no usa ProtocoloUtil. db/volumen_WS_*.dat los genera el Engine y están commiteados.*
>
> *Objetivo (issue #3): 1) una sola copia de cada clase; 2) carpeta common/ con ProtocoloUtil, sin packages, compilando cada módulo con sus fuentes + common/*.java; 3) jars de terceros solo en lib/ y fuera lib/WaterManagement.jar; 4) build.sh y build.ps1 que compilen a out/<modulo> con javac --release 17 -encoding UTF-8 -cp "lib/*"; 5) un Dockerfile multi-stage JDK 17 → JRE 17 por módulo dentro de su carpeta, con la raíz como contexto, conservando ENV/EXPOSE/ENTRYPOINT y el ${PORT:-8081}; 6) compose, .ps1, README y deploy.yml apuntando a lo nuevo; 7) .gitignore con out/ y db/*.dat (git rm --cached) y .dockerignore con out/, db/, *.class; 8) todo en Java 17.*
>
> *Orden: 0) rama feature/3-unificar-codigo desde develop puesta al día con main; 1) foto inicial (diff + docker compose build); 2) common/ con git mv; 3) jars a lib/; 4) build.sh/build.ps1 comprobando con javap la major version 61; 5) Dockerfile de Central (el resto los hago yo y me los revisas); 6) compose; 7) borrar lo viejo; 8) .ps1 y README; 9) .gitignore/.dockerignore; 10) CI; 11) prueba final con docker compose, riego WS_01#10 y telemetría en http://localhost:8081; 12) PR hacia develop con 'Closes #3'. Un commit por paso con el mensaje propuesto por ti, y al terminar hazme 3 preguntas tipo defensa y corrígeme."*
* **Para qué sirvió:** Eliminé los duplicados de la raíz, creé la carpeta `common/` y los scripts de compilación en Java 17 junto a un Dockerfile independiente por módulo.

### Nota general (Release 2) – Uso de Claude Code como asistente en el repositorio
En la Release 2 usé **Claude Code** (un asistente de IA que trabaja dentro del repositorio: lee el código, ejecuta comandos y propone o aplica cambios). Los commits en los que intervino llevan la línea `Co-Authored-By: Claude`. Lo usé para:
* **Entender y aplicar cambios paso a paso** (fase 0 y WM_Registry, prompts 9-12): me explicaba qué cambiar, dónde y por qué, y yo aplicaba o validaba cada paso.
* **Implementar issues completas a partir de mis indicaciones** (prompts 13-18), que después revisé con la batería de pruebas y con revisiones de código.
* **Integrar el trabajo de Nael**: resolver colisiones al mezclar ramas y comprobar que no se perdía nada de ninguno de los dos.
* **Gestión del repositorio**: marcar como resueltas las issues terminadas y mantener `develop` al día.
* **Pruebas y despliegue**: la batería automática `pruebas/smoke.sh` (234 comprobaciones), el ensayo del despliegue y la puesta en marcha y comprobación de la parte Cloud en AWS (prompt 19).

Todo el código lo he revisado y probado, y sé explicarlo (ver la memoria y la defensa).

### Prompt 9 – Análisis del estado del proyecto y reparto de tareas
> **Prompt:** *"Analiza las issues, el repo, el progreso y qué tareas puedo hacer. ¿Esas son de mis tareas? Si es así empecemos con ello: proponme las modificaciones y las voy haciendo, explícame qué estamos cambiando, dónde y por qué."*
* **Para qué sirvió:** Revisamos la hoja de ruta de la R2 y las issues asignadas a cada uno, y empecé por mi fase 0 (#4, #5, #6) entendiendo cada cambio antes de aplicarlo.

### Prompt 10 – Punto único de órdenes a los Engine (#4)
> **Prompt:** *"He hecho el paso 1 (iniciarRiego y pararRiego en WM_Central). ¿Por qué hay que quitar el productor de Kafka del panel web? Cambia esas líneas."*
* **Para qué sirvió:** Entendí que si cada estación va a tener su propia clave AES, todas las órdenes deben salir de un único sitio que conozca las claves (WM_Central.enviarEngine), y que el panel web tenía hilos con Thread.sleep que mandaban paradas fantasma.

### Prompt 11 – IP de origen y handshake Monitor-Engine (#5, #6)
> **Prompt:** *"Venga, mismo proceso con la 6, me vas diciendo y explicando paso a paso. Añade los envíos de HELLO."*
* **Para qué sirvió:** El Engine dejó de recibir su ID por argumento: lo recibe del Monitor con HELLO#id, y quedaron preparados KEY# y KEY_REVOKED para el cifrado. La IP de origen viaja en la cabecera Kafka ip para la auditoría.

### Prompt 12 – WM_Registry paso a paso (#12)
> **Prompt:** *"Sí, empieza con el paso 1 (esqueleto del Registry) … sigue con el paso 2 (alta) … paso 3 (GET, PUT, DELETE) … paso 4 (Dockerfile y BD compartida con Central) … paso 5 (pruebas)."*
* **Para qué sirvió:** Construí la API REST del Registry entendiendo cada código HTTP (201 con Location, 409 detectado en el INSERT, 204, 404), por qué el token se genera con SecureRandom y en la BD solo se guarda su SHA-256, y cómo compartir el fichero SQLite entre dos contenedores (volumen + WAL).

### Prompt 13 – HTTPS en el Registry y menú del Monitor (#15)
> **Prompt:** *"Sí, hazla entera de una. (sobre la issue #15: Registry en HTTPS + cliente HTTPS y menú en el Monitor)"*
* **Para qué sirvió:** Certificado autofirmado con keytool (keystore en el servidor, truststore en los clientes, SAN con la IP), cliente HTTPS que no desactiva la verificación y menú del Monitor con el token en cred_<ID>.txt. Pedí también las pruebas negativas (certificado ajeno, IP fuera del certificado).

### Prompt 14 – Front en Node.js y reacción al clima (#22, #23)
> **Prompt:** *"Sí, hazla entera de una (Front en Node que consume API_Central) y después la #23 (alertas de clima)."*
* **Para qué sirvió:** El Front hace de pasarela hacia API_Central (el navegador nunca habla con Central) y una alerta de clima durante un riego no lo corta: se aplica al terminar (pendiente_parada). Se arregló además un fallo previo: bloquear una estación mientras regaba la dejaba en REGANDO para siempre.

### Prompt 15 – Integrar lo de Nael y cerrar la seguridad (#19, #20, #26-#28)
> **Prompt:** *"Hay que acabarla cuanto antes, hagamos para que solo quede una fase para mañana, métele, mira qué ha hecho Nael y le damos."*
* **Para qué sirvió:** Al integrar el trabajo de Nael (#13, #16, #18, #24) aparecieron un agujero (seguía aceptándose REGISTRO# sin token) y la clave AES impresa en el log del Monitor. Se hicieron el cifrado de Kafka por estación, el cifrado del socket con revocación y la auditoría. La #20 la hicimos los dos a la vez y nos quedamos con la versión integrada.

### Prompt 16 – Revisión crítica antes de dar algo por bueno
> **Prompt:** *"Revisa el código buscando fallos y, para cada uno, intenta demostrar que no es real antes de darlo por bueno."*
* **Para qué sirvió:** Encontró fallos reales que las pruebas no veían, por ejemplo que revocar una clave pisaba un bloqueo manual porque solo se guardaba un motivo de fuera de servicio. Se rediseñó con una columna por causa (bloqueo_central, revocada, alerta_clima).

### Prompt 17 – Qué falta para la rúbrica
> **Prompt:** *"Haz un md de qué issues faltan y qué falta para completar al 100% la rúbrica."*
* **Para qué sirvió:** Contrastar punto por punto la guía de corrección con el código: salieron los tokens sin caducidad, la API del Registry sin autenticación, los mensajes de error que la guía pide literalmente y que no había un despliegue cloud probado.

### Prompt 18 – Terminar mis tareas pendientes
> **Prompt:** *"Acaba todas mis tareas, que mi parte esté acabada y mañana me centro en probar cosas y finiquitar."*
* **Para qué sirvió:** Tokens con caducidad y renovación, API del Registry autenticada (clave de alta y token Bearer), demo de clave cambiada en un solo extremo (opciones 4/5 del Engine), mensajes de error y de restauración en todos los módulos, interruptor de API_Central en la consola, panel con riegos en curso y estado del token, y el script de despliegue en la nube. Todo validado con la batería de pruebas.

### Prompt 19 – Despliegue en AWS y pruebas integradas
> **Prompt:** *"Lo vamos a hacer en AWS, hay que acabarlo ya … comprueba que funciona todo, haz las capturas y mira si cumplimos la rúbrica."*
* **Para qué sirvió:** Desplegamos la parte Cloud en EC2 con deploy/ec2_desplegar.sh, abrimos los puertos del Security Group y probamos desde fuera el escenario completo (altas, autenticación, riegos cifrados, revocación, caídas de cada componente), que es de donde salen las capturas de la sección 5.

---

## 2. Prompts de Nael Alba (`48804733K`)

### Prompt 1 – Doble ejecución de consultas SQLite al inicializar el patrón Singleton en `GestorCentral`
> **Prompt:** *"En mi clase `GestorCentral.java` he implementado un patrón Singleton con `getInstance()`. Dentro del constructor privado llamo a `crearTablasIniciales()` y a `cargarDatos()` (que hace un UPDATE masivo poniendo las estaciones en 'DESCONECTADA'). Sin embargo, al arrancar `WM_Central.java` hago `if(GestorCentral.getInstance().cargarDatos())` para verificar que la base de datos responde antes de levantar los sockets. ¿Esto provoca que la consulta UPDATE se ejecute dos veces seguidas en disco, y por qué es mejor separar la inicialización de la conexión en el constructor de la carga de estados?"*
* **Para qué sirvió:** Comprendí el flujo exacto de la instanciación perezosa (*lazy initialization*) del Singleton y eliminé la llamada redundante a `cargarDatos()` dentro del constructor de `GestorCentral.java`, manteniendo únicamente la verificación booleana en el `main` de `WM_Central.java`.

### Prompt 2 – Desacoplamiento entre la capa de persistencia (`GestorCentral`) y las acciones de red (`WM_Central`)
> **Prompt:** *"En el método `procesarPeticion()` de mi `GestorCentral.java`, cuando recibo un mensaje de `FUGA#idWS` o `BLOQUEAR#idWS`, necesito saber si la estación estaba en estado `REGANDO` para mandar una orden de parada por Kafka (`PARAR_RIEGO`) y avisar al operario. Si llamo directamente a `WM_Central.cortarAguaFuga(idWS)` desde dentro de `GestorCentral`, acoplo la base de datos con la lógica de Kafka. ¿Cómo puedo estructurar la respuesta de `procesarPeticion()` para que `GestorCentral` solo actualice SQLite y sea `HiloServidor` o `WM_Central` quien decida si tiene que enviar mensajes por red?"*
* **Para qué sirvió:** Diseñé un protocolo de retorno compuesto (`<ACK>#R` si estaba regando y `<ACK>#D` si estaba disponible) en los casos `FUGA` y `BLOQUEAR` de `GestorCentral.java`, logrando desacoplar la base de datos SQLite de los productores de Kafka.


### Prompt 3 – Error en la condición booleana al filtrar mensajes de Kafka por clave (`record.key()`) en `WM_FO`
> **Prompt:** *"En el hilo consumidor de mi `WM_FO.java` me suscribo al topic `respuestas_riego` con `group.id` igual a `'grupo-fo-' + idFO`. Como la Central publica las respuestas usando el `idFO` como clave del `ProducerRecord`, he puesto este filtro en el bucle: `if(record.key() != null || !record.key().equals(idFO)) continue;`. Al probarlo, el operario ignora absolutamente todos los mensajes aunque vayan dirigidos a su ID. ¿Qué falla en la lógica booleana de ese `if` y cómo actúa el cortocircuito con los nulos?"*
* **Para qué sirvió:** Detecté que al usar `!= null` con un operador `||` (OR), cualquier mensaje válido con clave evaluaba la primera condición como `true` y ejecutaba el `continue`. Lo corregí a `if (record.key() == null || !record.key().equals(idFO))` para descartar nulos de forma segura sin producir `NullPointerException`.

### Prompt 4 – Sincronización entre el hilo lector de ficheros y el consumidor de Kafka usando `CompletableFuture`
> **Prompt:** *"Cuando mi `WM_FO.java` lee órdenes secuenciales desde un fichero en `ejecutarFichero()`, mi método `enviarKafka()` enviaba el mensaje y hacía un `Thread.sleep(4000)` fijo, lo que provocaba que se lanzara la siguiente línea del fichero antes de que terminara el riego actual en la Central. Me han sugerido usar un `CountDownLatch` o un `CompletableFuture<String> esperaRespuesta` compartido con el hilo consumidor. ¿Cómo funciona teóricamente el bloqueo con `esperaRespuesta.get()` y el desbloqueo con `esperaRespuesta.complete()`, y cómo calculo el timeout para que no salte un error si el riego dura varios minutos pero tampoco se quede en deadlock si la Central se cae?"*
* **Para qué sirvió:** Sustituí la espera ciega por una barrera de sincronización real con `CompletableFuture`, despertando al hilo principal únicamente cuando el consumidor recibe `FIN_RIEGO`, `NACK` o `FUGA`, y ajustando un *timeout* dinámico en función de la duración del riego (`duracion + 1` minutos) antes de ejecutar los 4 segundos de pausa.

### Prompt 5 – Inconsistencia en la validación de riego indefinido (`duracion = 0`) y cierre prematuro por `setDaemon(true)`
> **Prompt:** *"Tengo dos dudas de depuración: 1) En `WM_FO.java`, cuando el usuario escribe solo `WS_01` para riego indefinido, mi código llama internamente a `ejecutarTarea(idWS, '0')`, pero si el usuario escribe explícitamente `WS_01#0`, pasa por mi método `numeroValido()` que tiene `return duracion > 0` y lo rechaza. 2) En `WM_Central.java`, si marco el `hiloSocket` y los hilos consumidores de Kafka con `setDaemon(true)` mientras aún no he puesto el bucle de la interfaz en el `main`, el programa se cierra nada más arrancar. ¿Por qué ocurre esto a nivel de la JVM?"*
* **Para qué sirvió:** Ajusté `numeroValido()` a `duracion >= 0` para dar coherencia a las órdenes de riego infinito explícitas e implícitas, y comprendí que la JVM se apaga automáticamente cuando solo quedan *Daemon Threads* vivos si el hilo principal (`main`) finaliza sin quedarse bloqueado en un menú o interfaz gráfica.

### Prompt 6 – Diseño teórico del patrón Request-Reply sobre Kafka para el flujo de comunicación y comando `LISTAR`
> **Prompt:** *"Necesito plantear el diagrama de flujo de comunicación y la implementación teórica para que un operario (`WM_FO`) pueda consultar las estaciones disponibles en la Central mediante un comando `LISTAR`. Siendo Kafka un bus asíncrono de mensajería y no una base de datos directa, ¿cómo se diseña un patrón Request-Reply sobre los topics `peticiones_riego` y `respuestas_riego` reutilizando `obtenerEstaciones()` de `GestorCentral`, y cómo debo serializar la lista en un solo String sin que colisione con el separador `#` que ya uso en el resto de tramas?"*
* **Para qué sirvió:** Definí la arquitectura de comunicación para peticiones de consulta en Kafka, utilizando un delimitador secundario (`@`) para empaquetar las tuplas de estaciones desde `WM_Central` y enrutando la respuesta de vuelta exclusivamente al operario solicitante mediante la clave `idFO`.

### Prompt 7 – Diseño del diagrama de comunicaciones entre Central, Monitor y Engine
> **Prompt:** *"Necesito generar un diagrama de secuencia y arquitectura en Mermaid.js que detalle exclusivamente el subsistema de la estación de riego. En mi proyecto (Water Management Network), la estación tiene dos componentes: el Engine (WM_WS_E) y el Monitor (WM_WS_M). Quiero que el diagrama muestre 3 flujos clave: 1) El Monitor actúa como cliente Socket hacia WM_Central enviando el `REGISTRO` y simultáneamente como servidor Socket aceptando la conexión del Engine para enviarle `STATUS_CHECK` por un hilo dedicado. 2) El flujo de riego normal, donde WM_Central envía `INICIAR_RIEGO` / `PARAR_RIEGO` por Kafka (topic `ordenes-riego`) y el Engine responde publicando en `telemetria-estaciones`. 3) El flujo de fallo: si el Engine cae abruptamente, el Monitor lo detecta por `EOFException` en el Socket, envía la trama de `FUGA` a HiloServidor en la Central, y WM_Central procede a cortar el agua enviando el paro por Kafka."*
* **Para qué sirvió:** Me permitió entender el flujo de comunicaciones entre los diferentes componentes del proyecto.

### Prompt 8 – Error de base de datos bloqueada en SQLite y conflicto al reactivar estaciones
> **Prompt:** *"Ahora que `WM_Registry` y `WM_Central` escriben sobre el mismo fichero `watermanagement.db`, a veces al registrar una estación mientras la Central está actualizando estados me salta un error de `SQLITE_BUSY` / database is locked. Además, se me está liando la lógica de `FUERA_DE_SERVICIO` porque ahora puede ser por bloqueo manual, por lluvia/helada o por revocación, y no quiero que al quitarse una alerta de clima se reactive una estación que yo había bloqueado a mano. ¿Por qué ocurre ese bloqueo en SQLite y cómo puedo organizar los estados para no pisar un motivo con otro?"*
* **Para qué sirvió:** Activé el modo WAL con `busy_timeout` al abrir la conexión en `GestorCentral.java`, añadí las columnas de motivo/alerta/parada pendiente y centralicé todas las transiciones en un único método `cambiarEstado(idWS, nuevo, motivo)`.

### Prompt 9 – El navegador bloquea las peticiones desde el Front hacia `ApiCentral`
> **Prompt:** *"He sacado todo el HTML del dashboard de `ServidorWebCentral.java` a un `index.html` aparte y dejado Java solo devolviendo JSON en el puerto 8081 (`ApiCentral`). El problema es que al abrir la página en el navegador, en la consola me sale un error rojo de CORS y veo peticiones `OPTIONS` antes de los `PUT` y `DELETE` que no llegan a ejecutarse. ¿Por qué el navegador hace eso y cómo se permite en `HttpServer` de Java?"*
* **Para qué sirvió:** Entendí cómo funciona el *preflight* de CORS, añadí las cabeceras `Access-Control-Allow-*` respondiendo `204` a las peticiones `OPTIONS`, y terminé los endpoints REST de consulta (`/api/operarios`, `/api/riegos`, `/api/auditoria` y `/api/clima`).

### Prompt 10 – Elección del modo de cifrado AES y cómo detectar una clave revocada en caliente
> **Prompt:** *"Para cifrar los `PING` y `FUGA` del socket y los mensajes de Kafka tengo claro usar AES-256, pero dudo entre modo CBC o GCM para justificarlo en la memoria frente a ataques MITM. Además, cuando revoco la clave de una estación desde la consola de Central, el `HiloServidor` que ya estaba abierto seguía aceptando sus `PING` como si nada."*
* **Para qué sirvió:** Elegí AES-256-GCM en `common/CryptoUtil.java` y cambié `HiloServidor` para consultar la clave actual en la BD en cada mensaje, devolviendo `<NACK>#REAUTH` en cuanto se borra.

### Prompt 11 – Cómo estructurar `WM_W` para cambiar ciudades sin reiniciar y no pasarse de peticiones
> **Prompt:** *"En `WM_W` tengo que consultar OpenWeather cada 4 segundos para cada estación, pero también necesito un menú por consola para que el profesor pueda cambiar la ciudad de cualquier estación en caliente sin reiniciar nada. Me preocupa quedarme sin cuota si varias estaciones están en la misma ciudad y que el menú choque con el hilo que consulta cada 4 segundos. ¿Que puedo hacer para evitar estar avisando a `ApiCentral` cada 4 segundos si el tiempo no ha cambiado?"*
* **Para qué sirvió:** Usé mapas en `WM_W.java` para compartir las ciudades entre el menú y el temporizador, agrupé las consultas por ciudades únicas y guardé el estado previo de alerta de cada estación para llamar a `PUT` o `DELETE /api/alertas/{id}` solo cuando hay un cambio.
