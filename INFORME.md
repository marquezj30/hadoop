# Primer avance — WordCount con Hadoop MapReduce y prueba de escalabilidad

**Integrantes del equipo:**

- Johan Márquez Zúñiga
- Facundo Sanz Palomino
- Gabriel Jara Zapana
- Anthony Cervantes Cohaila

---

## 1. Objetivo

Implementar y ejecutar una aplicación basada en **Hadoop** que procese un conjunto de
archivos de texto y calcule la frecuencia de cada palabra (algoritmo **WordCount**).
El avance tiene dos partes:

1. **Funcionalidad:** el job WordCount implementado con **Hadoop Streaming** y Python,
   primero validado en modo local dentro de Docker.
2. **Escalabilidad:** el mismo código ejecutado sobre un **clúster pseudo-distribuido**
   (HDFS + YARN en Docker Compose) con **1 GB de datos**, comparando número de
   reducers y probando tolerancia a fallos al apagar un DataNode.

Además se documenta qué hace cada componente del clúster, cómo se distribuye el
trabajo y cómo se midió el consumo del equipo.

---

## 2. Marco teórico y glosario

### 2.1 Componentes principales

| Componente | Qué es | Para qué sirve en este proyecto |
|---|---|---|
| **HDFS** | Sistema de archivos distribuido. | Guarda los 1 GB en bloques de 128 MB y los replica 3 veces. |
| **NameNode** | Nodo maestro de HDFS. | Guarda el índice: qué archivos hay y en qué DataNodes está cada bloque. UI `:9870`. |
| **DataNode** | Nodo de almacenamiento. | Guarda los bloques reales. Hay 3 (`datanode1`, `datanode2`, `datanode3`). |
| **Bloque** | Unidad de almacenamiento de HDFS. | 128 MB, definido en `hdfs-site.xml`. 1 GB = 8 bloques. |
| **Split** | Porción de entrada que procesa un mapper. | Aquí 1 archivo = 1 bloque = 1 split, por eso hay 8 mappers. |
| **Replicación** | Copias de cada bloque. | Factor 3: si falla un DataNode, los datos siguen disponibles. |
| **YARN** | Gestor de recursos del clúster. | Decide cuántos contenedores se crean, con cuánta CPU/RAM y dónde. |
| **ResourceManager** | Nodo maestro de YARN. | Recibe el job y asigna recursos. UI `:8088`. |
| **NodeManager** | Agente de YARN en cada nodo. | Arranca y vigila los contenedores, limita su memoria y sirve el shuffle. UI `:8042`. Hay 3. |
| **ApplicationMaster (AM)** | Coordinador del job. | Pide los 8 contenedores de map y los 4 de reduce; vive durante todo el job. |
| **Contenedor** | Unidad de recursos asignada por YARN. | 1 GB de RAM y 1 vCore. Dentro corre un mapper o un reducer. |
| **MapReduce** | Modelo de procesamiento por lotes. | Divide el trabajo en fases *map*, *shuffle & sort* y *reduce*. |
| **Hadoop Streaming** | Utilidad de Hadoop. | Permite que mapper y reducer estén escritos en Python y se comuniquen por `stdin`/`stdout`. |
| **Mapper** | Programa de la fase Map. | Lee un split y emite `palabra<TAB>1`. No cuenta el total. |
| **Reducer** | Programa de la fase Reduce. | Recibe los pares ordenados, suma los `1` y emite `palabra<TAB>total`. |
| **Shuffle & Sort** | Etapa intermedia de Hadoop. | Ordena y agrupa por clave y mueve los datos de los mappers a los reducers. |
| **Partición** | Reparto de claves entre reducers. | `hash(palabra) % 4` decide qué reducer procesa cada palabra; todas sus apariciones van al mismo sitio. |
| **HistoryServer** | Servicio de historial de jobs. | Permite ver contadores y estados en `:19888`. |
| **Cliente** | Contenedor `hadoop-client`. | Desde ahí se suben los datos y se lanza el job. |
| **Docker Compose** | Herramienta para levantar varios contenedores. | Crea los 10 servicios con una sola orden a partir de `docker-compose.yml`. |
| **Imagen `apache/hadoop:3`** | Imagen base. | Trae Hadoop 3.3.6, Java 8, Python 2.7 y el JAR de Streaming; evita instalar Hadoop en Windows. |
| **`generar_datos.py`** | Generador reproducible. | Crea los 8 archivos de 128 MB a partir de las 6 líneas originales. |
| **`ejecutar-job.sh`** | Script de lanzamiento. | Pasa entrada, salida, reducers y nombre del job sin problemas de comillas. |
| **`hadoop-config/`** | Configuración compartida. | `core-site.xml`, `hdfs-site.xml`, `yarn-site.xml`, `mapred-site.xml`, `capacity-scheduler.xml` y `log4j.properties`. |
| **`docker stats` / Administrador de tareas** | Herramientas de medición. | Miden CPU y RAM para ver hasta dónde se lleva el dispositivo. |
| **`INFORME.md`** | Documento único del avance. | Contiene teoría, comandos, evidencia y conclusiones. |

### 2.2 Quién guarda y quién ejecuta

```
HDFS (almacenamiento)                 YARN (cómputo)
┌────────────────────┐                ┌──────────────────────┐
│ NameNode: índice   │                │ ResourceManager:     │
│ 8 bloques, réplica │                │ decide recursos      │
└─────────┬──────────┘                └──────────┬───────────┘
          │                                      │
┌─────────▼──────────┐                ┌──────────▼───────────┐
│ 3 DataNodes       │  ← leen        │ 3 NodeManagers       │
│ guardan bloques   │    mappers     │ ejecutan contenedores│
└────────────────────┘                └──────────────────────┘
          \                                  /
           \        MapReduce corre arriba  /
            ────────────────────────────────
```

> **HDFS guarda los datos. YARN ejecuta el código. MapReduce es la aplicación que corre
> sobre YARN y lee desde HDFS.**

Un job MapReduce tiene tres etapas:

1. **Map:** cada *split* es procesado por un mapper que emite pares `(clave, valor)`.
2. **Shuffle & Sort:** Hadoop agrupa y ordena los pares por clave.
3. **Reduce:** el reducer agrega los valores y produce la salida final.

En Streaming el contrato es textual: `clave<TAB>valor` por `stdout` del mapper y el
reducer recibe por `stdin` las líneas ya ordenadas.

---

## 3. Descripción de la aplicación

- **Entrada pequeña:** `input/texto1.txt` y `input/texto2.txt` (6 líneas, 330 bytes).
- **Entrada grande:** generada por `generar_datos.py`, 8 archivos de 128 MB (1 GB).
- **Mapper (`mapper.py`):** minúsculas, separación por espacios, limpieza de puntuación
  y emisión de `palabra<TAB>1`.
- **Reducer (`reducer.py`):** suma los `1` de cada palabra ordenada.
- **Salida:** `output-local/part-00000` en modo local; `/user/hadoop/salida/part-*`
  en el clúster.

### 3.1 Diagrama del clúster

```
Docker Compose (red hadoop-net)
┌────────────┐  ┌──────────┐ ┌──────────┐ ┌──────────┐
│ NameNode   │  │ DataNode1│ │ DataNode2│ │ DataNode3│   HDFS, réplica 3
│ :9870      │  │ :9864    │ │          │ │          │
└─────┬──────┘  └──────────┘ └──────────┘ └──────────┘
      │
┌─────▼──────────┐  ┌────────────┐ ┌────────────┐ ┌────────────┐
│ ResourceManager│  │ NodeManager│ │ NodeManager│ │ NodeManager│   YARN
│ :8088          │  │ :8042      │ │            │ │            │
└────────────────┘  └────────────┘ └────────────┘ └────────────┘
                            ▲
                    ┌───────┴────────┐
                    │ cliente/edge   │  hdfs dfs -put, hadoop jar, yarn logs
                    └────────────────┘

1 GB (8 archivos × 128 MB) → 8 splits → 8 mappers → 4 reducers
```

### 3.2 Estructura del proyecto

```
hadoop-wordcount/
├── docker-compose.yml        # Clúster: NameNode, 3 DataNodes, RM, 3 NMs, HistoryServer y cliente
├── hadoop-config/            # Configuración HDFS/YARN y logs
├── generar_datos.py          # Generador reproducible del corpus de 1 GB
├── ejecutar-job.sh           # Lanza el job dentro del contenedor cliente
├── input/                    # texto1.txt y texto2.txt
├── output-local/             # Salida del job en modo local (_SUCCESS y part-00000)
├── datos/                    # 8 archivos de 128 MB generados (no se versionan)
├── mapper.py
├── reducer.py
└── INFORME.md                # Documento único del avance
```

### 3.3 Cómo se ejecuta el job, paso a paso

1. `docker compose up -d` crea los **10 contenedores** (esto lo hace Docker, no YARN).
2. `hdfs dfs -put` sube 1 GB: HDFS lo divide en **8 bloques** y guarda **3 copias**
   de cada uno en los DataNodes; el NameNode guarda el índice.
3. El cliente envía el job al **ResourceManager**.
4. El RM crea **1 contenedor ApplicationMaster (AM)** de 1 GB.
5. El AM consulta los splits (8) y pide **8 contenedores de map** de 1 GB cada uno.
6. Cada NodeManager tiene **3 GB**, o sea caben **3 contenedores** por nodo:

   ```
   nodemanager1 → AM + 2 mappers
   nodemanager2 → 3 mappers
   nodemanager3 → 3 mappers
                  ------------
                  9 contenedores (1 AM + 8 mappers)
   ```

7. Cada mapper lee **su propio bloque** (uno solo, no los 8) desde HDFS por `stdin`
   y emite `palabra<TAB>1` por `stdout`. Por eso el log dice `Launched map tasks=8`.
8. Esos pares se ordenan y se escriben temporalmente en el disco local de los
   NodeManagers (`Spilled Records=497,825,712`).
9. Los 8 contenedores de map se liberan; el **AM sigue vivo** y pide
   **4 contenedores de reduce** de 1 GB.
10. El **shuffle** envía los pares a los reducers (`Reduce shuffle bytes=
    1,717,987,064`). La palabra se asigna por hash, así que todas sus apariciones
    llegan al mismo reducer.
11. Los reducers suman y escriben `part-00000 ... part-00003` en HDFS.
12. El AM termina, los contenedores se liberan y queda `_SUCCESS`.

> En total se crean **13 contenedores de tarea** a lo largo del job (1 AM + 8 map +
> 4 reduce), aunque **no todos al mismo tiempo**.

#### ¿Por qué 4 reducers?

Porque lo elegimos nosotros con `-D mapreduce.job.reduces=4`, no lo decide Hadoop:

| Prueba | Tiempo |
|---|---:|
| 1 reducer | 5 m 10.077 s |
| 4 reducers | 4 m 0.503 s |

Con 4 reducers el trabajo se reparte y el tiempo baja cerca de un 20%. No usamos 8
porque solo hay 37 palabras distintas: más contenedores añadirían overhead sin mejorar
mucho. Si el número de claves creciera, podría aumentarse.

---

## 4. Entorno de ejecución

| Elemento | Versión / detalle |
|---|---|
| Procesador | AMD Ryzen 7 7435HS, 8 núcleos / 16 hilos |
| Memoria del equipo | 23.7 GB RAM (137 GB libres al inicio) |
| Sistema operativo | Windows 11 Pro |
| Docker Desktop | 29.3.1 (16 CPU y 11.53 GiB asignados al motor) |
| Imagen Hadoop | `apache/hadoop:3` (Hadoop **3.3.6**, Java 8) |
| Python del contenedor | 2.7.5 (los scripts son compatibles con Python 2 y 3) |
| Clúster | 10 contenedores: 1 NameNode, 3 DataNodes, 1 ResourceManager, 3 NodeManagers, 1 HistoryServer y 1 cliente |

El job se validó primero en **modo local** (`file:///`, `LocalJobRunner`) y después
se elevó a **HDFS + YARN** sin cambiar mapper ni reducer. El modo local sirve para
comprobar la lógica con 6 líneas; el modo clúster es el que demuestra distribución,
escalabilidad y tolerancia a fallos.

---

## 5. Ejecución

### 5.1 Job en modo local (validación inicial)

```powershell
@'
set -e
export HADOOP_HOME=/opt/hadoop
export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin
STREAMING_JAR=/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar
rm -rf /workspace/output-local
hadoop jar "$STREAMING_JAR" \
  -D mapreduce.framework.name=local \
  -D fs.defaultFS=file:/// \
  -input /workspace/input \
  -output /workspace/output-local \
  -mapper "python /workspace/mapper.py" \
  -reducer "python /workspace/reducer.py"
:
'@ | docker run --rm -i -v "${PWD}:/workspace" -w /workspace apache/hadoop:3 bash
```

El bloque se envía por entrada estándar (de ahí `-i`), lo que evita problemas de
comillas entre PowerShell y Bash. La última línea `:` cierra el flujo y evita que se
trunque la instrucción final (`PipeMapRed failed`).

### 5.2 Clúster HDFS + YARN y datos pesados

**0. Iniciar Docker Desktop y comprobar el motor:**

```powershell
Start-Process 'C:\Program Files\Docker\Docker\Docker Desktop.exe'
docker info --format '{{.ServerVersion}}'
```

Espera 30–90 s hasta que aparezca la versión del servidor (en la prueba: `29.3.1`).

**1. Levantar el clúster:**

```powershell
cd C:\Users\LENOVO\hadoop-wordcount
docker compose up -d
docker compose ps
```

Interfaces web: NameNode <http://localhost:9870>, ResourceManager
<http://localhost:8088>, NodeManager <http://localhost:8042> y HistoryServer
<http://localhost:19888>.

**2. Generar 1 GB (solo si no existe `datos/`):**

```powershell
python generar_datos.py 1024 128 datos
```

> Quien clone el repositorio debe ejecutar este paso. Si los archivos ya están en
> `datos/`, se omite y se va directo a la carga.

**3. Subir los datos a HDFS (replicación ×3 → 3 GB ocupados):**

```powershell
docker compose exec -T client hdfs dfs -mkdir -p /user/hadoop/entrada
docker compose exec -T client bash -lc 'hdfs dfs -put -f /workspace/datos/parte_* /user/hadoop/entrada/'
docker compose exec -T client hdfs dfs -du -h /user/hadoop/entrada
docker compose exec -T client hdfs fsck /user/hadoop/entrada
```

**4. Ejecutar el job:**

```powershell
# Job (tarda ~4 min; no pegues nada hasta ver "real" y el prompt)
docker compose exec -T client bash /workspace/ejecutar-job.sh /user/hadoop/entrada /user/hadoop/salida 4 WordCount1GB

# Verificación
docker compose exec -T client hdfs dfs -ls /user/hadoop/salida
docker compose exec -T client bash -lc 'echo LINEAS=$(hdfs dfs -cat /user/hadoop/salida/part-* | wc -l)'
docker compose exec -T client hdfs dfs -cat /user/hadoop/salida/part-*
```

`ejecutar-job.sh` recibe cuatro argumentos: entrada, salida, número de reducers y
nombre del job. Borra la salida anterior antes de correr, por lo que es reproducible.
La verificación debe mostrar `_SUCCESS` + 4 archivos `part-*` y `LINEAS=37`.

Para comparar con el ejercicio pequeño (mismas palabras, conteos multiplicados):

```powershell
Get-Content output-local\part-00000
docker compose exec -T client hdfs dfs -cat /user/hadoop/salida-final/part-*
docker compose exec -T client hdfs dfs -cat /user/hadoop/salida/part-* | Sort-Object -Descending
```

**5. Probar tolerancia a fallos:**

```powershell
docker compose stop datanode2
docker compose exec -T client hdfs fsck /user/hadoop/entrada
docker compose exec -T client bash /workspace/ejecutar-job.sh /user/hadoop/entrada /user/hadoop/salida-fallo 4 WordCountSinDN2
docker compose start datanode2
```

Con 3 réplicas y 2 DataNodes vivos, `hdfs fsck` sigue reportando `HEALTHY` y el job
termina correctamente.

**6. Medir el consumo:** abre el Administrador de tareas (`taskmgr.exe`) y, en una
**segunda terminal**, deja corriendo:

```powershell
docker stats --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}"
```

### 5.3 Prueba limpia desde cero

Secuencia completa usada en la repetición (con los 1 GB **ya generados** en `datos/`,
así que se omite `generar_datos.py`):

```powershell
cd C:\Users\LENOVO\hadoop-wordcount
docker compose down -v
docker compose up -d
docker compose ps
docker compose exec -T client hdfs dfs -mkdir -p /user/hadoop/entrada
docker compose exec -T client bash -lc 'hdfs dfs -put -f /workspace/datos/parte_* /user/hadoop/entrada/'
docker compose exec -T client hdfs dfs -du -h /user/hadoop/entrada
docker compose exec -T client hdfs fsck /user/hadoop/entrada
docker compose exec -T client bash /workspace/ejecutar-job.sh /user/hadoop/entrada /user/hadoop/salida 4 WordCount1GB
docker compose exec -T client hdfs dfs -ls /user/hadoop/salida
docker compose exec -T client bash -lc 'echo LINEAS=$(hdfs dfs -cat /user/hadoop/salida/part-* | wc -l)'
```

`down -v` borra el HDFS anterior, por eso hay que volver a subir los archivos. No borra
la carpeta local `datos/`. En una **segunda terminal** deja corriendo `docker stats`
(punto 6) antes de lanzar el job.

> Si solo se hace `docker compose down` (sin `-v`), los volúmenes se conservan y
> `/user/hadoop/entrada` sigue disponible.

Quien clone el repositorio **sí** debe generar los datos, insertando este paso después
del `cd` y antes del `up -d`:

```powershell
python generar_datos.py 1024 128 datos
```

### 5.4 Qué debe aparecer en la terminal y cuánto esperar

| Paso | Salida esperada | Espera antes del siguiente comando |
|---|---|---|
| `docker compose up -d` | 10 contenedores `Running` | 30–45 s |
| `hdfs dfs -mkdir -p ...` | Sin salida | 1–3 s |
| `hdfs dfs -put -f ...` | Sin salida | 20–30 s |
| `hdfs dfs -du -h ...` | 8 líneas `128 M  384 M` | Inmediato |
| `hdfs fsck ...` | `Status: HEALTHY`, `Total blocks: 8` | 5–10 s |
| `ejecutar-job.sh ...` | `map 0% reduce 0%` → `map 100% reduce 100%` → `completed successfully` → contadores → `real ...` | **4–5 min** |
| `hdfs dfs -ls .../salida` | `_SUCCESS` + 4 archivos `part-*` | 1–3 s |
| `wc -l` sobre `part-*` | `37` | Inmediato |

> No pegues el siguiente comando hasta que vuelva a aparecer el prompt
> `PS C:\Users\LENOVO\hadoop-wordcount>`. Si lo pegas antes, el texto entra al
> `stdin` del job y se descarta.

Durante el job son normales estas líneas:

```
WARN  [StreamJob] - -file option is deprecated, please use generic option -files instead.
INFO  [Configuration] - resource-types.xml not found
```

La primera es un aviso de compatibilidad y la segunda es informativa; **ninguna es un
error**.

### 5.5 Solución de problemas

| Problema | Solución |
|---|---|
| `failed to connect to the docker API` | Abre Docker Desktop y espera a que el motor esté en ejecución. |
| `NameNode is not formatted` | El volumen debe apuntar a `/opt/hadoop/data/namenode/current`. Ya está corregido en `docker-compose.yml`. |
| `Queue configuration missing child queue names for root` | Al montar `hadoop-config/` se reemplaza la configuración de la imagen; por eso se incluye `capacity-scheduler.xml`. |
| `python: command not found` o el mapper lee el texto como código | PowerShell rompió las comillas. Usa siempre `ejecutar-job.sh`. |
| `PipeMapRed failed` en modo local | Falta la línea final `:` del bloque here-string del punto 5.1. |
| `Output directory ... already exists` | Los scripts borran la salida antes de ejecutar. |
| No aparecen los contadores | `log4j.properties` debe tener `log4j.rootLogger=INFO, console`. Con `ERROR` se ocultan. También están en el HistoryServer o con `yarn logs -applicationId <id>`. |
| Aparecen archivos `.crc` | Son sumas de verificación; se ignoran o se borran. |
| `fsck` no dice `HEALTHY` al inicio | Espera 10–15 s a que los 3 DataNodes se registren y repite. |

---

## 6. Resultados de la validación local

El job finalizó con `Job ... completed successfully` y generó 36 palabras distintas:

| Palabra | Frecuencia |
|---|---:|
| hadoop | 4 |
| un | 3 |
| y | 3 |
| clave, datos, de, el, es, mapper, permite, reducer | 2 cada una |
| _(otras 25 palabras)_ | 1 |

| Contador | Valor |
|---|---:|
| Map input records | 6 |
| Map output records | 51 |
| Reduce input groups | 36 |
| Reduce output records | 36 |
| Shuffled Maps | 2 |

Evidencia: `output-local/part-00000` y `output-local/_SUCCESS`.

---

## 7. Prueba de escalabilidad

### 7.1 Configuración

- **Datos:** 1,073,741,824 bytes (1 GB) en 8 archivos de 128 MB.
- **HDFS:** block size 128 MB → **8 splits / 8 mappers**; réplica 3.
- **YARN:** 3 NodeManagers × 3 GB y 4 vCores; contenedores de 1 GB.
- **Salida:** archivos `part-*` con 37 líneas (ver nota más abajo).

### 7.2 Corridas realizadas

| Prueba | Datos | Reducers | DataNodes | Tiempo | Resultado |
|---|---:|---:|---:|---:|---|
| Validación en YARN | 330 B | 2 | 3 | 36.7 s | `completed successfully`, 2 splits, 36 grupos |
| Escala 1 GB | 1 GB | 4 | 3 | 3 m 58.962 s | `completed successfully`, 8 splits, 37 grupos |
| Escala 1 GB, 1 reducer | 1 GB | 1 | 3 | 5 m 10.077 s | `completed successfully`, 37 grupos |
| Escala 1 GB sin DataNode2 | 1 GB | 4 | 2 | 5 m 03.022 s | `completed successfully`, `fsck: HEALTHY`, 37 grupos |
| **Repetición limpia desde cero** | 1 GB | 4 | 3 | **4 m 0.503 s** | `completed successfully`, 37 grupos |

La variación entre 3 m 58 s y 4 m 0 s es normal: depende del calentamiento de las
JVM y de lo que esté haciendo Windows. Ambas corridas producen la misma salida.

### 7.3 Contadores de la corrida limpia de 1 GB con 4 reducers

| Contador | Valor |
|---|---:|
| HDFS: Number of bytes read | 1,073,742,632 |
| HDFS: Number of bytes written | 546 |
| Map input records | 19,522,584 |
| Map output records | 165,941,904 |
| Map output bytes | 1,386,103,064 |
| Reduce input groups | 37 |
| Reduce input records | 165,941,904 |
| Reduce output records | 37 |
| Reduce shuffle bytes | 1,717,987,064 |
| Spilled Records | 497,825,712 |
| Launched map tasks | 8 |
| Launched reduce tasks | 4 |
| Rack-local map tasks | 8 |
| Shuffled Maps | 32 (8 mappers × 4 reducers) |
| Failed Shuffles | 0 |
| FILE: Number of bytes read | 3,440,377,874 |
| FILE: Number of bytes written | 5,157,324,302 |
| CPU time spent | 1,179,480 ms |

Todos los contadores de error del shuffle (`BAD_ID`, `CONNECTION`, `IO_ERROR`,
`WRONG_LENGTH`, `WRONG_MAP`, `WRONG_REDUCE`) quedaron en 0.

> **Nota sobre las 37 palabras:** la generación corta el último bloque de cada
> archivo a mitad de la palabra `modelo`, por lo que aparece `model` 8 veces y el
> total de grupos sube de 36 a 37. Es un efecto esperado al dividir texto en bloques.

### 7.4 Consumo del dispositivo

Muestreo con `docker stats`, sumando los 10 contenedores:

| Métrica | Corrida normal | Sin DataNode2 | Límite asignado por Docker |
|---|---:|---:|---:|
| RAM máxima | 8,533 MiB (~8.3 GiB) | 8,499 MiB (~8.3 GiB) | 11.53 GiB |
| CPU máxima | 1,189% (~12 de 16 hilos) | 1,237% (~12 de 16 hilos) | 1,600% (16 CPU) |

Esto equivale aproximadamente al **72% de la memoria** y al **75% del CPU**
disponibles para Docker. Durante la repetición limpia se observó, por ejemplo, un
NodeManager en **139.6% CPU** y **1.406 GiB** mientras cerraba el reduce. El
Administrador de tareas se mantuvo abierto durante las pruebas.

---

## 8. Ideas evaluadas y alcance del avance

Del plan inicial se evaluaron estas ideas:

| # | Idea | ¿Aplicada? | Observación |
|---:|---|:---:|---|
| 1 | Combiner + varios reducers | Parcial | Reducers sí (4); combiner no (`Combine input records=0`). |
| 2 | Top-10 con stopwords | No | — |
| 3 | Índice invertido | No | — |
| 4 | Ventas por categoría/mes | No | — |
| 5 | Join de dos datasets | No | — |
| 6 | Análisis de logs web | No | — |
| 7 | HDFS + YARN pseudo-distribuido | **Sí** | Base del avance. |
| 8 | Tolerancia a fallos | **Sí** | DataNode apagado, job correcto. |
| 9 | Hive | No | — |
| 10 | Spark vs MapReduce | No | Se compararon 1 y 4 reducers dentro de MapReduce. |
| 11 | Tests + GitHub Actions | No | Validación manual reproducible. |
| 12 | Visualización | Parcial | Tablas en este documento, sin gráfico. |
| Extra | Carga de archivos pesados | **Sí** | 1 GB, 8 bloques, replicación ×3. |

Se eligió el **Paquete B (clúster real)** ampliado con la idea del profesor de cargar
archivos pesados, más la comparación de reducers y la prueba de fallo. Los paquetes A
(combiner, top-10, CSV, gráfico) y C (Hive, Spark, CI) quedan como ampliaciones
futuras.

---

## 9. Conclusiones

1. Se implementó y ejecutó correctamente un WordCount con Hadoop MapReduce y
   Streaming en Python, validado primero en modo local.
2. El mismo código corrió sin cambios sobre HDFS + YARN en un clúster de 10
   contenedores, procesando **1 GB** y mostrando las interfaces reales del clúster.
3. Se identificó el rol de cada pieza: HDFS guarda y replica; YARN asigna recursos;
   el ResourceManager decide; los NodeManagers ejecutan; el ApplicationMaster
   coordina; el mapper emite `palabra 1` y el reducer suma.
4. Cada mapper leyó **un solo bloque**, no los 8: 8 splits produjeron 8 mappers
   (`Rack-local map tasks=8`). Los 13 contenedores de tarea se crearon en dos fases:
   1 AM + 8 map, y después 4 reduce.
5. La prueba de paralelismo confirmó que 4 reducers son más rápidos que 1
   (4 m 0 s frente a 5 m 10 s).
6. La prueba de tolerancia a fallos confirmó que, al apagar un DataNode, HDFS sigue
   `HEALTHY` y el job termina correctamente.
7. El experimento llevó el equipo a ~75% de CPU y ~72% de RAM dentro de Docker,
   demostrando que la carga se distribuyó entre los contenedores.
8. Los comandos y resultados de este documento permiten reproducir el avance en
   cualquier máquina con Docker Desktop, sin descargas externas.

---

## Anexo A — Código del mapper (`mapper.py`)

```python
# -*- coding: utf-8 -*-
from __future__ import print_function

import sys


def main():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        # Normalización simple: minúsculas y separación por espacios.
        for token in line.lower().split():
            # Limpia puntuación básica alrededor de la palabra.
            word = token.strip(".,;:!?\"'()[]{}-_/\\")
            if word:
                print("{0}\t1".format(word))


if __name__ == "__main__":
    main()
```

## Anexo B — Código del reducer (`reducer.py`)

```python
# -*- coding: utf-8 -*-
from __future__ import print_function

import sys


def main():
    current_word = None
    current_count = 0

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            word, count = line.split("\t", 1)
            count = int(count)
        except ValueError:
            # Ignora líneas mal formadas.
            continue

        if current_word == word:
            current_count += count
        else:
            if current_word is not None:
                print("{0}\t{1}".format(current_word, current_count))
            current_word = word
            current_count = count

    if current_word is not None:
        print("{0}\t{1}".format(current_word, current_count))


if __name__ == "__main__":
    main()
```

## Anexo C — Generador de datos (`generar_datos.py`)

```python
#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Genera un corpus grande y reproducible a partir de input/*.txt."""

import os
import sys


def main():
    total_mb = int(sys.argv[1]) if len(sys.argv) > 1 else 1024
    parte_mb = int(sys.argv[2]) if len(sys.argv) > 2 else 128
    salida = sys.argv[3] if len(sys.argv) > 3 else "datos"

    lineas = []
    for ruta in ("input/texto1.txt", "input/texto2.txt"):
        with open(ruta, "rb") as archivo:
            lineas.extend(linea.strip() for linea in archivo if linea.strip())

    bloque = b"\n".join(lineas) + b"\n"
    trozo = bloque * max(1, (1024 * 1024) // len(bloque))

    objetivo = total_mb * 1024 * 1024
    objetivo_parte = parte_mb * 1024 * 1024

    if not os.path.isdir(salida):
        os.makedirs(salida)

    total = 0
    numero = 0
    while total < objetivo:
        nombre = os.path.join(salida, "parte_%02d" % numero)
        escritos_parte = 0
        with open(nombre, "wb") as archivo:
            while escritos_parte < objetivo_parte and total < objetivo:
                permitido = min(objetivo_parte - escritos_parte, objetivo - total)
                veces = (permitido + len(trozo) - 1) // len(trozo)
                dato = (trozo * veces)[:permitido]
                archivo.write(dato)
                escritos_parte += len(dato)
                total += len(dato)
        print("%s: %d bytes" % (nombre, escritos_parte))
        numero += 1

    print("TOTAL: %d bytes en %d archivos" % (total, numero))


if __name__ == "__main__":
    main()
```

## Anexo D — Script de lanzamiento (`ejecutar-job.sh`)

```bash
#!/bin/bash
set -e
IN="$1"
OUT="$2"
REDUCERS="$3"
NAME="$4"
hdfs dfs -rm -r -f "$OUT"
cd /workspace
time hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar \
  -D "mapreduce.job.name=${NAME}" \
  -D "mapreduce.job.reduces=${REDUCERS}" \
  -input "$IN" \
  -output "$OUT" \
  -mapper "python mapper.py" \
  -reducer "python reducer.py" \
  -file mapper.py \
  -file reducer.py
```
