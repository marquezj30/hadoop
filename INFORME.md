# Primer avance — WordCount con Hadoop MapReduce y prueba de escalabilidad

**Estudiante:** Johan Márquez Zúñiga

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

---

## 2. Marco teórico (resumen)

| Componente | Función |
|---|---|
| **HDFS** | Sistema de archivos distribuido: divide los archivos en bloques y los replica en varios nodos. |
| **YARN** | Gestor de recursos del clúster: asigna contenedores (CPU/memoria) a las aplicaciones. |
| **MapReduce** | Modelo de procesamiento por lotes que divide el trabajo en tareas *map* y *reduce*. |
| **Hadoop Streaming** | Utilidad que permite usar cualquier ejecutable (Python, Perl, etc.) como mapper/reducer, comunicándose por `stdin`/`stdout`. |

Un job MapReduce tiene tres etapas:

1. **Map:** cada *split* de la entrada es procesado por un *mapper* que emite pares
   intermedios `(clave, valor)`.
2. **Shuffle & Sort:** Hadoop agrupa y ordena los pares por clave.
3. **Reduce:** el *reducer* agrega los valores de cada clave y produce la salida final.

En Streaming el contrato es textual: cada línea de `stdout` del mapper debe tener la
forma `clave<TAB>valor`, y el reducer recibe por `stdin` las líneas ordenadas por clave.

---

## 3. Descripción de la aplicación

- **Entrada pequeña:** `input/texto1.txt` y `input/texto2.txt` (6 líneas, 330 bytes).
- **Entrada grande:** generada por `generar_datos.py` a partir de esas mismas 6 líneas,
  dividida en 8 archivos de 128 MB (1 GB en total).
- **Mapper (`mapper.py`):** convierte a minúsculas, separa por espacios, limpia
  puntuación y emite `palabra<TAB>1`.
- **Reducer (`reducer.py`):** suma los conteos de cada palabra ordenada.
- **Salida:** `output-local/part-00000` en modo local; rutas HDFS
  `/user/hadoop/salida*` en el clúster.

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
├── hadoop-config/            # core-site.xml, hdfs-site.xml, yarn-site.xml, mapred-site.xml,
│                             # capacity-scheduler.xml y log4j.properties
├── generar_datos.py          # Generador reproducible del corpus de 1 GB
├── ejecutar-job.sh           # Lanza el job dentro del contenedor cliente
├── input/                    # texto1.txt y texto2.txt
├── output-local/             # Salida del job en modo local (_SUCCESS y part-00000)
├── mapper.py
├── reducer.py
└── INFORME.md                # Documento único del avance
```

> Los archivos generados (`datos/`) y los logs temporales no se versionan: se crean
> otra vez con los comandos de la sección 5.2.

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

Se eligió Docker porque evita instalar Hadoop manualmente en Windows. El job se
validó primero en **modo local** (`file:///`, `LocalJobRunner`) y después se elevó a
**HDFS + YARN** sin cambiar mapper ni reducer.

---

## 5. Ejecución

### 5.1 Job en modo local (validación inicial)

Desde la carpeta del proyecto, en PowerShell:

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
comillas entre PowerShell y Bash. La línea final `:` cierra el flujo y evita que se
trunque la última instrucción (`PipeMapRed failed`).

### 5.2 Clúster HDFS + YARN y datos pesados

**1. Levantar el clúster:**

```powershell
cd C:\Users\LENOVO\hadoop-wordcount
docker compose up -d
docker compose ps
```

Interfaces web: NameNode <http://localhost:9870>, ResourceManager
<http://localhost:8088>, NodeManager <http://localhost:8042> y HistoryServer
<http://localhost:19888>.

**2. Generar 1 GB dividido en 8 bloques de 128 MB:**

```powershell
python generar_datos.py 1024 128 datos
```

**3. Subir los datos a HDFS (replicación ×3 → 3 GB ocupados):**

```powershell
docker compose exec -T client hdfs dfs -mkdir -p /user/hadoop/entrada
docker compose exec -T client bash -lc 'hdfs dfs -put -f /workspace/datos/parte_* /user/hadoop/entrada/'
docker compose exec -T client hdfs dfs -du -h /user/hadoop/entrada
docker compose exec -T client hdfs fsck /user/hadoop/entrada
```

**4. Ejecutar el job (el script evita problemas de comillas desde PowerShell):**

```powershell
docker compose exec -T client bash /workspace/ejecutar-job.sh /user/hadoop/entrada /user/hadoop/salida 4 WordCount1GB
docker compose exec -T client hdfs dfs -cat /user/hadoop/salida/part-*
```

`ejecutar-job.sh` recibe cuatro argumentos: entrada, salida, número de reducers y
nombre del job. Antes de correr borra la salida anterior, por lo que es reproducible.

**5. Probar tolerancia a fallos:**

```powershell
docker compose stop datanode2
docker compose exec -T client hdfs fsck /user/hadoop/entrada
docker compose exec -T client bash /workspace/ejecutar-job.sh /user/hadoop/entrada /user/hadoop/salida-fallo 4 WordCountSinDN2
docker compose start datanode2
```

Con 3 réplicas y 2 DataNodes vivos, `hdfs fsck` sigue reportando `HEALTHY` y el job
termina correctamente.

**6. Medir el consumo:** abre el Administrador de tareas (`taskmgr.exe`) y, desde otra
terminal, muestreo los contenedores:

```powershell
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}"
```

### 5.3 Solución de problemas

| Problema | Solución |
|---|---|
| `failed to connect to the docker API` | Abre Docker Desktop y espera a que el motor esté en ejecución. |
| `NameNode is not formatted` | El volumen de NameNode debe apuntar a `/opt/hadoop/data/namenode/current` (la imagen formatea solo si esa ruta no existe). Ya está corregido en `docker-compose.yml`. |
| `Queue configuration missing child queue names for root` | Al montar `hadoop-config/` se reemplaza la configuración de la imagen; por eso se incluye `capacity-scheduler.xml`. |
| `python: command not found` o el mapper lee el texto como código | PowerShell rompió las comillas de `-mapper "python mapper.py"`. Usa siempre `ejecutar-job.sh`, como en el punto 5.2. |
| `PipeMapRed failed` en modo local | Falta la línea final `:` del bloque here-string del punto 5.1. |
| `Output directory ... already exists` | Los scripts borran la salida antes de ejecutar; si haces un job manual, bórrala tú. |
| No aparecen los contadores (`Map input records`, etc.) en la terminal | `hadoop-config/log4j.properties` debe tener `log4j.rootLogger=INFO, console`. Con `ERROR` los mensajes informativos se ocultan. También se pueden ver en el HistoryServer (`:19888`) o con `yarn logs -applicationId <id>`. |
| Aparecen archivos `.crc` | Son sumas de verificación de Hadoop; se ignoran o se borran. |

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
- **HDFS:** block size 128 MB → **8 splits / 8 mappers**; factor de replicación 3.
- **YARN:** 3 NodeManagers × 3 GB y 4 vCores; contenedores de map/reduce de 1 GB.
- **Salida:** archivos `part-*` con 37 líneas (ver nota más abajo).

### 7.2 Corridas realizadas

| Prueba | Datos | Reducers | DataNodes | Tiempo | Resultado |
|---|---:|---:|---:|---:|---|
| Validación en YARN | 330 B | 2 | 3 | 36.7 s | `completed successfully`, 2 splits, 36 grupos |
| **Escala 1 GB** | 1 GB | 4 | 3 | **3 m 58.962 s** | `completed successfully`, 8 splits, 37 grupos |
| Escala 1 GB, 1 reducer | 1 GB | 1 | 3 | 5 m 10.077 s | `completed successfully`, 37 grupos |
| **Escala 1 GB sin DataNode2** | 1 GB | 4 | 2 | **5 m 03.022 s** | `completed successfully`, `fsck: HEALTHY`, 37 grupos |

Pasar de 1 a 4 reducers redujo el tiempo de **5 m 10 s a 3 m 59 s** (≈23% menos).
Apagar un DataNode hizo que el job tardara **5 m 03 s** en lugar de 3 m 59 s, pero
siguió produciendo la misma salida: la replicación cumplió su función.

### 7.3 Contadores de la corrida de 1 GB con 4 reducers

| Contador | Valor |
|---|---:|
| HDFS: Number of bytes read | 1,073,742,632 |
| Map input records | 19,522,584 |
| Map output records | 165,941,904 |
| Reduce input groups | 37 |
| Shuffled Maps | 32 (8 mappers × 4 reducers) |
| FILE: Number of bytes read | 3,440,377,874 |
| FILE: Number of bytes written | 5,157,324,302 |
| Failed Shuffles | 0 |
| CPU time spent | 1,233,620 ms |

> **Nota sobre las 37 palabras:** la generación corta el último bloque de cada
> archivo a mitad de la palabra `modelo`, por lo que aparece `model` 8 veces (una por
> archivo) y el total de grupos sube de 36 a 37. Es un efecto esperado al dividir
> texto en bloques y sirve para explicar por qué el límite entre splits importa.

### 7.4 Consumo del dispositivo

Muestreo con `docker stats` durante las corridas, sumando los 10 contenedores:

| Métrica | Corrida normal | Sin DataNode2 | Límite asignado por Docker |
|---|---:|---:|---:|
| RAM máxima | 8,533 MiB (~8.3 GiB) | 8,499 MiB (~8.3 GiB) | 11.53 GiB |
| CPU máxima | 1,189% (~12 de 16 hilos) | 1,237% (~12 de 16 hilos) | 1,600% (16 CPU) |

Esto equivale aproximadamente al **72% de la memoria** y al **75% del CPU**
disponibles para Docker. El Administrador de tareas se mantuvo abierto durante las
pruebas para observar el consumo en vivo.

---

## 8. Conclusiones

1. Se implementó y ejecutó correctamente un WordCount con Hadoop MapReduce y
   Streaming en Python, validado primero en modo local.
2. El mismo código corrió sin cambios sobre HDFS + YARN en un clúster de 10
   contenedores, procesando **1 GB** y mostrando las interfaces reales del clúster.
3. La prueba de paralelismo confirmó que 4 reducers son más rápidos que 1 (3 m 59 s
   frente a 5 m 10 s) porque reparten la fase de *shuffle/reduce*.
4. La prueba de tolerancia a fallos confirmó que, al apagar un DataNode, HDFS sigue
   `HEALTHY` y el job termina correctamente, con un costo de tiempo adicional.
5. El experimento llevó el equipo a un uso cercano al 75% de CPU y 72% de RAM dentro
   de Docker, sin saturar Windows, lo que demuestra que la carga realmente se
   distribuyó entre los contenedores.
6. Los resultados y comandos de este documento permiten reproducir el avance en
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
