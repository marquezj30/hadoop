# Primer avance — Aplicación de conteo de palabras con Hadoop MapReduce

**Estudiante:** Johan Márquez Zúñiga
---

## 1. Objetivo

Implementar y ejecutar una aplicación sencilla basada en **Hadoop** que procese un
conjunto de archivos de texto y calcule la frecuencia de cada palabra (algoritmo
**WordCount**). La aplicación se ejecuta sobre **Hadoop MapReduce** usando
**Hadoop Streaming** y demuestra el ciclo completo de un job: lectura de la
entrada, fase *map*, *shuffle & sort* y fase *reduce*, con la salida almacenada
en un sistema de archivos compatible con Hadoop.


---

## 2. Marco teórico (resumen)

**Hadoop** es un ecosistema de software de código abierto para el procesamiento
distribuido de grandes volúmenes de datos. Sus componentes principales son:

| Componente | Función |
|---|---|
| **HDFS** | Sistema de archivos distribuido: divide los archivos en bloques y los replica en varios nodos. |
| **YARN** | Gestor de recursos del clúster: asigna contenedores (CPU/memoria) a las aplicaciones. |
| **MapReduce** | Modelo de procesamiento por lotes que divide el trabajo en tareas *map* y *reduce*. |
| **Hadoop Streaming** | Utilidad que permite usar cualquier ejecutable (Python, Perl, etc.) como mapper/reducer, comunicándose por `stdin`/`stdout`. |

**MapReduce** se compone de tres etapas:

1. **Map:** cada *split* de la entrada es procesado por un *mapper* que emite pares
   intermedios `(clave, valor)`.
2. **Shuffle & Sort:** Hadoop agrupa y ordena los pares por clave, de modo que todos
   los valores de una misma clave llegan juntos al *reducer*.
3. **Reduce:** el *reducer* agrega los valores de cada clave y produce el resultado final.

En Hadoop Streaming, el contrato es textual: cada línea de `stdout` del mapper debe
tener la forma `clave<TAB>valor`, y el reducer recibe por `stdin` las líneas ya
ordenadas por clave.

---

## 3. Descripción de la aplicación

La aplicación calcula la frecuencia de palabras en dos archivos de texto:

- **Entrada:** `input/texto1.txt` y `input/texto2.txt` (6 líneas, 330 bytes).
- **Mapper (`mapper.py`):** convierte cada línea a minúsculas, separa por espacios,
  limpia signos de puntuación y emite `palabra<TAB>1`.
- **Reducer (`reducer.py`):** recorre las líneas ordenadas por palabra y acumula los
  conteos; al cambiar de palabra emite `palabra<TAB>total`.
- **Salida:** `output-local/part-00000` con las 36 palabras distintas y su frecuencia.

El algoritmo es idempotente y tolera líneas mal formadas: el reducer ignora registros
que no cumplen el formato `clave<TAB>entero`.

### 3.1 Diagrama de flujo

```
                 input/texto1.txt   input/texto2.txt
                        |                  |
                        v                  v
                 +-------------+    +-------------+
                 |  Map task 1 |    |  Map task 2 |     <- 2 splits
                 +-------------+    +-------------+
                        |                  |
              (hadoop,1) (es,1) ...  (datos,1) (de,1) ...
                        \                  /
                         v                v
                 +----------------------------+
                 | Shuffle & Sort (Hadoop)    |     <- agrupa por clave
                 +----------------------------+
                              |
                              v
                 +----------------------------+
                 |     Reduce task (1)        |     <- suma conteos
                 +----------------------------+
                              |
                              v
                 output-local/part-00000
                 hadoop   4
                 un       3
                 y        3
                 ...
```

### 3.2 Estructura del proyecto

```
hadoop-wordcount/
├── input/                     # Datos de entrada
│   ├── texto1.txt
│   └── texto2.txt
├── mapper.py                  # Fase Map (Hadoop Streaming)
├── reducer.py                 # Fase Reduce (Hadoop Streaming)
├── output-local/              # Salida generada por Hadoop
│   ├── part-00000
│   └── _SUCCESS
└── INFORME.md                 # Documento único del avance
```

---

## 4. Entorno de ejecución

| Elemento | Versión / detalle |
|---|---|
| Sistema operativo | Windows 11 (también compatible con Linux o máquina virtual) |
| Docker Desktop | 29.3.1 |
| Imagen de Hadoop | `apache/hadoop:3` (Hadoop **3.3.6**, Java 8) |
| Python (contenedor) | 2.7.5 (los scripts son compatibles con Python 2 y 3) |

Se eligió **Docker** porque evita instalar y configurar Hadoop manualmente en Windows:
el contenedor ya incluye los binarios, las librerías y el JAR de Streaming. El job se
ejecuta en **modo local**, donde MapReduce corre en un único proceso (LocalJobRunner)
y el sistema de archivos es el del propio contenedor (`file:///`), sin necesidad de
levantar HDFS ni YARN. El mismo código funciona sin cambios en un clúster real.

### 4.1 Requisitos

- **Docker Desktop** instalado y en ejecución (Windows, Linux o macOS).
- Imagen `apache/hadoop:3` (Docker la descarga automáticamente la primera vez).

No es necesario instalar Hadoop, Java ni configurar HDFS/YARN.

---

## 5. Ejecución

### 5.1 Job real de Hadoop (modo local, Docker)

Con Docker Desktop en ejecución, desde la carpeta del proyecto, se ejecuta el
siguiente bloque en PowerShell:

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

El bloque se envía al contenedor por la entrada estándar (de ahí `-i`), lo que evita
problemas de comillas entre PowerShell y Bash. La línea final `:` cierra el flujo y
evita que se trunque la última instrucción. Dentro del contenedor se configura Hadoop
y se ejecuta el job en modo local.

> **Nota:** en la imagen `apache/hadoop:3` el ejecutable disponible es `python`
> (Python 2.7); no existe `python3`. Los scripts se escribieron con sintaxis
> compatible con ambas versiones.

### 5.2 Alternativa en Linux o máquina virtual con Hadoop instalado

```bash
STREAMING_JAR=$(find "$HADOOP_HOME" -name "hadoop-streaming*.jar" \
  -not -name "*sources*" -not -name "*test*" | head -n 1)

hadoop jar "$STREAMING_JAR" \
  -D mapreduce.framework.name=local -D fs.defaultFS=file:/// \
  -input "$(pwd)/input" -output "$(pwd)/output-local" \
  -mapper "python mapper.py" -reducer "python reducer.py" \
  -file mapper.py -file reducer.py
```

Para un clúster con HDFS/YARN solo se cambian las rutas de entrada/salida por rutas
HDFS (`hdfs dfs -put`, `hdfs dfs -cat`) y se omiten las propiedades de modo local.

### 5.3 Solución de problemas

| Problema | Solución |
|---|---|
| `failed to connect to the docker API` | Abre Docker Desktop y espera a que el motor esté en ejecución. |
| `Output directory ... already exists` | El comando ya borra `output-local` antes de ejecutar; si usas el comando manual, bórralo tú. |
| `PipeMapRed failed` o `python: command not found` | Se ejecutó fuera del contenedor o se perdieron las comillas. Usa el bloque del punto 5.1 tal cual. |
| No aparece `part-00000` justo al terminar | Espera un par de segundos (demora del montaje en Windows) y vuelve a listar `output-local/`. |
| Aparecen archivos `.crc` | Son sumas de verificación de Hadoop; puedes ignorarlos o borrarlos. |

---

## 6. Resultados

El job finalizó correctamente (`Job ... completed successfully`) y generó
`output-local/part-00000` con **36 palabras distintas**. Las más frecuentes fueron:

| Palabra | Frecuencia |
|---|---:|
| hadoop | 4 |
| un | 3 |
| y | 3 |
| clave | 2 |
| datos | 2 |
| de | 2 |
| el | 2 |
| es | 2 |
| mapper | 2 |
| permite | 2 |
| reducer | 2 |
| _(otras 25 palabras)_ | 1 |

**Contadores del job:**

| Contador | Valor | Interpretación |
|---|---:|---|
| Map input records | 6 | 6 líneas leídas entre los dos archivos. |
| Map output records | 51 | Pares `(palabra, 1)` emitidos por los mappers. |
| Reduce input groups | 36 | Claves distintas recibidas por el reducer. |
| Reduce input records | 51 | Pares ordenados procesados por el reducer. |
| Reduce output records | 36 | Líneas escritas en la salida. |
| Shuffled Maps | 2 | Dos *map tasks* (uno por archivo/split). |
| Failed Shuffles | 0 | Sin errores de *shuffle*. |

**Evidencia almacenada:**

- `output-local/part-00000`: archivo de salida de Hadoop con los 36 resultados.
- `output-local/_SUCCESS`: marcador de finalización correcta.

---


## 7. Conclusiones

1. Se implementó y ejecutó correctamente una aplicación basada en Hadoop que resuelve
   el conteo de palabras mediante el paradigma MapReduce.
2. El uso de **Hadoop Streaming** permitió escribir el mapper y el reducer en Python,
   manteniendo el modelo de datos de Hadoop (`clave<TAB>valor`) y ejecutando un job
   real con los contadores y la salida propios de la plataforma.
3. **Docker** facilitó la ejecución en Windows sin instalar Hadoop, y el **modo local**
   permitió validar el flujo completo sin configurar un clúster.
4. Los resultados coinciden con el conteo manual, lo que verifica la correctitud de la
   implementación.

---


## Código del mapper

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

##  Código del reducer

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
