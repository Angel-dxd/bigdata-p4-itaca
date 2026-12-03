# Proyecto 4 · Big Data urbano (Valencia)

## Descripción y objetivo

Objetivo: pipeline completo de ingeniería de datos (batch + streaming) sobre datos abiertos de tráfico, calidad del aire y meteorología de Valencia. Los datos se cruzan con Spark y el proyecto termina con dos modelos predictivos: uno principal de NO₂ horario y uno secundario de intensidad de tráfico.

## Arquitectura

```mermaid
graph LR
    A[Fuente de datos] --> B[Ingesta]
    B --> C[Almacenamiento]
    C --> D[Procesamiento]
    D --> E[Visualización / modelo]
```

## Bitácora de prácticas

### Bloque 1 — Ingesta de datos abiertos urbanos

#### Fuentes de datos

Las capas del Geoportal se consultan todas igual, cambiando solo el número de capa:
`https://geoportal.valencia.es/server/rest/services/OPENDATA/<capa>/query?where=1=1&outFields=*&f=json`

| Fuente | Capa / endpoint | Ficha | Frecuencia | Histórico | API key |
|---|---|---|---|---|---|
| Espiras de tráfico | `Trafico/MapServer/208` | [enlace](https://opendata.vlci.valencia.es/dataset/punts-mesura-trafic-espires-electromagnetiques-puntos-medida-trafico-espiras-ele) | Cada pocos minutos | No | No |
| Tramos de tráfico | `Trafico/MapServer/188` | [enlace](https://opendata.vlci.valencia.es/dataset/intensitat-transit-trams-intensidad-trafico-tramos) | Cada pocos minutos | No | No |
| Estado del tráfico | `Trafico/MapServer/192` | [enlace](https://opendata.vlci.valencia.es/dataset/estat-transit-temps-real) | Cada 3 min | No | No |
| Calidad del aire | `MedioAmbiente/MapServer/156` | [enlace](https://opendata.vlci.valencia.es/dataset/estacions-contaminacio-atmosferiques-estaciones-contaminacion-atmosfericas) | Horaria | No | No |
| Meteo municipal | `MedioAmbiente/MapServer/157` | [enlace](https://opendata.vlci.valencia.es/dataset/estacions-atmosferiques-estaciones-atmosfericas) | Horaria | No | No |
| AEMET (estación 8416) | `opendata.aemet.es/opendata/api/observacion/convencional/datos/estacion/8416` | [enlace](https://opendata.aemet.es/centrodedescargas/inicio) | Horaria | Últimas 24 h | Sí |
| Histórico aire 2016–2022 | CKAN `datastore_search` | [enlace](https://opendata.vlci.valencia.es/dataset/hourly-air-quality-data-since-2016) | Carga única | Sí | No |

Ninguna fuente del Geoportal guarda histórico, solo dan el estado actual. Por eso hay que ir guardando capturas periódicas.

Campos que usamos de cada fuente:

- **Espiras:** `idpm` (punto de medida), `ih` (vehículos/hora; -1 o null si no hay dato), `fecha_actualizacion` (epoch en ms).
- **Tramos:** `idtramo`, `des_tramo` (calle), `lectura` (intensidad; -1 sin dato), `imv` (intensidad media).
- **Estado:** `idtramo`, `denominacion` (calle), `estado` (código de estado del tráfico).
- **Aire:** `nombre` (estación), `no2`, `pm10`, `pm25` (µg/m³), `fecha_carg` (epoch en ms).
- **Meteo municipal:** `nombre`, `temperatur`, `humedad_re`, `viento_vel`, `viento_dir`, `precipitac`, `fecha_carg`.
- **AEMET:** se pide en dos pasos. La primera llamada, con la cabecera `api_key`, devuelve una URL en el campo `datos`, y esa URL tiene las observaciones. La clave está en `.env` y no se sube a Git.
  Se usa la observación de la estación 8416 (Valencia), como indica el paso 5 del enunciado,
  y no la predicción diaria del municipio 46250 que aparece en la tabla de fuentes: para
  construir histórico interesa lo medido, no lo pronosticado.

#### Diagrama de la ingesta

```mermaid
flowchart TB
    subgraph SRV["Servidor siempre encendido (cron)"]
        REC["recolector.py"] --> GEO["Geoportal: espiras, tramos,<br/>estado, aire, meteo"]
        REC --> AEM["AEMET 8416"]
        REC --> PQ[("data/raw/&lt;ruta&gt;/fecha=.../*.parquet")]
        REC --> LOG[("_registro/ejecuciones.csv")]
    end
    PQ -- rsync --> RAW[("data/raw en el proyecto")]
    HIST["historico_aire.py<br/>carga única"] -- CKAN --> RAW

```

#### Programación con cron

```cron
15 * * * *   cd /opt/recolector && flock -n /tmp/rec_horario.lock venv/bin/python recolector.py espiras tramos aire meteo >> logs/cron.log 2>&1
*/15 * * * * cd /opt/recolector && flock -n /tmp/rec_estado.lock venv/bin/python recolector.py estado >> logs/cron.log 2>&1
20 */6 * * * cd /opt/recolector && flock -n /tmp/rec_aemet.lock venv/bin/python recolector.py aemet >> logs/cron.log 2>&1
```

- **Espiras, tramos, aire y meteo, cada hora:** `ih` es la intensidad de la última hora y el aire se actualiza cada hora, así que con una foto por hora no se pierde nada.
- **Estado del tráfico, cada 15 min:** cambia cada 3 minutos; para batch basta con una muestra cada cuarto de hora.
- **AEMET, cada 6 h:** cada llamada trae las últimas 24 h, así que con 4 al día no quedan huecos y no se supera el límite de peticiones.
- `flock -n` evita que se lancen dos ejecuciones a la vez si una se queda colgada.

#### Incidencias

- Hay espiras con `ih` y `fecha_actualizacion` a null, es decir, sensores sin lectura.
- En espiras y tramos el valor -1 significa "sin dato".
- En tramos, `imv` llega como texto en vez de número.
- En meteo los nombres de campo vienen recortados (`temperatur`, `humedad_re`).
- No todas las estaciones miden todos los contaminantes, así que hay nulos.
- La ficha de espiras aparece en el portal como "temporalmente con errores de procesamiento".
- La primera ejecución de AEMET falló con `'AEMET_API_KEY'` porque la clave no se había cargado del `.env`; quedó registrado en `ejecuciones.csv` y la siguiente ejecución ya funcionó.
- **Huecos de recogida.** El recolector ha corrido en un portátil, no en un servidor siempre
  encendido, y en macOS cron no se ejecuta mientras el equipo está apagado o en reposo.
  Entre el 28/10 y el 12/11, `ejecuciones.csv` registra:

  | Fuente | Frecuencia en cron | Capturas esperadas | Capturas reales |
  |---|---|---|---|
  | espiras, tramos, aire, meteo | cada hora | ~360 | 59 cada una |
  | estado | cada 15 min | ~1.440 | 204 (2 fallidas) |
  | aemet | cada 6 h | ~60 | 14 (1 fallida) |

  - Ningún día tiene las 24 capturas horarias; el máximo es 8 (5/11).
  - El 31/10 y el 12/11 no hay ninguna captura horaria (solo alguna de `estado`).
  - Entre el 28/10 a las 18:30 UTC y el 29/10 a las 12:30 UTC el equipo estuvo apagado.

  Esos huecos son definitivos: el Geoportal solo da la foto del momento. Es justo el
  motivo por el que el enunciado pide ejecutar el recolector en un VPS o servidor del centro.
- **Errores de red.** El 3/11 (19:45 UTC) y el 4/11 (16:45 UTC) la captura de `estado` falló
  con `NameResolutionError` (sin DNS/conexión) tras agotar los 3 reintentos. Quedó registrado
  en `ejecuciones.csv` y las demás fuentes no se vieron afectadas.
- Cada llamada a AEMET devuelve 13 observaciones, no 24 como se esperaba.


#### Comparativa Python vs NiFi

Se usó NiFi 2.10.0 en lugar de la 1.28.1 del enunciado; la plantilla exportada (`nifi/espiras.json`) corresponde a esa versión.

Se ha añadido un UpdateAttribute entre SplitJson y PutFile para dar a cada fichero un nombre con marca de tiempo; sin él, todos los trozos tendrían el mismo nombre.

| Aspecto | Recolector Python | Flujo NiFi |
|---|---|---|
| Tiempo de desarrollo | Rápido: añadir una fuente es una línea en `FUENTES` | Más lento: hay que configurar cada procesador y todas sus relaciones a mano |
| Facilidad para depurar un fallo | El traceback indica la línea exacta y el error queda en `ejecuciones.csv` | Aparece un aviso en el procesador, pero la causa hay que buscarla en el log del contenedor |
| Visibilidad del estado en ejecución | Solo `cron.log` y `ejecuciones.csv` | Muy buena: contadores, colas y Data Provenance de cada flowfile |
| Facilidad de versionado en Git | Muy fácil: un `.py` legible en el diff | Un `.json` largo y difícil de leer en el diff |
| Recursos necesarios en el servidor | Mínimos: Python, `requests` y `pyarrow`; se ejecuta y termina | Altos: Java en Docker siempre encendido |



### Bloque 3 — Data Lake

#### Despliegue de MinIO

El Data Lake ya está desplegado: un servicio MinIO (imagen `pgsty/minio`, compartido con el
Proyecto 1 y levantado desde su `docker-compose.yml`) con el bucket `datalake` creado. En el
apartado 7 se han subido aquí las capturas del recolector y el histórico de aire.

![Consola de MinIO con el bucket datalake](docs/img/minio_datalake.png)

#### P7 — Data Lake del Proyecto 4

**Zona raw.** `datalake/subir_raw.py` copia `data/raw/` en `raw/urbano/` del bucket `datalake`
respetando exactamente la estructura del recolector. Los datos ya llegan en Parquet y
particionados por fecha, así que raw es una copia fiel:

- **Incremental:** si un fichero ya existe en MinIO se omite; raw nunca se sobrescribe ni se
  borra. La primera ejecución subió 1.170 ficheros; la segunda, solo 1.
- **Excepción, `_registro/ejecuciones.csv`:** es el único fichero que crece en cada ejecución,
  así que se sustituye siempre por la versión nueva. Como solo se le añaden líneas, la nueva
  contiene a la anterior y no se pierde nada.
- **Qué se sube:** `trafico/`, `calidad_aire/` (capturas e histórico 2016–2022), `meteo/` y
  `_registro/`. Se dejan fuera `nifi/` (ampliación del Bloque 1) y dos JSON sueltos de la
  primera práctica, que no son del recolector.

**Automatización.** `datalake/actualizar_raw.sh` hace el `rsync` desde el servidor del
recolector (variable `RECOLECTOR_ORIGEN`) y después lanza `subir_raw.py`. El rsync va sin
`--delete`, para que raw solo se amplíe. En este proyecto el recolector corre en la misma
máquina, así que sin `RECOLECTOR_ORIGEN` se omite el rsync y se sube directamente.
En el Bloque 7 será la primera tarea del DAG de Airflow.

**Árbol de zonas y particiones**

```
datalake/
├─ raw/
│  ├─ itaca/<tabla>/anyo=AAAA-AA/        ← Proyecto 1
│  └─ urbano/                            ← Proyecto 4
│     ├─ _registro/ejecuciones.csv
│     ├─ trafico/{espiras,tramos,estado}/fecha=AAAA-MM-DD/<fuente>_AAAAMMDDTHHMMSSZ.parquet
│     ├─ calidad_aire/estaciones/fecha=AAAA-MM-DD/
│     ├─ calidad_aire/historico/origen={2016_2021,2021_2022}/datos.parquet
│     └─ meteo/{aemet,municipal}/fecha=AAAA-MM-DD/
└─ trusted/
   └─ itaca/<tabla>/anyo=AAAA-AA/        ← Proyecto 1 (Parquet)
```

La captura de `mc tree` con la estructura completa del Data Lake está en el README del
Proyecto 1, que comparte el bucket `datalake`.

**Clave de particionado: `fecha` (no `anyo`).** Los datos de P4 llegan de forma continua,
varias capturas al día, y las consultas del Bloque 4 serán por día u hora (cruzar tráfico,
aire y meteo). Con `fecha=`, cada día crea una partición nueva sin tocar las anteriores y
Spark lee solo los días que necesita. Con `anyo=` todo un año de capturas acabaría en una
sola carpeta. En P1, en cambio, los datos se generan por curso académico y se consultan por
curso, de ahí `anyo=`. El histórico de aire se separa por `origen=` porque es una carga única
de dos recursos con formatos de fecha distintos; repartirlo por fecha exigiría limpiar antes
las fechas, que es trabajo del Bloque 4.

**Zona trusted.** No se genera en esta práctica: en P4 raw ya es Parquet, y lo que falta es
limpieza real (fechas con día y mes intercambiados, duplicados, valores imposibles), que hará
Spark en el Bloque 4.

**Huecos de la recogida.** `datalake/medir_huecos.py` lee `raw/urbano/_registro/ejecuciones.csv`
con pandas y cuenta las capturas correctas por fuente y día frente a las esperadas (24/día
para espiras, tramos, aire y meteo; 96 para estado; 4 para AEMET). Del 28/10 al 3/12 (37 días):

| Fuente | Correctas | Esperadas | % |
|---|---|---|---|
| espiras | 149 | 888 | 16,8 |
| tramos | 150 | 888 | 16,9 |
| aire | 150 | 888 | 16,9 |
| meteo | 150 | 888 | 16,9 |
| estado | 538 | 3.552 | 15,1 |
| aemet | 30 | 148 | 20,3 |

Ningún día está completo, porque el recolector corre en un portátil que se apaga o entra en
reposo (ver Incidencias del Bloque 1). Hay 6 días sin ninguna captura horaria: 31/10, 22/11,
23/11, 27/11, 28/11 y 29/11. El 28/10 y el 3/12 son parciales por ser el primer día y el día
de la medida. Estos huecos no se pueden recuperar y el Bloque 4 tendrá que tratarlos.

<details><summary>Capturas correctas por día</summary>

| Día | espiras (/24) | tramos (/24) | aire (/24) | meteo (/24) | estado (/96) | aemet (/4) |
|---|---|---|---|---|---|---|
| 2026-10-28 | 3 | 3 | 3 | 3 | 5 | 1 |
| 2026-10-29 | 5 | 5 | 5 | 5 | 16 | 2 |
| 2026-10-30 | 3 | 3 | 3 | 3 | 14 | 0 |
| 2026-10-31 | 0 | 0 | 0 | 0 | 6 | 0 |
| 2026-11-01 | 1 | 1 | 1 | 1 | 8 | 1 |
| 2026-11-02 | 6 | 6 | 6 | 6 | 22 | 1 |
| 2026-11-03 | 7 | 7 | 7 | 7 | 21 | 1 |
| 2026-11-04 | 5 | 5 | 5 | 5 | 20 | 1 |
| 2026-11-05 | 8 | 8 | 8 | 8 | 26 | 1 |
| 2026-11-06 | 2 | 2 | 2 | 2 | 5 | 0 |
| 2026-11-07 | 4 | 4 | 4 | 4 | 5 | 1 |
| 2026-11-08 | 1 | 1 | 1 | 1 | 3 | 1 |
| 2026-11-09 | 7 | 7 | 7 | 7 | 22 | 2 |
| 2026-11-10 | 6 | 6 | 6 | 6 | 19 | 1 |
| 2026-11-11 | 1 | 1 | 1 | 1 | 7 | 0 |
| 2026-11-12 | 4 | 4 | 4 | 4 | 15 | 1 |
| 2026-11-13 | 8 | 8 | 8 | 8 | 28 | 2 |
| 2026-11-14 | 11 | 11 | 11 | 11 | 41 | 2 |
| 2026-11-15 | 5 | 5 | 5 | 5 | 24 | 2 |
| 2026-11-16 | 15 | 15 | 15 | 15 | 57 | 2 |
| 2026-11-17 | 4 | 4 | 4 | 4 | 14 | 0 |
| 2026-11-18 | 6 | 6 | 6 | 6 | 20 | 1 |
| 2026-11-19 | 5 | 5 | 5 | 5 | 14 | 1 |
| 2026-11-20 | 2 | 2 | 2 | 2 | 2 | 0 |
| 2026-11-21 | 2 | 2 | 2 | 2 | 2 | 0 |
| 2026-11-22 | 0 | 0 | 0 | 0 | 0 | 0 |
| 2026-11-23 | 0 | 0 | 0 | 0 | 0 | 0 |
| 2026-11-24 | 4 | 4 | 4 | 4 | 15 | 1 |
| 2026-11-25 | 5 | 6 | 6 | 6 | 21 | 1 |
| 2026-11-26 | 3 | 3 | 3 | 3 | 10 | 0 |
| 2026-11-27 | 0 | 0 | 0 | 0 | 4 | 0 |
| 2026-11-28 | 0 | 0 | 0 | 0 | 7 | 0 |
| 2026-11-29 | 0 | 0 | 0 | 0 | 3 | 0 |
| 2026-11-30 | 5 | 5 | 5 | 5 | 16 | 1 |
| 2026-12-01 | 4 | 4 | 4 | 4 | 15 | 1 |
| 2026-12-02 | 5 | 5 | 5 | 5 | 22 | 2 |
| 2026-12-03 | 2 | 2 | 2 | 2 | 9 | 0 |

</details>
