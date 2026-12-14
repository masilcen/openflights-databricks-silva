# OpenFlights | Pipeline de datos en Databricks Free Edition

¿Cuántas rutas y cuántos aeropuertos de destino distintos registra cada aerolínea en OpenFlights? Este proyecto transforma archivos de rutas, aeropuertos y aerolíneas en una tabla que responde a esa pregunta. El resultado permite comparar la cobertura registrada de cada aerolínea sin tener que cruzar manualmente los archivos de origen.

El proyecto usa una arquitectura Bronze, Silver y Gold, con cómputo Serverless, tablas Delta, gobernanza en Unity Catalog y orquestación con Lakeflow Jobs.

## 1. Fuente de datos

La fuente es [OpenFlights: datos de aeropuertos, aerolíneas y rutas](https://openflights.org/data). Se utilizan `routes.dat`, `airports.dat` y `airlines.dat`. En el volumen del proyecto se guardan como `routes.dat.txt`, `airports.dat.txt` y `airlines.dat.txt`, sin cambiar su contenido.

Las rutas representan una **instantánea histórica**, no vuelos en tiempo real ni horarios vigentes. Una ruta tiene dirección: un trayecto de A a B no equivale al trayecto de B a A. La atribución y las condiciones de uso están en la página de la fuente.

## 2. Arquitectura

```mermaid
flowchart LR
    R["OpenFlights: archivo de rutas"] --> L["Volumen landing: dos lotes CSV"]
    L -->|"Auto Loader"| B["Bronze: rutas crudas y archivo de origen"]
    A["OpenFlights: aeropuertos y aerolíneas"] --> S["Silver: rutas limpias y enriquecidas"]
    B --> S
    S --> G["Gold: rutas y destinos por aerolínea"]
    G --> P["Perfil lector: filas autorizadas"]
```

- **Bronze:** carga los archivos nuevos en `pf_silva.bronze.rutas_raw` y conserva el archivo de origen en cada fila mediante `archivo_origen`.
- **Silver:** ajusta tipos, trata valores nulos, elimina duplicados por la clave de negocio y cruza las rutas con aeropuertos y aerolíneas. El notebook muestra métricas antes y después de la limpieza.
- **Gold:** publica `pf_silva.gold.rutas_por_aerolinea`, con una fila por aerolínea y dos métricas principales: `total_rutas` y `destinos_distintos`.

## 3. Componentes implementados y evidencias

Se mantuvieron los cinco componentes base. No se eligieron temas opcionales como sustitutos.

| Parte | Implementación | Evidencia validada |
| --- | --- | --- |
| V1 · Bronze | Auto Loader para CSV, `schemaLocation`, checkpoint y `archivo_origen`. | La primera ejecución cargó 33 831 filas del lote 01. La segunda conservó esas 33 831 y añadió 33 832 del lote 02: 67 663 filas en total. |
| V2 · Silver | Tipado, tratamiento de nulos, deduplicación y cruces con los datos de referencia. | El notebook muestra las métricas antes y después; Silver terminó con 66 765 filas en la ejecución validada. |
| C1 · Gold y calidad | Resumen por aerolínea con restricciones `NOT NULL` en `total_rutas` y `destinos_distintos`. | La prueba separada intentó insertar `total_rutas = NULL` y Delta rechazó la fila. El error literal se muestra en la salida del notebook de prueba. |
| C2 · Orquestación | Job `openflights_pipeline_silva` con las tareas `bronze`, `silver` y `gold` encadenadas. `silver` tiene un reintento inmediato, sin reintentos extra por autooptimización. El disparador está programado a diario a las 17:50, zona `America/Costa_Rica`. | Una misma ejecución manual terminó en `Succeeded` con las tres tareas correctas, en 1 min 18 s. La captura del horario demuestra la configuración del disparador por separado. |
| C3 · Gobernanza | Esquemas por capa; acceso de mínimo privilegio; filtro de filas controlado por `acceso_aerolinea_c3`; etiqueta `clasificacion_c3=restringido_demo` en las dos métricas de Gold. | `SHOW GRANTS` muestra `USE CATALOG`, `USE SCHEMA` y `SELECT` sobre la tabla Gold. El perfil lector pasó de 0 filas a 1 tras autorizar la aerolínea con ID 10. |
| C4 · CI/CD | Git folder de Databricks conectado a GitHub, rama de trabajo `dev` y promoción de código mediante pull request. | El pull request #1 quedó `Merged` de `dev` a `main` e integró seis notebooks. |
| C5 · Observabilidad y optimización | Consulta de linaje en tablas del sistema y liquid clustering por `id_aerolinea` en Silver, la mayor de las tablas comparadas en la prueba de optimización. | `DESCRIBE DETAIL` muestra `id_aerolinea` en `clusteringColumns`. `OPTIMIZE` se ejecutó y Silver mantuvo 66 765 filas. El conteo confirma que no cambió el número de filas; no demuestra por sí solo una mejora de rendimiento. |

## 4. Decisiones de diseño

- **Separar los originales de los lotes.** Los archivos de origen quedan en `originales/`; Auto Loader lee el directorio `rutas/`. Así los archivos de referencia no entran en la ingesta de rutas.
- **Conservar el checkpoint de Bronze.** El checkpoint registra el avance de la ingesta. Se reutiliza entre ejecuciones para que el segundo lote no vuelva a cargar el primero. `schemaLocation` conserva el esquema usado por Auto Loader.
- **Limpiar antes de agregar.** Silver concentra las conversiones, los nulos, la deduplicación y los cruces. Gold se dedica a responder la pregunta de negocio sobre los datos ya preparados.
- **Separar la prueba negativa de la carga.** `03_gold_prueba_calidad` demuestra un rechazo deliberado y no forma parte del Job. Una fila inválida no debe ser parte de la ejecución normal.
- **Limitar el acceso del lector.** El permiso de lectura se concede sobre la tabla Gold, no sobre todo el esquema. La tabla de mapeo controla qué filas puede consultar ese perfil.
- **Separar el versionado de la ejecución.** El pull request integra el código en GitHub. No despliega ni ejecuta el Job automáticamente. El Job validado sigue apuntando a los notebooks originales del workspace.

## 5. Cómo ejecutar el proyecto

### En el entorno ya preparado

1. En Databricks, abre **Jobs & Pipelines** y entra en `openflights_pipeline_silva`.
2. Pulsa **Run now** y abre la ejecución en **Runs**.
3. Comprueba que `bronze`, `silver` y `gold` terminan en `Succeeded` dentro de la misma ejecución.
4. Revisa el conteo por archivo en Bronze, las métricas antes y después en Silver y el resumen por aerolínea en Gold.

No borres el checkpoint ni recrees los lotes para una ejecución normal. Los conteos de este README corresponden a la prueba con los dos lotes del proyecto, no son valores fijos para otras entradas.

### Para reconstruirlo en otro workspace

1. Clona el repositorio como **Git folder** en un workspace de Databricks Free Edition con Serverless. Verifica que la cuenta operadora pueda crear o administrar los objetos necesarios.
2. Crea o verifica el catálogo `pf_silva`, los esquemas `bronze`, `silver` y `gold`, y el volumen gestionado `pf_silva.bronze.landing`. Dentro del volumen, verifica las carpetas `originales/` y `rutas/`. Coloca los tres archivos de origen, con los nombres indicados arriba, en `/Volumes/pf_silva/bronze/landing/originales/`.
3. Para reproducir la evidencia incremental en un entorno nuevo, prepara primero solo `rutas_lote_01.csv` con la celda de preparación de `01_bronze`, ejecuta la ingesta y registra el conteo. Después genera `rutas_lote_02.csv` con esa misma celda, vuelve a ejecutar la ingesta y comprueba ambos conteos con el mismo checkpoint.
4. Ejecuta `02_silver` y después `03_gold`. Verifica sus salidas antes de configurar el Job.
5. Si el Job no existe, créalo en **Jobs & Pipelines** con tres tareas de tipo **Notebook**, fuente **Workspace** y cómputo **Serverless**. Asocia `bronze` a `01_bronze`, `silver` a `02_silver` y `gold` a `03_gold`. Configura `silver` para que dependa de `bronze` y `gold` de `silver`, ambas con **All succeeded**. Usa la cuenta operadora en **Run as**, configura el reintento de `silver` y añade el disparador indicado en C2.
6. Ejecuta las verificaciones por separado. Usa `03_gold_prueba_calidad` para demostrar el rechazo esperado. Antes de ejecutar `04_gobernanza`, verifica que las identidades operadora y lectora existan en el workspace y correspondan a ese entorno. Ejecuta `05_observabilidad` con una identidad que tenga acceso a la tabla del sistema consultada.

| Notebook | Uso |
| --- | --- |
| 01_bronze.ipynb | Ingesta incremental y conteo por archivo. También contiene la preparación de lotes para la demostración. |
| 02_silver.ipynb | Limpieza, cruces y métricas antes y después. |
| 03_gold.ipynb | Resumen por aerolínea y reglas de calidad. |
| 03_gold_prueba_calidad.ipynb | Prueba deliberada de rechazo, fuera del Job. |
| 04_gobernanza.ipynb | Permisos, filtro de filas, mapeo y etiquetas. |
| 05_observabilidad.ipynb | Linaje y comprobación de liquid clustering. |

## 6. Evidencias visuales

### C2 · Ejecución del Job

![Ejecución exitosa del Job OpenFlights con las tareas bronze, silver y gold](Evidencias/c2-job-succeeded.png)

### C2 · Reintento de la tarea Silver

![Política de silver: un reintento inmediato y dos intentos en total](Evidencias/Reintento.png)

### C2 · Disparador programado

![Disparador diario a las 17:50](Evidencias/Disparador.png)






### Bronze · Ingesta incremental

![SchemaLocation y archivo de origen](Evidencias/SchemaLocation_y_archivo_origen.png)

![Conteo de filas del lote 1](Evidencias/Conteo_Lote_1.png)

![Conteo de filas tras cargar el lote 2](Evidencias/Conteo_Lote_2.png)

### Silver · Métricas antes y después

![Métricas de calidad de Silver antes y después de la limpieza](Evidencias/Metricas_Silver.png)

### C1 · Gold y calidad

![Conteo de rutas por aerolínea](Evidencias/Conteo_Rutas_x_aerolinea.png)

![Reglas de calidad de Gold](Evidencias/Reglas_Gold.png)

![Fallo intencional en la prueba de calidad](Evidencias/Fallo_Intencional.png)

### C3 · Gobernanza

![Permisos del perfil lector](Evidencias/Permisos_Lector.png)

![Validación del perfil lector, captura 1](Evidencias/Lector_1.png)

![Validación del perfil lector, captura 2](Evidencias/Lector_2.png)

### C4 · CI/CD

![Evidencia del repositorio Git](Evidencias/Git.png)

![Job OpenFlights del bundle desplegado en dev](Evidencias/Job_openflights_bundle_dev_silva.png)

![Ejecución del Job del bundle en dev](Evidencias/Job_ejecucion_DEV.png)

![Job OpenFlights del bundle desplegado en prod](Evidencias/Job_openflights_bundle_prod_silva.png)

![Ejecución del Job del bundle en prod](Evidencias/Job_ejecucion_PROD.png)

### C5 · Observabilidad y optimización

![Linaje de las tablas de OpenFlights](Evidencias/Linaje.png)

![Tabla seleccionada para liquid clustering](Evidencias/Tabla_para_liquid_clustering.png)

![Evidencia de liquid clustering](Evidencias/Liquid_clustering.png)

