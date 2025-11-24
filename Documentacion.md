# DOCUMENTACION TECNICA - Proyecto MapReduce

## Tabla de Contenidos

1. [Resumen General](#resumen-general)
2. [Arquitectura del Proyecto](#arquitectura-del-proyecto)
3. [Componentes Principales](#componentes-principales)
4. [Implementación MapReduce](#implementacion-mapreduce)
5. [API REST](#api-rest)
6. [Scripts y Automatización](#scripts-y-automatizacion)
7. [Deployment en Hadoop/AWS](#deployment-en-hadoopaws)
8. [Guía de Uso](#guia-de-uso)

---

## Resumen General

Este proyecto implementa el paradigma MapReduce para análisis de datos de productos usando MRJob (framework Python). Procesa 20 productos de la Fake Store API y calcula estadísticas agregadas por categoría.

**Tecnologías:**
- Python 3.10+
- MRJob 0.7.4 (Framework MapReduce)
- FastAPI 0.109.0 (API REST)
- Uvicorn 0.27.0 (Servidor ASGI)
- Pandas 2.1.4 (Manipulación de datos)

**Funcionalidades:**
- Procesamiento MapReduce de datos (Mapper, Combiner, Reducer)
- Generación de estadísticas por categoría
- API REST para consultar resultados
- Scripts de automatización
- Compatibilidad con Hadoop/HDFS

---

## Arquitectura del Proyecto

### Estructura de Directorios

```
mapreduce/
│
├── api/
│   ├── main.py                   # API REST con FastAPI
│   └── __init__.py               # Inicializador del módulo
│
├── dataset/
│   ├── datos.json                # Datos originales (Fake Store API)
│   └── datos.csv                 # CSV generado automáticamente
│
├── hdfs/
│   ├── upload_to_hdfs.sh         # Script para subir datos a HDFS
│   └── README.md                 # Documentación HDFS
│
├── mapreduce/
│   └── job.py                    # Implementación MapReduce
│
├── convertir_json_a_csv.py       # Conversor JSON a CSV
├── ejecutar_proyecto.ps1         # Script de ejecución automática
├── requirements.txt              # Dependencias Python
├── resultado.csv                 # Salida generada por MapReduce
├── README.md                     # Guía rápida de inicio
└── DOCUMENTACION.md              # Este archivo
```

### Flujo de Datos

```
datos.json (20 productos)
    ↓
convertir_json_a_csv.py
    ↓
datos.csv (8 columnas)
    ↓
MapReduce (job.py)
    ├── Mapper: Lee CSV, emite (categoria, datos)
    ├── Combiner: Agrega localmente por categoría
    └── Reducer: Calcula estadísticas finales
    ↓
resultado.csv (4 categorías con estadísticas)
    ↓
API REST (main.py)
    └── 5 endpoints para consultar resultados
```

---

## Componentes Principales

### 1. Dataset (datos.json)

Archivo JSON con 20 productos de 4 categorías:
- electronics (6 productos)
- jewelery (4 productos)
- men's clothing (4 productos)
- women's clothing (6 productos)

**Estructura de cada producto:**
```json
{
  "id": 1,
  "title": "Nombre del producto",
  "price": 109.95,
  "description": "Descripción del producto",
  "category": "electronics",
  "image": "URL de la imagen",
  "rating": {
    "rate": 3.9,
    "count": 120
  }
}
```

### 2. Conversión a CSV (convertir_json_a_csv.py)

Convierte el JSON a formato CSV con 8 columnas:
- id
- title
- price
- description
- category
- image
- rating_rate
- rating_count

**Uso:**
```bash
python convertir_json_a_csv.py
```

**Salida:** `dataset/datos.csv` con todos los datos preservados.

### 3. MapReduce (mapreduce/job.py)

Implementación del paradigma MapReduce usando MRJob.

**Clase principal:** `ProductAnalysisJob(MRJob)`

#### Fases del MapReduce:

**A. Mapper**
```python
def mapper(self, _, line):
    # Lee cada línea del CSV
    # Parsea: id, title, price, description, category, image, rating_rate, rating_count
    # Emite: (categoria, {precio, rating_rate, rating_count, count})
```

**Entrada:** 1 línea CSV = 1 producto  
**Salida:** Par clave-valor (categoria, diccionario con datos)

**Ejemplo:**
```python
# Entrada: "1","Laptop",109.95,"...","electronics","...",3.9,120
# Salida: ("electronics", {precio: 109.95, rating_rate: 3.9, rating_count: 120, count: 1})
```

**B. Combiner**
```python
def combiner(self, categoria, valores):
    # Recibe múltiples valores de la misma categoría
    # Suma totales localmente
    # Emite: (categoria, datos agregados)
```

**Función:** Optimización que reduce tráfico de red al agregar datos localmente antes del reducer.

**Ejemplo:**
```python
# Entrada (3 productos de electronics):
#   {precio: 109.95, rating_rate: 3.9, rating_count: 120, count: 1}
#   {precio: 64.00, rating_rate: 3.3, rating_count: 203, count: 1}
#   {precio: 109.00, rating_rate: 2.9, rating_count: 470, count: 1}
#
# Salida (1 mensaje agregado):
#   {precio: 282.95, rating_rate: 10.1, rating_count: 793, count: 3}
```

**C. Reducer**
```python
def reducer(self, categoria, valores):
    # Recibe TODOS los valores de cada categoría
    # Suma totales globales
    # Calcula promedios
    # Emite: (categoria, "count,precio_promedio,rating_promedio,total_reviews")
```

**Función:** Agregación final y cálculo de estadísticas.

**Ejemplo:**
```python
# Entrada (todos los valores de electronics):
#   {precio: 282.95, rating_rate: 10.1, rating_count: 793, count: 3}
#   {precio: 1712.99, rating_rate: 10.6, rating_count: 1109, count: 3}
#
# Cálculos:
#   total_precio = 1995.94
#   total_rating = 20.7
#   total_reviews = 1902
#   count = 6
#   precio_promedio = 1995.94 / 6 = 332.66
#   rating_promedio = 20.7 / 6 = 3.45
#
# Salida:
#   ("electronics", "6,332.66,3.45,1902")
```

**D. Steps (Pipeline)**
```python
def steps(self):
    return [
        MRStep(
            mapper=self.mapper,
            combiner=self.combiner,
            reducer=self.reducer
        )
    ]
```

Define el orden de ejecución: mapper → combiner → reducer.

### 4. API REST (api/main.py)

API REST desarrollada con FastAPI que expone los resultados del MapReduce.

**Endpoints:**

**GET /**
```python
@app.get("/")
def root():
    # Información básica de la API
```
Retorna: Mensaje de bienvenida y lista de endpoints disponibles.

**GET /resultados**
```python
@app.get("/resultados")
def obtener_resultados():
    # Lee resultado.csv
    # Retorna todos los resultados
```
Retorna: Lista completa de estadísticas por categoría.

**GET /resultados/{categoria}**
```python
@app.get("/resultados/{categoria}")
def obtener_resultado_categoria(categoria: str):
    # Filtra resultado.csv por categoría específica
    # Retorna resultado de esa categoría o 404
```
Retorna: Estadísticas de la categoría solicitada.

**GET /estadisticas**
```python
@app.get("/estadisticas")
def obtener_estadisticas():
    # Calcula estadísticas agregadas de todas las categorías
```
Retorna: Totales globales (productos, ingresos, promedios).

**GET /health**
```python
@app.get("/health")
def health_check():
    # Verifica que la API esté funcionando
```
Retorna: Estado de la API.

**Ejecución:**
```bash
uvicorn api.main:app --reload
```

**Acceso:**
- API: http://localhost:8000
- Documentación interactiva: http://localhost:8000/docs

### 5. Resultado (resultado.csv)

Archivo CSV generado por el MapReduce con estadísticas por categoría.

**Formato:**
```csv
categoria,num_productos,precio_promedio,rating_promedio,total_reviews
electronics,6,332.50,3.48,1782
jewelery,4,221.00,3.35,970
men's clothing,4,51.06,3.70,1309
women's clothing,6,26.29,3.68,1675
```

**Columnas:**
- `categoria`: Nombre de la categoría
- `num_productos`: Total de productos en la categoría
- `precio_promedio`: Precio promedio de los productos
- `rating_promedio`: Rating promedio (escala de 0 a 5)
- `total_reviews`: Suma total de reviews de todos los productos

---

## Implementación MapReduce

### Conceptos Clave

**MapReduce** es un paradigma de programación para procesamiento paralelo de grandes volúmenes de datos.

**Fases:**

1. **Map:** Transforma datos de entrada en pares clave-valor
2. **Shuffle & Sort:** Agrupa valores por clave (automático en MRJob)
3. **Reduce:** Agrega valores por clave y genera resultado final

**Ventajas:**
- Procesamiento paralelo y distribuido
- Escalabilidad horizontal
- Tolerancia a fallos
- Abstracción de la complejidad de distribución

### MRJob Framework

MRJob es un framework Python que permite escribir jobs MapReduce que funcionan en:
- Modo local (desarrollo/testing)
- Modo Hadoop (producción en cluster)
- AWS EMR (cloud)

**Ventaja principal:** El mismo código funciona en todos los modos sin modificaciones.

**Ejecución en diferentes modos:**

```bash
# Modo local (sin Hadoop)
python job.py datos.csv

# Modo Hadoop (con Hadoop instalado)
python job.py -r hadoop hdfs:///data/input/datos.csv

# Modo AWS EMR
python job.py -r emr s3://mi-bucket/datos.csv
```

### Optimización con Combiner

El **Combiner** es una optimización importante en MapReduce:

**Sin Combiner:**
```
Mapper 1 → Red → Reducer
  ├─ ("electronics", {100, 3.5, 50, 1})
  ├─ ("electronics", {200, 4.0, 100, 1})
  └─ ("electronics", {150, 3.8, 75, 1})
```
3 mensajes enviados por red = Mayor tráfico

**Con Combiner:**
```
Mapper 1 → Combiner → Red → Reducer
  ├─ ("electronics", {100, 3.5, 50, 1})
  ├─ ("electronics", {200, 4.0, 100, 1})  → Combiner → ("electronics", {450, 11.3, 225, 3})
  └─ ("electronics", {150, 3.8, 75, 1})
```
1 mensaje enviado por red = Menos tráfico

**Beneficio:** Reduce significativamente el tráfico de red en clusters grandes.

---

## API REST

### FastAPI

FastAPI es un framework moderno para construir APIs con Python 3.10+.

**Características:**
- Alto rendimiento (similar a NodeJS y Go)
- Validación automática de datos
- Documentación interactiva automática (Swagger)
- Type hints nativos de Python
- Async/await support

### Estructura de la API

**Archivo:** `api/main.py`

**Componentes:**

1. **Inicialización:**
```python
from fastapi import FastAPI, HTTPException
app = FastAPI(title="MapReduce API", version="1.0")
```

2. **Función auxiliar:**
```python
def leer_resultados_csv():
    # Lee resultado.csv
    # Retorna lista de diccionarios con las estadísticas
```

3. **Endpoints:** 5 rutas definidas con decoradores `@app.get()`

4. **Manejo de errores:** Uso de `HTTPException` para errores HTTP

### Documentación Interactiva

FastAPI genera automáticamente:
- **Swagger UI:** http://localhost:8000/docs
- **ReDoc:** http://localhost:8000/redoc

Permite:
- Ver todos los endpoints
- Probar endpoints directamente desde el navegador
- Ver esquemas de request/response
- Descargar especificación OpenAPI

### Ejemplos de Uso

**Obtener todos los resultados:**
```bash
curl http://localhost:8000/resultados
```

**Obtener resultado de una categoría:**
```bash
curl http://localhost:8000/resultados/electronics
```

**Obtener estadísticas globales:**
```bash
curl http://localhost:8000/estadisticas
```

---

## Scripts y Automatización

### ejecutar_proyecto.ps1

Script PowerShell que automatiza todo el pipeline de ejecución.

**Pasos que realiza:**

1. **Activar entorno virtual**
```powershell
.\venv\Scripts\Activate.ps1
```

2. **Ejecutar MapReduce**
```powershell
python mapreduce/job.py dataset/datos.csv > output_temp.txt
```
Ejecuta el job y guarda salida temporal.

3. **Convertir salida a CSV**
```powershell
python -c "código de conversión..."
```
La salida de MRJob está en formato tab-separated. Este código Python:
- Lee `output_temp.txt`
- Parsea líneas con formato: `"categoria"\t"valores"`
- Convierte a CSV estructurado
- Genera `resultado.csv`

4. **Mostrar resultados**
```powershell
Get-Content resultado.csv
```
Muestra el contenido del archivo generado.

5. **Limpiar archivos temporales**
```powershell
Remove-Item output_temp.txt
```

**Uso:**
```powershell
.\ejecutar_proyecto.ps1
```

**Salida esperada:**
```
========================================
  PIPELINE MAPREDUCE CON MRJOB
========================================

[1/4] Activando entorno virtual...
[2/4] Ejecutando job MapReduce...
  Exito: Job MapReduce completado
[3/4] Convirtiendo resultados a CSV...
  Exito: CSV generado
[4/4] Resultados:
categoria,num_productos,precio_promedio,rating_promedio,total_reviews
electronics,6,332.50,3.48,1782
...

========================================
  PIPELINE COMPLETADO EXITOSAMENTE
========================================
```

### convertir_json_a_csv.py

Script Python que convierte el JSON original a formato CSV.

**Funcionalidad:**
```python
def convertir_json_a_csv():
    # 1. Lee dataset/datos.json
    with open('dataset/datos.json', 'r', encoding='utf-8') as f:
        productos = json.load(f)
    
    # 2. Crea dataset/datos.csv con 8 columnas
    with open('dataset/datos.csv', 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=[...], quoting=csv.QUOTE_ALL)
        writer.writeheader()
        
        # 3. Escribe cada producto
        for producto in productos:
            writer.writerow({
                'id': producto['id'],
                'title': producto['title'],
                'price': producto['price'],
                'description': producto['description'],
                'category': producto['category'],
                'image': producto['image'],
                'rating_rate': producto['rating']['rate'],
                'rating_count': producto['rating']['count']
            })
```

**Características:**
- Usa `csv.QUOTE_ALL` para manejar correctamente campos con comas
- Preserva todos los datos del JSON (8 columnas completas)
- Codificación UTF-8 para caracteres especiales

**Uso:**
```bash
python convertir_json_a_csv.py
```

---

## Deployment en Hadoop/AWS

### HDFS (Hadoop Distributed File System)

HDFS es el sistema de archivos distribuido de Hadoop.

**Carpeta:** `hdfs/`

**Script:** `upload_to_hdfs.sh`

**Funcionalidad:**
```bash
#!/bin/bash

# 1. Verifica que Hadoop esté disponible
if ! command -v hdfs &> /dev/null; then
    echo "ERROR: Comando 'hdfs' no encontrado."
    exit 1
fi

# 2. Verifica que HDFS esté corriendo
if ! hdfs dfsadmin -report &> /dev/null; then
    echo "ERROR: HDFS no está corriendo."
    exit 1
fi

# 3. Crea directorio en HDFS
hdfs dfs -mkdir -p /data/input

# 4. Sube archivo a HDFS
hdfs dfs -put -f ../dataset/datos.csv /data/input/

# 5. Verifica la subida
hdfs dfs -test -e /data/input/datos.csv
hdfs dfs -ls /data/input/datos.csv
```

**Uso:**
```bash
cd hdfs
bash upload_to_hdfs.sh
```

### Ejecución en Hadoop

**Una vez los datos están en HDFS:**

```bash
# Ejecutar job MapReduce en Hadoop
python mapreduce/job.py -r hadoop hdfs:///data/input/datos.csv
```

**MRJob automáticamente:**
- Detecta el flag `-r hadoop`
- Se conecta al cluster Hadoop
- Distribuye el job a los nodos
- Ejecuta Mapper, Combiner, Reducer en paralelo
- Guarda resultados en HDFS

**Descargar resultados:**
```bash
hdfs dfs -get /user/$USER/output/part-00000 resultado_hadoop.txt
```

### AWS EMR (Elastic MapReduce)

AWS EMR es el servicio de Hadoop administrado de AWS.

**Pasos para deployment:**

1. **Crear bucket S3:**
```bash
aws s3 mb s3://mi-bucket-mapreduce
```

2. **Subir archivos a S3:**
```bash
aws s3 cp dataset/datos.csv s3://mi-bucket-mapreduce/input/
aws s3 cp mapreduce/job.py s3://mi-bucket-mapreduce/code/
```

3. **Crear cluster EMR:**
```bash
aws emr create-cluster \
  --name "MapReduce-Cluster" \
  --release-label emr-6.10.0 \
  --applications Name=Hadoop Name=Spark \
  --instance-type m5.xlarge \
  --instance-count 3 \
  --use-default-roles
```

4. **Ejecutar job:**
```bash
python job.py -r emr s3://mi-bucket-mapreduce/input/datos.csv \
  --output-dir=s3://mi-bucket-mapreduce/output/
```

5. **Descargar resultados:**
```bash
aws s3 cp s3://mi-bucket-mapreduce/output/part-00000 resultado_emr.txt
```

**Nota:** MRJob maneja automáticamente la configuración y ejecución en EMR.

---

## Guía de Uso

### Instalación Inicial

**Prerequisitos:**
- Python 3.10 o superior
- PowerShell (Windows)
- Git (para clonar el repositorio)

**Pasos:**

1. Clonar el repositorio:
```bash
git clone https://github.com/AngelMC1/MapReduce.git
cd MapReduce
```

2. Crear entorno virtual:
```powershell
python -m venv venv
```

3. Activar entorno virtual:
```powershell
.\venv\Scripts\Activate.ps1
```

Si hay error de permisos:
```powershell
Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned
```

4. Instalar dependencias:
```powershell
pip install -r requirements.txt
```

### Ejecución Rápida

**Opción 1: Script automático (Recomendado)**
```powershell
.\ejecutar_proyecto.ps1
```

**Opción 2: Paso a paso**
```powershell
# 1. Activar entorno
.\venv\Scripts\Activate.ps1

# 2. (Opcional) Convertir JSON a CSV si no existe
python convertir_json_a_csv.py

# 3. Ejecutar MapReduce
python mapreduce/job.py dataset/datos.csv

# 4. Ver resultados
Get-Content resultado.csv
```

**Opción 3: Levantar API**
```powershell
# 1. Activar entorno
.\venv\Scripts\Activate.ps1

# 2. Iniciar servidor
uvicorn api.main:app --reload

# 3. Acceder a http://localhost:8000/docs
```

### Modificar Datos

Para usar datos propios:

1. Editar `dataset/datos.json` con el formato:
```json
[
  {
    "id": 1,
    "title": "Producto",
    "price": 99.99,
    "description": "Descripción",
    "category": "categoria",
    "image": "url",
    "rating": {"rate": 4.5, "count": 100}
  }
]
```

2. Convertir a CSV:
```bash
python convertir_json_a_csv.py
```

3. Ejecutar proyecto:
```bash
.\ejecutar_proyecto.ps1
```

### Solución de Problemas

**"python no se reconoce..."**
- Python no está instalado o no está en el PATH
- Descargar de https://python.org
- Durante instalación, marcar "Add Python to PATH"

**"No se puede cargar el archivo... ejecución de scripts"**
- Ejecutar como administrador:
```powershell
Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned
```

**"ModuleNotFoundError: No module named 'mrjob'"**
- Activar entorno virtual: `.\venv\Scripts\Activate.ps1`
- Instalar dependencias: `pip install -r requirements.txt`

**"FileNotFoundError: datos.csv"**
- Ejecutar conversor: `python convertir_json_a_csv.py`

**Problemas con HDFS:**
- Verificar que Hadoop esté instalado: `hdfs version`
- Verificar servicios: `jps` (debe mostrar NameNode, DataNode)
- Iniciar HDFS: `start-dfs.sh`

### Comandos Útiles

**Ver logs de MRJob:**
```bash
python mapreduce/job.py dataset/datos.csv --verbose
```

**Ejecutar con más workers (paralelo):**
```bash
python mapreduce/job.py dataset/datos.csv --num-cores=4
```

**Ver solo salida sin logs:**
```bash
python mapreduce/job.py dataset/datos.csv --no-output
```

**Ejecutar en modo Hadoop:**
```bash
python mapreduce/job.py -r hadoop hdfs:///data/input/datos.csv
```

**Verificar sintaxis Python:**
```bash
python -m py_compile mapreduce/job.py
```

**Ver dependencias instaladas:**
```bash
pip list
```

**Actualizar dependencias:**
```bash
pip install --upgrade -r requirements.txt
```

---

## Conceptos Académicos

### Paradigma MapReduce

MapReduce es un modelo de programación para procesar grandes conjuntos de datos en paralelo.

**Características:**
- **Paralelización automática:** El framework distribuye el trabajo
- **Tolerancia a fallos:** Re-ejecución automática de tareas fallidas
- **Localidad de datos:** Procesamiento cerca de donde están los datos
- **Escalabilidad:** Funciona con 1 o 1000 nodos

**Aplicaciones:**
- Análisis de logs
- Indexación web (Google)
- Procesamiento de datos masivos
- Machine Learning distribuido
- Análisis de redes sociales

### MRJob vs Hadoop Nativo

**MRJob (Python):**
- Fácil de escribir y debuggear
- Portabilidad entre local y Hadoop
- Ideal para prototipado rápido
- Performance ligeramente menor

**Hadoop Nativo (Java):**
- Máximo performance
- Más complejo de escribir
- Requiere compilación
- Standard en producción enterprise

**Veredicto:** MRJob es ideal para desarrollo, prototipado y proyectos académicos. Hadoop nativo para producción a gran escala.

### Arquitectura Hadoop

**Componentes principales:**

1. **HDFS (Storage):**
   - NameNode: Metadatos del filesystem
   - DataNode: Almacenamiento real de bloques
   - Replicación: 3 copias por defecto

2. **YARN (Resource Management):**
   - ResourceManager: Asignación de recursos
   - NodeManager: Ejecución de tareas
   - ApplicationMaster: Coordinación de jobs

3. **MapReduce (Processing):**
   - JobTracker: Coordinación de jobs (legacy)
   - TaskTracker: Ejecución de tasks (legacy)
   - En YARN: ApplicationMaster maneja jobs

**Flujo de ejecución:**
```
Cliente → JobClient → ResourceManager → ApplicationMaster
    → Map Tasks (distribuidos) → Shuffle & Sort
    → Reduce Tasks (distribuidos) → Output a HDFS
```

### FastAPI vs Frameworks Tradicionales

**FastAPI:**
- Moderno (Python 3.10+)
- Async nativo
- Validación automática (Pydantic)
- Documentación automática (OpenAPI)
- Alto performance

**Flask:**
- Tradicional
- Sync por defecto
- Simple y minimalista
- Gran ecosistema

**Django:**
- Full-stack
- ORM integrado
- Admin panel
- Más pesado

**Veredicto:** FastAPI es ideal para APIs modernas, microservicios y proyectos que requieren alta performance.

---

## Referencias

**MapReduce:**
- Google MapReduce Paper: https://research.google/pubs/pub62/
- Hadoop Documentation: https://hadoop.apache.org/docs/

**MRJob:**
- MRJob Documentation: https://mrjob.readthedocs.io/
- MRJob GitHub: https://github.com/Yelp/mrjob

**FastAPI:**
- FastAPI Documentation: https://fastapi.tiangolo.com/
- Pydantic: https://docs.pydantic.dev/

**AWS EMR:**
- EMR Documentation: https://docs.aws.amazon.com/emr/
- EMR Best Practices: https://aws.amazon.com/emr/features/

**Python:**
- Python Documentation: https://docs.python.org/3/
- PEP 8 Style Guide: https://pep8.org/

---

## Contacto y Soporte

**Repositorio:** https://github.com/AngelMC1/MapReduce

**Licencia:** Proyecto académico - EAFIT 2025-2

**Curso:** Telemática




