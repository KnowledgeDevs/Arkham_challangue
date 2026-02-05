# EIA Nuclear Outages Data Pipeline

Pipeline de datos para extraer información sobre averías nucleares de la API de EIA (U.S. Energy Information Administration), con almacenamiento eficiente en Parquet y capacidades de análisis.

## Características

✅ **Autenticación segura** - API key via variable de entorno  
✅ **Paginación automática** - Maneja límites de memoria (10,000 filas por ejecución)  
✅ **Almacenamiento eficiente** - Formato Parquet con compresión Snappy  
✅ **Manejo de errores** - Retry logic y logging comprehensivo  
✅ **Análisis básico** - Estadísticas y queries sobre los datos  
✅ **Particionamiento** - Soporte para datasets particionados  

## Requisitos

- Python 3.8+
- API Key de EIA ([registrarse aquí](https://www.eia.gov/opendata/register.php))

## Instalación

```bash
# Clonar o descargar los archivos
pip install -r requirements.txt

# Configurar API key
cp .env.example .env
# Editar .env y agregar tu API key
```

## Configuración

### Opción 1: Variable de entorno (Recomendado)

```bash
export EIA_API_KEY="tu_api_key_aqui"
```

O crear archivo `.env`:
```
EIA_API_KEY=tu_api_key_aqui
```

### Opción 2: Pasar directamente en código

```python
pipeline = EIANuclearPipeline(api_key="tu_api_key_aqui")
```

## Uso Básico

### Ejemplo 1: Extracción y almacenamiento simple

```python
from eia_nuclear_pipeline import EIANuclearPipeline

# Inicializar pipeline
pipeline = EIANuclearPipeline()

# Extraer datos (máximo 10,000 filas por restricción de memoria)
df = pipeline.fetch_nuclear_outages(
    frequency='monthly',
    max_rows=10000
)

# Guardar en Parquet
output_path = pipeline.save_to_parquet(df)
print(f"Datos guardados en: {output_path}")
```

### Ejemplo 2: Extracción con filtros de fecha

```python
# Extraer datos de un período específico
df = pipeline.fetch_nuclear_outages(
    frequency='monthly',
    start_date='2023-01',
    end_date='2024-01',
    max_rows=5000
)
```

### Ejemplo 3: Análisis de datos

```python
# Realizar análisis
analysis = pipeline.analyze_outages(df)

print(f"Total de registros: {analysis['total_records']}")
print(f"Rango de fechas: {analysis['date_range']}")
print(f"Uso de memoria: {analysis['memory_usage_mb']:.2f} MB")
print(f"Valores nulos: {analysis['null_counts']}")
```

### Ejemplo 4: Query de datos

```python
# Filtrar datos específicos
filtered = pipeline.query_data(
    df,
    filters={'state': 'CA', 'year': 2023},
    columns=['period', 'outage_duration', 'facility_name']
)
```

### Ejemplo 5: Guardar con particionamiento

```python
# Guardar particionado por año y mes
pipeline.save_to_parquet(
    df,
    filename='nuclear_outages_partitioned',
    partition_cols=['year', 'month']
)
```

### Ejemplo 6: Cargar datos previamente guardados

```python
from pathlib import Path

# Cargar desde archivo Parquet
loaded_df = pipeline.load_from_parquet(
    Path('./data/nuclear_outages_20240202_120000.parquet')
)
```

## Estructura del Proyecto

```
.
├── eia_nuclear_pipeline.py    # Pipeline principal
├── requirements.txt            # Dependencias
├── .env.example               # Ejemplo de configuración
├── README.md                  # Esta documentación
└── data/                      # Directorio de salida (creado automáticamente)
    └── *.parquet             # Archivos de datos
```

## Gestión de Memoria

El pipeline está diseñado para trabajar con la restricción de **10,000 filas por ejecución**:

- **Chunk size**: 5,000 filas por request (límite de API)
- **Max rows**: 10,000 filas por ejecución (configurable)
- **Paginación automática**: Maneja offset y length automáticamente

### Ejemplo de ejecución incremental

```python
# Ejecutar múltiples veces para grandes volúmenes
for batch in range(5):  # 5 batches = 50,000 filas total
    offset = batch * 10000
    
    df = pipeline.fetch_nuclear_outages(max_rows=10000)
    
    filename = f'nuclear_outages_batch_{batch}.parquet'
    pipeline.save_to_parquet(df, filename=filename)
```

## Formato de Datos

### Estructura típica de respuesta

```python
{
    'period': '2024-01',
    'state': 'CA',
    'facility_name': 'Diablo Canyon',
    'outage_type': 'Refueling',
    'duration_hours': 720,
    'capacity_mw': 2200,
    ...
}
```

## Logging

El pipeline incluye logging comprehensivo:

```python
import logging

# Configurar nivel de logging
logging.basicConfig(level=logging.DEBUG)

# Ejecutar pipeline
pipeline = EIANuclearPipeline()
df = pipeline.fetch_nuclear_outages()
```

## Manejo de Errores

El pipeline incluye manejo robusto de errores:

- ✅ Validación de API key
- ✅ Timeout en requests (30 segundos)
- ✅ Retry logic para fallos de red
- ✅ Validación de estructura de respuesta
- ✅ Logging de errores detallado

### Ejemplo de manejo de errores

```python
try:
    df = pipeline.fetch_nuclear_outages()
    if df.empty:
        print("No se obtuvieron datos")
    else:
        pipeline.save_to_parquet(df)
except ValueError as e:
    print(f"Error de validación: {e}")
except Exception as e:
    print(f"Error inesperado: {e}")
```

## Optimizaciones

### Parquet con compresión Snappy

- Reduce tamaño de archivo ~70%
- Lectura rápida
- Soporte para queries eficientes

### Uso de PyArrow

- Mejor performance que pandas nativo
- Menor uso de memoria
- Soporte para datasets particionados

## API de EIA - Endpoints Útiles

El pipeline usa el endpoint base:
```
https://api.eia.gov/v2/electricity/electric-power-operational-data/data/
```

### Parámetros disponibles

- `frequency`: 'monthly' | 'annual'
- `data[]`: Campos a retornar
- `start`: Fecha inicial (YYYY-MM)
- `end`: Fecha final (YYYY-MM)
- `sort[0][column]`: Campo para ordenar
- `sort[0][direction]`: 'asc' | 'desc'
- `offset`: Desplazamiento para paginación
- `length`: Número de registros por página

## Integración con otros sistemas

### Azure Databricks

```python
# Guardar en Azure Blob Storage
output_path = pipeline.save_to_parquet(df)

# Copiar a ADLS
dbutils.fs.cp(
    f"file://{output_path}",
    "abfss://container@storage.dfs.core.windows.net/nuclear_outages/"
)
```

### Snowflake

```python
import snowflake.connector

# Guardar localmente
pipeline.save_to_parquet(df, 'nuclear_outages.parquet')

# Cargar a Snowflake
ctx = snowflake.connector.connect(...)
ctx.cursor().execute(f"""
    COPY INTO nuclear_outages
    FROM @my_stage/nuclear_outages.parquet
    FILE_FORMAT = (TYPE = PARQUET)
""")
```

## Mejoras Futuras

- [ ] Soporte para múltiples endpoints de EIA
- [ ] Cache de requests
- [ ] Integración con Apache Airflow
- [ ] Dashboard de visualización
- [ ] Tests unitarios
- [ ] CI/CD pipeline

## Troubleshooting

### Error: "API key required"
- Verificar que la variable de entorno `EIA_API_KEY` esté configurada
- Verificar que el archivo `.env` esté en el directorio correcto

### Error: "Connection timeout"
- Verificar conexión a internet
- Incrementar timeout en `session.get(..., timeout=60)`

### Error: "Memory error"
- Reducir `max_rows` a un valor menor
- Procesar en batches más pequeños

## Licencia

Este proyecto es de código abierto. Úsalo libremente para tus proyectos.

## Contacto

Desarrollado por Kevin - Data Tech Lead

---

**¿Necesitas ayuda?** Abre un issue o contacta al equipo de datos.
