# EIA API Reference - Nuclear Outages

## Base URL
```
https://api.eia.gov/v2
```

## Authentication
Todos los requests requieren un API key que puede ser pasado como:
- Query parameter: `?api_key=YOUR_KEY`
- Header: `X-Api-Key: YOUR_KEY`

Obtén tu API key en: https://www.eia.gov/opendata/register.php

## Endpoints Principales

### 1. Electric Power Operational Data
```
GET /electricity/electric-power-operational-data/data/
```

**Descripción**: Datos mensuales y anuales de operaciones de energía eléctrica por estado, sector y fuente de energía.

**Fuente**: Form EIA-923

**Parámetros**:
- `frequency`: 'monthly' | 'annual'
- `data[]`: Array de campos a retornar
- `start`: Fecha inicial (YYYY-MM)
- `end`: Fecha final (YYYY-MM)
- `sort[0][column]`: Campo para ordenar
- `sort[0][direction]`: 'asc' | 'desc'
- `offset`: Desplazamiento para paginación
- `length`: Registros por página (máx: 5000)

**Ejemplo Request**:
```bash
curl "https://api.eia.gov/v2/electricity/electric-power-operational-data/data/?frequency=monthly&data[0]=ash-content&data[1]=consumption-for-eg&sort[0][column]=period&sort[0][direction]=desc&offset=0&length=5000&api_key=YOUR_KEY"
```

**Ejemplo Response**:
```json
{
  "response": {
    "total": 12500,
    "dateFormat": "YYYY-MM",
    "frequency": "monthly",
    "data": [
      {
        "period": "2024-01",
        "stateId": "CA",
        "sectorId": 1,
        "fuelTypeId": "NUC",
        "ash-content": 0.0,
        "consumption-for-eg": 12500.5,
        "capacity-mw": 2200
      }
    ]
  },
  "request": {
    "command": "/v2/electricity/electric-power-operational-data/data/",
    "params": {
      "frequency": "monthly",
      "data": ["ash-content", "consumption-for-eg"]
    }
  }
}
```

### 2. Nuclear Outages (Specific)
```
GET /electricity/electric-power-operational-data/nuclearoutages/data/
```

**Descripción**: Datos específicos de interrupciones nucleares.

**Campos Disponibles**:
- `facility_id`: ID de la instalación
- `facility_name`: Nombre de la instalación
- `state`: Estado
- `outage_type`: Tipo de interrupción
  - Refueling
  - Maintenance
  - Unplanned
- `start_date`: Fecha de inicio
- `end_date`: Fecha de fin
- `duration_hours`: Duración en horas
- `capacity_mw`: Capacidad en MW
- `reason`: Razón de la interrupción

## Campos de Datos Comunes

### Energy Source Codes
- `NUC`: Nuclear
- `COL`: Coal
- `NG`: Natural Gas
- `OIL`: Petroleum
- `SUN`: Solar
- `WND`: Wind
- `HYC`: Hydroelectric

### Sector Codes
- `1`: Electric Utility
- `2`: Independent Power Producer
- `4`: Commercial
- `5`: Industrial

### State Codes
Códigos estándar de dos letras de USPS (e.g., 'CA', 'TX', 'NY')

## Rate Limits
- **Requests por hora**: 1,000
- **Requests por día**: 10,000
- **Records por request**: 5,000 (máximo)

## Paginación
Para datasets grandes, usa `offset` y `length`:

```python
# Primera página
offset = 0
length = 5000

# Segunda página
offset = 5000
length = 5000

# etc...
```

## Filtros de Fecha

### Formato
- Monthly: `YYYY-MM` (e.g., '2024-01')
- Annual: `YYYY` (e.g., '2024')

### Ejemplos
```python
# Último año
params = {
    'start': '2023-01',
    'end': '2024-01',
    'frequency': 'monthly'
}

# Año específico
params = {
    'start': '2023',
    'end': '2023',
    'frequency': 'annual'
}
```

## Sorting

### Por fecha descendente (más reciente primero)
```python
params = {
    'sort[0][column]': 'period',
    'sort[0][direction]': 'desc'
}
```

### Por múltiples campos
```python
params = {
    'sort[0][column]': 'state',
    'sort[0][direction]': 'asc',
    'sort[1][column]': 'period',
    'sort[1][direction]': 'desc'
}
```

## Error Handling

### Códigos de Error Comunes
- `400`: Bad Request - Parámetros inválidos
- `401`: Unauthorized - API key inválida o faltante
- `403`: Forbidden - API key válida pero sin permisos
- `404`: Not Found - Endpoint no existe
- `429`: Too Many Requests - Rate limit excedido
- `500`: Internal Server Error - Error del servidor

### Ejemplo de Error Response
```json
{
  "error": {
    "code": 401,
    "message": "Invalid API key",
    "description": "The API key provided is not valid"
  }
}
```

## Best Practices

### 1. Usar Paginación Eficiente
```python
# Malo - intentar cargar todo
params = {'length': 100000}  # Fallará

# Bueno - paginar
for offset in range(0, total_records, 5000):
    params = {'offset': offset, 'length': 5000}
    # fetch...
```

### 2. Manejar Rate Limits
```python
import time
from requests.exceptions import HTTPError

try:
    response = requests.get(url, params=params)
    response.raise_for_status()
except HTTPError as e:
    if e.response.status_code == 429:
        # Esperar antes de reintentar
        time.sleep(60)
        # retry...
```

### 3. Validar Respuestas
```python
data = response.json()

# Verificar estructura
if 'response' not in data:
    raise ValueError("Invalid response structure")

if 'data' not in data['response']:
    raise ValueError("No data in response")

# Verificar datos vacíos
if not data['response']['data']:
    print("No data available")
```

### 4. Usar Timeouts
```python
# Siempre incluir timeout
response = requests.get(url, params=params, timeout=30)
```

## Ejemplos Completos

### Obtener últimas interrupciones nucleares
```python
import requests

API_KEY = "your_key_here"
url = "https://api.eia.gov/v2/electricity/electric-power-operational-data/data/"

params = {
    'api_key': API_KEY,
    'frequency': 'monthly',
    'data[0]': 'consumption-for-eg',
    'facets[fuelTypeId][]': 'NUC',  # Solo nuclear
    'sort[0][column]': 'period',
    'sort[0][direction]': 'desc',
    'length': 100
}

response = requests.get(url, params=params)
data = response.json()

for record in data['response']['data']:
    print(f"{record['period']}: {record['facility_name']}")
```

### Análisis temporal
```python
# Comparar años
params_2023 = {
    'start': '2023-01',
    'end': '2023-12',
    'frequency': 'monthly'
}

params_2024 = {
    'start': '2024-01',
    'end': '2024-12',
    'frequency': 'monthly'
}
```

## Recursos Adicionales

- **Documentación Oficial**: https://www.eia.gov/opendata/
- **Registro de API Key**: https://www.eia.gov/opendata/register.php
- **Data Browser**: https://www.eia.gov/opendata/browser/
- **Support**: https://www.eia.gov/about/contact.php

## Changelog de API

### v2 (Actual)
- Paginación mejorada
- Mejor manejo de errores
- Más endpoints disponibles
- Rate limits más generosos

### v1 (Deprecado)
- Será removido en 2025
- Migrar a v2 lo antes posible
