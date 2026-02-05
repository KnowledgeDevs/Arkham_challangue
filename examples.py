"""
Ejemplos de uso del EIA Nuclear Pipeline
Casos de uso comunes para extracción y análisis de datos
"""

from eia_nuclear_pipeline import EIANuclearPipeline
import logging
import os
from pathlib import Path

# Configurar logging detallado
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def ejemplo_1_extraccion_basica():
    """
    Ejemplo 1: Extracción básica de datos
    """
    print("\n" + "="*60)
    print("EJEMPLO 1: Extracción Básica")
    print("="*60)
    
    pipeline = EIANuclearPipeline()
    
    # Extraer datos mensuales (últimos 10,000 registros)
    df = pipeline.fetch_nuclear_outages(
        frequency='monthly',
        max_rows=10000
    )
    
    if not df.empty:
        print(f"✅ Extraídos {len(df)} registros")
        print(f"   Columnas: {', '.join(df.columns.tolist())}")
        print(f"\n   Primeras 5 filas:")
        print(df.head())
    else:
        print("❌ No se obtuvieron datos")


def ejemplo_2_con_filtros_fecha():
    """
    Ejemplo 2: Extracción con filtros de fecha
    """
    print("\n" + "="*60)
    print("EJEMPLO 2: Extracción con Filtros de Fecha")
    print("="*60)
    
    pipeline = EIANuclearPipeline()
    
    # Datos del último año
    df = pipeline.fetch_nuclear_outages(
        frequency='monthly',
        start_date='2023-01',
        end_date='2024-01',
        max_rows=5000
    )
    
    if not df.empty:
        print(f"✅ Extraídos {len(df)} registros del período 2023-01 a 2024-01")
        
        # Análisis básico
        analysis = pipeline.analyze_outages(df)
        print(f"\n   Rango de fechas: {analysis['date_range']}")
        print(f"   Uso de memoria: {analysis['memory_usage_mb']:.2f} MB")


def ejemplo_3_guardar_parquet():
    """
    Ejemplo 3: Guardar datos en formato Parquet
    """
    print("\n" + "="*60)
    print("EJEMPLO 3: Guardar en Formato Parquet")
    print("="*60)
    
    pipeline = EIANuclearPipeline(output_dir='./output_data')
    
    df = pipeline.fetch_nuclear_outages(max_rows=1000)
    
    if not df.empty:
        # Guardar con nombre personalizado
        output_path = pipeline.save_to_parquet(
            df,
            filename='nuclear_outages_sample.parquet'
        )
        print(f"✅ Datos guardados en: {output_path}")
        
        # Verificar tamaño del archivo
        file_size_mb = output_path.stat().st_size / 1024 / 1024
        print(f"   Tamaño del archivo: {file_size_mb:.2f} MB")


def ejemplo_4_analisis_datos():
    """
    Ejemplo 4: Análisis detallado de datos
    """
    print("\n" + "="*60)
    print("EJEMPLO 4: Análisis Detallado de Datos")
    print("="*60)
    
    pipeline = EIANuclearPipeline()
    
    df = pipeline.fetch_nuclear_outages(max_rows=2000)
    
    if not df.empty:
        # Realizar análisis
        analysis = pipeline.analyze_outages(df)
        
        print(f"📊 Total de registros: {analysis['total_records']}")
        print(f"📅 Rango de fechas: {analysis['date_range']['start']} a {analysis['date_range']['end']}")
        print(f"💾 Uso de memoria: {analysis['memory_usage_mb']:.2f} MB")
        print(f"📋 Columnas disponibles: {len(analysis['columns'])}")
        
        print("\n   Valores nulos por columna:")
        for col, null_count in analysis['null_counts'].items():
            if null_count > 0:
                print(f"      - {col}: {null_count}")
        
        if 'numeric_summary' in analysis:
            print("\n   Estadísticas de columnas numéricas:")
            for col, stats in list(analysis['numeric_summary'].items())[:3]:
                print(f"      - {col}:")
                print(f"        Media: {stats.get('mean', 'N/A')}")
                print(f"        Min: {stats.get('min', 'N/A')}")
                print(f"        Max: {stats.get('max', 'N/A')}")


def ejemplo_5_query_filtrado():
    """
    Ejemplo 5: Filtrado y consulta de datos
    """
    print("\n" + "="*60)
    print("EJEMPLO 5: Filtrado y Consulta de Datos")
    print("="*60)
    
    pipeline = EIANuclearPipeline()
    
    df = pipeline.fetch_nuclear_outages(max_rows=3000)
    
    if not df.empty and 'period' in df.columns:
        # Obtener el período más reciente
        latest_period = df['period'].max()
        
        # Filtrar datos del período más reciente
        filtered_df = pipeline.query_data(
            df,
            filters={'period': latest_period}
        )
        
        print(f"✅ Datos del período {latest_period}:")
        print(f"   Total de registros: {len(filtered_df)}")
        print(f"\n   Muestra de datos:")
        print(filtered_df.head(3))
        
        # Selección de columnas específicas
        if len(df.columns) > 3:
            selected_cols = df.columns[:3].tolist()
            subset = pipeline.query_data(
                df,
                columns=selected_cols
            )
            print(f"\n   Subset con columnas {selected_cols}:")
            print(f"   Shape: {subset.shape}")


def ejemplo_6_particionado():
    """
    Ejemplo 6: Guardar con particionamiento
    """
    print("\n" + "="*60)
    print("EJEMPLO 6: Guardar con Particionamiento")
    print("="*60)
    
    pipeline = EIANuclearPipeline(output_dir='./partitioned_data')
    
    df = pipeline.fetch_nuclear_outages(max_rows=2000)
    
    if not df.empty and 'period' in df.columns:
        # Agregar columnas de particionamiento
        df['year'] = df['period'].str[:4]
        df['month'] = df['period'].str[5:7]
        
        # Guardar particionado
        output_path = pipeline.save_to_parquet(
            df,
            filename='nuclear_outages_partitioned',
            partition_cols=['year', 'month']
        )
        
        print(f"✅ Dataset particionado creado en: {output_path}")
        
        # Listar estructura de particiones
        if output_path.exists():
            partitions = list(output_path.glob('year=*'))
            print(f"   Particiones creadas: {len(partitions)}")
            for partition in partitions[:3]:
                print(f"      - {partition.name}")


def ejemplo_7_carga_y_recarga():
    """
    Ejemplo 7: Guardar y recargar datos
    """
    print("\n" + "="*60)
    print("EJEMPLO 7: Guardar y Recargar Datos")
    print("="*60)
    
    pipeline = EIANuclearPipeline(output_dir='./temp_data')
    
    # Extraer y guardar
    df_original = pipeline.fetch_nuclear_outages(max_rows=1000)
    
    if not df_original.empty:
        output_path = pipeline.save_to_parquet(
            df_original,
            filename='temp_outages.parquet'
        )
        
        print(f"✅ Datos guardados: {len(df_original)} filas")
        
        # Recargar
        df_loaded = pipeline.load_from_parquet(output_path)
        
        print(f"✅ Datos recargados: {len(df_loaded)} filas")
        
        # Verificar integridad
        if df_original.shape == df_loaded.shape:
            print("✅ Integridad verificada: shapes coinciden")
        else:
            print("❌ Advertencia: shapes no coinciden")


def ejemplo_8_procesamiento_batch():
    """
    Ejemplo 8: Procesamiento en lotes (batch processing)
    """
    print("\n" + "="*60)
    print("EJEMPLO 8: Procesamiento en Lotes")
    print("="*60)
    
    pipeline = EIANuclearPipeline(output_dir='./batch_data')
    
    num_batches = 3
    rows_per_batch = 3000
    
    print(f"Procesando {num_batches} lotes de {rows_per_batch} filas cada uno...")
    
    for batch_num in range(num_batches):
        print(f"\n   Procesando lote {batch_num + 1}/{num_batches}...")
        
        df = pipeline.fetch_nuclear_outages(max_rows=rows_per_batch)
        
        if not df.empty:
            filename = f'nuclear_outages_batch_{batch_num:02d}.parquet'
            output_path = pipeline.save_to_parquet(df, filename=filename)
            
            print(f"   ✅ Lote {batch_num + 1} guardado: {len(df)} filas")
            print(f"      Ubicación: {output_path}")
        else:
            print(f"   ⚠️ Lote {batch_num + 1} sin datos")
            break
    
    print(f"\n✅ Procesamiento batch completado")


def ejemplo_9_manejo_errores():
    """
    Ejemplo 9: Manejo de errores y validaciones
    """
    print("\n" + "="*60)
    print("EJEMPLO 9: Manejo de Errores")
    print("="*60)
    
    # Caso 1: API key inválida
    print("\nCaso 1: Sin API key")
    try:
        # Temporalmente remover API key
        old_key = os.environ.get('EIA_API_KEY')
        if old_key:
            del os.environ['EIA_API_KEY']
        
        pipeline = EIANuclearPipeline()
    except ValueError as e:
        print(f"   ✅ Error capturado correctamente: {e}")
    finally:
        # Restaurar API key
        if old_key:
            os.environ['EIA_API_KEY'] = old_key
    
    # Caso 2: DataFrame vacío
    print("\nCaso 2: Intentar guardar DataFrame vacío")
    import pandas as pd
    try:
        pipeline = EIANuclearPipeline()
        empty_df = pd.DataFrame()
        pipeline.save_to_parquet(empty_df)
    except ValueError as e:
        print(f"   ✅ Error capturado correctamente: {e}")
    
    # Caso 3: Análisis de datos vacíos
    print("\nCaso 3: Análisis de DataFrame vacío")
    result = pipeline.analyze_outages(empty_df)
    print(f"   ✅ Resultado: {result}")


def main():
    """
    Ejecutar todos los ejemplos
    """
    print("\n" + "🚀"*30)
    print("EIA NUCLEAR PIPELINE - EJEMPLOS DE USO")
    print("🚀"*30)
    
    ejemplos = [
        ("Extracción Básica", ejemplo_1_extraccion_basica),
        ("Filtros de Fecha", ejemplo_2_con_filtros_fecha),
        ("Guardar Parquet", ejemplo_3_guardar_parquet),
        ("Análisis Detallado", ejemplo_4_analisis_datos),
        ("Query y Filtrado", ejemplo_5_query_filtrado),
        ("Particionamiento", ejemplo_6_particionado),
        ("Carga y Recarga", ejemplo_7_carga_y_recarga),
        ("Procesamiento Batch", ejemplo_8_procesamiento_batch),
        ("Manejo de Errores", ejemplo_9_manejo_errores),
    ]
    
    print("\nEjemplos disponibles:")
    for i, (nombre, _) in enumerate(ejemplos, 1):
        print(f"  {i}. {nombre}")
    
    print("\n" + "-"*60)
    print("Ejecutando todos los ejemplos...\n")
    
    for nombre, ejemplo_fn in ejemplos:
        try:
            ejemplo_fn()
        except Exception as e:
            logger.error(f"Error en ejemplo '{nombre}': {e}")
            continue
    
    print("\n" + "="*60)
    print("✅ TODOS LOS EJEMPLOS COMPLETADOS")
    print("="*60)
    print("\nRevisa los directorios de salida:")
    print("  - ./output_data/")
    print("  - ./partitioned_data/")
    print("  - ./batch_data/")
    print("  - ./temp_data/")


if __name__ == "__main__":
    # Verificar que existe API key
    if not os.getenv('EIA_API_KEY'):
        print("⚠️  ADVERTENCIA: No se encontró EIA_API_KEY")
        print("   Configura tu API key antes de ejecutar:")
        print("   export EIA_API_KEY='tu_api_key_aqui'")
        print("\n   O crea un archivo .env con:")
        print("   EIA_API_KEY=tu_api_key_aqui")
    else:
        main()
