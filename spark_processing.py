import os
import sys

# ============================================================
# CONFIGURATION JAVA 11 - OBLIGATOIRE POUR PYSPARK
# ============================================================

# # Forcer Java 11
# os.environ['JAVA_HOME'] = '/usr/lib/jvm/java-11-openjdk-amd64'
# os.environ['PATH'] = f"{os.environ['JAVA_HOME']}/bin:{os.environ.get('PATH', '')}"

# Configuration Hadoop (si besoin)
os.environ['HADOOP_HOME'] = '/tmp/hadoop'
os.environ['HADOOP_CONF_DIR'] = '/tmp/hadoop/conf'

# Créer les répertoires Hadoop nécessaires
os.makedirs('/tmp/hadoop/conf', exist_ok=True)

# ============================================================
# IMPORT PYSPARK
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, desc, stddev, min as spark_min, max as spark_max
import time

def create_spark_session(mode='local[*]', app_name='RatingsCalculation'):
    """Crée une session Spark avec configuration corrigée"""
    
    # Configuration complète pour éviter les erreurs Hadoop
    spark = SparkSession.builder \
        .appName(app_name) \
        .master(mode) \
        .config("spark.driver.memory", "1g") \
        .config("spark.executor.memory", "1g") \
        .config("spark.sql.warehouse.dir", "file:///tmp/spark-warehouse") \
        .config("spark.driver.host", "localhost") \
        .config("spark.hadoop.fs.defaultFS", "file:///") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem") \
        .config("spark.sql.catalogImplementation", "in-memory") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()
    
    # Réduire les logs
    spark.sparkContext.setLogLevel("ERROR")
    
    return spark
def load_and_repartition_data(file_path, num_partitions):
    """
    Charge les données depuis un fichier CSV et les repartitionne
    
    Retourne: (spark_session, dataframe)
    """
    # Créer la session Spark
    spark = create_spark_session()
    
    # Lecture des données
    df = spark.read.csv(file_path, header=True, inferSchema=True)
    df = df.repartition(num_partitions)
    
    return spark, df

def analyze_ratings(df):
    """
    Effectue l'analyse statistique sur le dataframe de ratings
    
    Retourne: dict avec les résultats d'analyse
    """
    # 1. Rating moyen par item
    avg_rating_per_item = df.groupBy('item_id').agg(
        avg('rating').alias('avg_rating')
    )
    
    # 2. Nombre de ratings par item
    count_per_item = df.groupBy('item_id').agg(
        count('rating').alias('count')
    )
    
    # 3. Rating moyen par utilisateur
    avg_rating_per_user = df.groupBy('user_id').agg(
        avg('rating').alias('avg_rating')
    )
    
    # 4. Top items
    top_items = count_per_item.orderBy(desc('count')).limit(10)
    
    # Forcer l'exécution
    num_items = avg_rating_per_item.count()
    num_users = avg_rating_per_user.count()
    top_items_result = top_items.collect()
    
    return {
        'num_items': num_items,
        'num_users': num_users,
        'top_items': top_items_result,
        'avg_rating_per_item': avg_rating_per_item,
        'count_per_item': count_per_item,
        'avg_rating_per_user': avg_rating_per_user
    }

def calculate_ratings_spark(file_path='ratings.csv', num_partitions=8, var_parm=5):
    """
    Calcul des statistiques de ratings avec PySpark (distribué)
    """
    
    
    try:
        # Charger et repartitionner les données
        start_time = time.time()
        spark, df = load_and_repartition_data(file_path, num_partitions)
        end_loading_time = time.time()
        
        sum = 0
        for i in range(var_parm):
            results = analyze_ratings(df)
            end_time = time.time()
            execution_time = end_time - start_time
            sum += execution_time        
        mean_execution_time = sum / var_parm 
        loading_time = end_loading_time - start_time
               
        spark.stop()
        return mean_execution_time, loading_time
        
    except Exception as e:
        print(f"\n✗ ERREUR : {str(e)}")
        import traceback
        traceback.print_exc()
        return None

# Exécuter
execution_time, loading_data_time = calculate_ratings_spark()
print(f"Temps moyen d'exécution sur 5 runs : {execution_time:.2f} secondes")