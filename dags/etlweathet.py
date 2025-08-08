from airflow.models.dag import DAG

from airflow.operators.python import PythonOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
from datetime import datetime, timedelta



import json
from airflow.models import Variable
#default args
default_args = {
    'owner': 'airflow',
    'start_date': datetime.now() - timedelta(days=1)
}

dag = DAG(
    dag_id='news_etl_pipeline',
    default_args=default_args,
    schedule='@daily',
    catchup=False
)



#step 1: Extract

import requests  # Add this at the top of your file

def extract_news(**context):
    api_key = Variable.get("news_api_key")
    url = f"https://newsapi.org/v2/top-headlines?country=us&apiKey={api_key}"
    response = requests.get(url)  # Fixed this line
    if response.status_code == 200:
        articles = response.json().get('articles', [])
        context['ti'].xcom_push(key='raw_articles', value=articles)
    else:
        raise Exception(f"API request failed with status {response.status_code}")

def transform_news(**context):
    raw_articles=context['ti'].xcom_pull(key='raw_articles',task_ids='extract_news')

    transformed = []
    for article in raw_articles:
        transformed.append((
            article.get('title'),
            article.get('source', {}).get('name'),
            article.get('publishedAt'),
            article.get('url')
        ))
    
    context['ti'].xcom_push(key='cleaned_articles', value=transformed)

from airflow.providers.postgres.hooks.postgres import PostgresHook

def load_news(**context):
    transformed_data = context['ti'].xcom_pull(key='cleaned_articles', task_ids='transform_news')

    # Use PostgresHook instead of MySqlHook
    pg_hook = PostgresHook(postgres_conn_id='news_postgres')  # Replace with your Postgres connection ID
    conn = pg_hook.get_conn()
    cursor = conn.cursor()

    # Create table if not exists (Postgres syntax)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS news_articles (
            title TEXT,
            source_name VARCHAR(255),
            published_at TIMESTAMP,
            url TEXT
        );
    """)

    # Insert transformed data
    insert_query = """
        INSERT INTO news_articles (title, source_name, published_at, url)
        VALUES (%s, %s, %s, %s)
    """
    cursor.executemany(insert_query, transformed_data)
    conn.commit()
    cursor.close()
    conn.close()


# Tasks
extract_task = PythonOperator(
    task_id='extract_news',
    python_callable=extract_news,
    dag=dag
)

transform_task = PythonOperator(
    task_id='transform_news',
    python_callable=transform_news,
    dag=dag
)

load_task = PythonOperator(
    task_id='load_news',
    python_callable=load_news,
    dag=dag
)

# DAG execution order
extract_task >> transform_task >> load_task
