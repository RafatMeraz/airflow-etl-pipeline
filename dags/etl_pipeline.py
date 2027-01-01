from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.http.operators.http import HttpOperator
from airflow.sdk.definitions.decorators import task

with DAG(
    dag_id="etl_pipeline",
    schedule="@daily",
    catchup=False
) as dag:
    # Create table if not exists
    @task
    def create_table():
        postgres_hook = PostgresHook(postgres_conn_id="postgres")
        query = '''
        CREATE TABLE IF NOT EXISTS apod_data(
            id SERIAL PRIMARY KEY,
            title VARCHAR(255),
            explanation TEXT,
            url TEXT,
            date DATE,
            media_type VARCHAR(50)
        '''

        postgres_hook.run(sql=query)

    # Extract data from NASA Api
    extract_apod = HttpOperator(
        task_id="get_nasa_apod_data",
        http_conn_id="nasa_api",
        endpoint="planetary/apod",
        method="GET",
        data={
           "api_key": "{{ conn.nasa_api.extra_dejson.api_key }}"
        },
        response_filter=lambda response:response.json()
    )

    # Transform the data
    @task
    def transform_apod_data(response):
        apod_data = {
            'title': response.get('title', ''),
            'explanation': response.get('explanation', ''),
            'url': response.get('url', ''),
            'date': response.get('date', ''),
            'media_type': response.get('media_type', '')
        }
        return apod_data

    # Save the data to the postgres db
    @task
    def save_to_postgres(apod_data):
        postgres_hook = PostgresHook(postgres_conn_id="postgres")

        insert_query = """
                       INSERT INTO apod_data (title, explanation, url, date, media_type)
                       VALUES (%s, %s, %s, %s, %s); \
                       """

        postgres_hook.run(insert_query, parameters=(
            apod_data['title'],
            apod_data['explanation'],
            apod_data['url'],
            apod_data['date'],
            apod_data['media_type'],
        ))

    create_table() >> extract_apod
    api_response = extract_apod.output
    transformed_data = transform_apod_data(api_response)
    save_to_postgres(transformed_data)