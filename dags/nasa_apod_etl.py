'''
https://api.nasa.gov/planetary/apod?api_key=qBA3ixevperOfIJ2tAdgAiaXnnrZNJqxkn82lNFV


step 1: create a table for storing the data
step 2: Extract API data
step 3: Transform the data
step 4: Load the data into the db table
'''

from airflow import DAG
from airflow.decorators import task
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
#from airflow.utils.dates import days_ago
import json

#define the DAG
with DAG(
  dag_id = "nasa_apod_etl_pipeline",
  #start_date = days_ago(1),
  #schedule_interval = "@daily",
  catchup = False
) as dag:
    
    #Step 1: Create a table for storing the data
    @task
    def create_table():
      #create a connection
      postgres_hook = PostgresHook(postgres_conn_id="postgres_connection") #this is the connection id that we created in the Airflow UI

      #write the query

      create_table_query = """
      CREATE TABLE IF NOT EXISTS nasa_apod (
          id SERIAL PRIMARY KEY,
          title VARCHAR(255), url TEXT
          date DATE,
          media_type VARCHAR(50
      );
      """

      postgres_hook.run(create_table_query)

# Step 2: Extract API data
# https://api.nasa.gov/planetary/apod?api_key=qBA3ixevperOfIJ2tAdgAiaXnnrZNJqxkn82lNFV
    extract_nasa_apod = HttpOperator(
        task_id="extract_nasa_apod",
        http_conn_id="nasa_api",
        endpoint="planetary/apod",
        method="GET",
        data = {"api_key": {{conn.nasa_api.extra_dejson.api_key}}},
        response_filter=lambda response: response.json(),
    )

# Step 3: Transform the data
    @task
    def transform_apod_data(response):
      apod_data = {
        'title': response.get('title', ''),
        'url': response.get('url', ''),
        'date': response.get('date', ''),
        'media_type': response.get('media_type', '')
      }
      return apod_data

# Step 4: Load the data into the db table
    @task
    def load_apod_data(apod_data):
      #create a connection
      postgres_hook = PostgresHook(postgres_conn_id="postgres_connection")
      insert_query = """
      INSERT INTO nasa_apod (title, url, date, media_type)
      VALUES (%s, %s, %s, %s)
      """
      postgres_hook.run(insert_query, parameters=(apod_data['title'], apod_data['url'], apod_data['date'], apod_data['media_type']))


# stepn 5: verify if the data ihas been inserted in the table
  #create a connection
    @task
    def verify_table():
      postgres_hook = PostgresHook(postgres_conn_id="postgres_connection") #this is the connection id that we created in the Airflow UI

        #write the query

      verify_table_query = """
      CREATE TABLE IF NOT EXISTS nasa_apod (
      SELECT * FROM nasa_apod;
      );
      """

      postgres_hook.run(create_table_query)
  #dependencies
    create_table() >> extract_nasa_apod
    api_response = extract_nasa_apod.output
    transformed_data = transform_apod_data(api_response)
    load_data_to_postgres(transformed_data) >> verify_table()