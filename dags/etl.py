from airflow.sdk import dag,task
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from pendulum import *
import json
timezone = timezone("Africa/Casablanca")
@dag(
    dag_id="nasa_dag",
    schedule= "@daily",
    start_date=datetime(year=2026,month=7,day=5,tz=timezone),
    end_date=datetime(year=2026,month=7,day=7,tz=timezone),
    catchup=True
)
def dag_nasa_api():
    # Step  1 : Create the tabe if it doent exists in the dataWerhous
    @task.python
    def createtheTabel():
        postgres_hook = PostgresHook(postgres_conn_id="my_postgres_connnection")
        # Sql Query
        create_table = """
             CREATE TABLE IF NOT EXISTS apod_data(
               id SERIAL PRIMARY KEY,
               title VARCHAR(255),
               explanation TEXT,
               url TEXT,
               date DATE,
               media_type VARCHAR(50)
             ); """
        postgres_hook.run(create_table)
        
    # Step 2 : Extract the Nase API Data(APOD) extract pipline
    extract_apod=HttpOperator(
        task_id='extract_apod',
        http_conn_id='nasa_api',  ## Connection ID Defined In Airflow For NASA API
        endpoint='planetary/apod', ## NASA API enpoint for APOD
        method='GET',
        data={"api_key":"{{ conn.nasa_api.extra_dejson.api_key}}"}, ## USe the API Key from the connection
        response_filter=lambda response:response.json(), ## Convert response to json
    )
    # Step 3 : transform the data (pick the information that i need to save)
    @task
    def transform_data(response):
        apod_data={
            'title' : response.get('title',''),
            'explanation' : response.get('explanation'),
            'url' : response.get('url',''),
            'date' : response.get('date',''),
            'media_type' : response.get('media_type','')
        }
        return apod_data
    # Step 4 : Load the data inoto postgres Sql
    @task
    def load_data_to_postgres(apo_data):
        posgtres_hook = PostgresHook(postgres_conn_id="my_postgres_connnection")

        #Insert Sql Query

        insert_query = """
         INSERT INTO apod_data (title,explanation,url,date,media_type)
         VALUES(%s,%s,%s,%s,%s)
         """
        #Execute the query 
        posgtres_hook.run(insert_query,parameters=(
            apo_data['title'],
            apo_data['explanation'],
            apo_data['url'],
            apo_data['date'],
            apo_data['media_type']
        ));
    # Step 5 : Verifie the Data DB Viewer

    # Step 6 : define the dependencies
    create_table = createtheTabel()
    extract_data_from = extract_apod.output
    transform = transform_data(extract_data_from)
    load_the_data = load_data_to_postgres(transform)
    #Step 
    create_table >> extract_data_from >> transform >> load_the_data
dag_nasa_api()