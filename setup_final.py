from prefect import flow, task
import time

@task(name="Extract_SIMRS_Data")
def extract(): 
    time.sleep(1); return True

@task(name="Transform_Clinical_Records")
def transform(data): 
    time.sleep(1); return True

@task(name="Load_Data_Warehouse")
def load(data): 
    time.sleep(1); return True

@flow(name="Hospital_ETL_Sync")
def hospital_etl():
    raw = extract()
    clean = transform(raw)
    load(clean)

if __name__ == "__main__":
    # 1. Sukses Run
    hospital_etl.with_options(flow_run_name="BATCH-20261206-001")()
    hospital_etl.with_options(flow_run_name="BATCH-20261206-002")()
    
    # 2. Simulasi Error
    @flow(name="Hospital_ETL_Sync")
    def fail_flow():
        @task(name="Validate_Database_Connection")
        def check(): raise ConnectionError("Timeout connecting to SIMRS_PROD_DB")
        check()
    
    try: 
        fail_flow.with_options(flow_run_name="BATCH-20261207-ERR")()
    except: 
        print("Simulated error captured.")
