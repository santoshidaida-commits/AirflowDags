from lib2to3.fixes.fix_input import context
from airflow.models import Variable
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators import SimpleHttpOperator
from datetime import datetime, timedelta, date
from airflow.operators.sensors import S3KeySensor
from airflow.contrib.hooks import SSHHook
from airflow.contrib.operators.ssh_operator import SSHOperator
from airflow.operators.email_operator import EmailOperator
from airflow.operators.bash_operator import BashOperator
from airflow.operators.dagrun_operator import TriggerDagRunOperator
from airflow.operators.python_operator import ShortCircuitOperator
from airflow.utils.trigger_rule import TriggerRule
import os, json, time, boto3, requests
from airflow.exceptions import AirflowException
from airflow.utils.state import State
import pendulum                --> time to eastern
from datetime import datetime, timedelta, date
from airflow.utils.email import send_email
import logging
import requests
from airflow.operators.email_operator import EmailOperator
from airflow.models import TaskInstance
from airflow.models.dagbag import DagBag
from airflow.models.dagrun import DagRun
from airflow.sensors.s3_key_sensor import S3KeySensor
# def success_callback(context, *args):
#    dag_id = context['dag'].dag_id
#    task_id = context['task_instance'].task_id
#    print(context)
#    subject = "MDP Modern Data Platform Alert: Success DAG: {0} Task: {1}".format(dag_id,task_id)
#    html_content =  f"""<html>
#                    <body>
#                    <b>mdp_dpnz_NetezzaMigration_franchise_extract_static succeeded !</b><br/>
#                    <b>----------------------------------------------------------------</b><br/>
#                    <b>DAG Name</b>         :   {context['dag'].dag_id}<br/>
#                    <b>Task Name</b>        :   {context['task_instance'].task_id}<br/>
#                    <b>Execution Time</b>   :   {context['execution_date']}<br/>
#                    <b>All tasks completed succesfully!</b><br/>
#                    <b>----------------------------------------------------------------</b><br/>
#                    </body>
#                    </html>"""
#    print('Sending success Mail')
#    send_email(default_args['email'], subject, html_content)
#    print('success Mail Sent')


def failure_callback(context, *args):
    bigpanda_endpoint = "https://api.bigpanda.io/data/v2/alerts"
    print("prod")
    dagerror=context.get("exception")
    dagerror_str=str(dagerror)
    error_time_format = str(datetime.now())
    paystring={"app_key": "05a1386418a2e5af4b813c175b690715",
               "hostname": "mi-airflow-node3-dp-prod.aws-use1.cloud.marriott.com",
               "alarmcode": "MDPNZMIG001",
               "alarmDescription":"MDP DAG FAILURE --- MDPNZMIG001 "+context['dag'].dag_id+":"+context['task_instance'].task_id+"",
               "status": "warning",
               "primary_property": "alarmDescription",
               "alertKey": "MDPNZMIG001|mi-airflow-node3-dp-prod|"""+context['dag'].dag_id+":"+context['task_instance'].task_id+"("+error_time_format+")",
               "secondary_property": "alertKey",
               "incident_identifier": "MDPNZMIG001|mi-airflow-node3-dp-prod|"""+context['dag'].dag_id+":"+context['task_instance'].task_id+"("+error_time_format+")","env": "prod",
	       "env": "prod",
               "managed": "SERVER",
               "bp_cmdb_ci": "MDP Modern Data Platform",
                           "dagname": "mdp_dpnz_ctac_rates",
               "workflowname": "mdp_dpnz_ctac_rates"}
    print(paystring)
    response = requests.post(url=bigpanda_endpoint,
                             data=json.dumps(paystring),
                             headers={
                                 "Authorization": "Bearer 128ec8b1a821b42d335bc83559d9c40c",
                                 "Content-Type": "application/json"
                             })

################################################################################
# ******************************** Variables  **********************************#
################################################################################

nifi_process_group = '143e5519-f696-3735-9dc7-3e95dd973d67'
token_conn_id = 'https-nifi-svc-dpnz-cdp'
nifi_conn_id = 'https-nifi-svc-conn-cdp'
nifiEndpoint="https://nifi-data-node02-us-east-1b-cdp-prod.aws-use1.cloud.marriott.com:8443/"


email_list = ["mary.joseph@marriott-sp.com",  "rakesh.parameswaran@marriott-sp.com", "shrikumar.sukthankar@marriott.com" ]
src_bucket = 'mi-dp-lake-srcd-useast1-prod'
case_prefix = 'ctac/'
curr_date = int(datetime.now().strftime('%Y%m%d'))
sshHook = SSHHook(ssh_conn_id="svc-dpde-rev9-ssh-key")
sshHook_1 = SSHHook(ssh_conn_id="mrw-airflow-lnxprd1217")
start_time = '{{ ti.xcom_pull("Start_Dag") }}'
--nifi_password = '{{ ti.xcom_pull(task_ids="vlt_password") }}'
latest_run_id = '{{ ti.xcom_pull("Dependency_check") }}'
start_time = '{{ ti.xcom_pull("Start_Dag") }}'
--nifi_password = '{{ ti.xcom_pull(task_ids="vlt_password") }}'
latest_run_id = '{{ ti.xcom_pull("Dependency_check") }}'

src_bucket_key_value = "ctac/ctac_log.txt"
log_bucket_name='mi-dp-cdp-logs-useast1-prod'

file_check_st= '{{ ti.xcom_pull("get_task_instance_details_file_check")[0] }}'   --> dynamic variable
file_check_state= '{{ ti.xcom_pull("get_task_instance_details_file_check")[1] }}'
file_check_sd= '{{ ti.xcom_pull("get_task_instance_details_file_check")[2] }}'
file_check_ed= '{{ ti.xcom_pull("get_task_instance_details_file_check")[3] }}'
file_check_dur= '{{ ti.xcom_pull("get_task_instance_details_file_check")[4] }}'
file_check_st = "'" + file_check_st + "'"
file_check_sd = "'" + file_check_sd + "'"
file_check_ed = "'" + file_check_ed + "'"

start_dag_st= '{{ ti.xcom_pull("get_task_instance_details_start_dag")[0] }}'
start_dag_state= '{{ ti.xcom_pull("get_task_instance_details_start_dag")[1] }}'
start_dag_sd= '{{ ti.xcom_pull("get_task_instance_details_start_dag")[2] }}'
start_dag_ed= '{{ ti.xcom_pull("get_task_instance_details_start_dag")[3] }}'
start_dag_dur= '{{ ti.xcom_pull("get_task_instance_details_start_dag")[4] }}'
start_dag_st = "'" + start_dag_st + "'"
start_dag_sd = "'" + start_dag_sd + "'"
start_dag_ed = "'" + start_dag_ed + "'"

generate_nifi_token_st = '{{ ti.xcom_pull("get_task_instance_details_generate_nifi_token")[0] }}'
generate_nifi_token_state = '{{ ti.xcom_pull("get_task_instance_details_generate_nifi_token")[1] }}'
generate_nifi_token_sd= '{{ ti.xcom_pull("get_task_instance_details_generate_nifi_token")[2] }}'
generate_nifi_token_ed= '{{ ti.xcom_pull("get_task_instance_details_generate_nifi_token")[3] }}'
generate_nifi_token_dur= '{{ ti.xcom_pull("get_task_instance_details_generate_nifi_token")[4] }}'
generate_nifi_token_st = "'" + generate_nifi_token_st + "'"
generate_nifi_token_sd = "'" + generate_nifi_token_sd + "'"
generate_nifi_token_ed = "'" + generate_nifi_token_ed + "'"


check_running_src_count_st = '{{ ti.xcom_pull("get_task_instance_details_check_running_src_count")[0] }}'
check_running_src_count_state = '{{ ti.xcom_pull("get_task_instance_details_check_running_src_count")[1] }}'
check_running_src_count_sd = '{{ ti.xcom_pull("get_task_instance_details_check_running_src_count")[2] }}'
check_running_src_count_ed = '{{ ti.xcom_pull("get_task_instance_details_check_running_src_count")[3] }}'
check_running_src_count_dur = '{{ ti.xcom_pull("get_task_instance_details_check_running_src_count")[4] }}'
check_running_src_count_st = "'" + check_running_src_count_st + "'"
check_running_src_count_sd = "'" + check_running_src_count_sd + "'"
check_running_src_count_ed = "'" + check_running_src_count_ed + "'"


start_nifi_st = '{{ ti.xcom_pull("get_task_instance_details_start_nifi")[0] }}'
start_nifi_state = '{{ ti.xcom_pull("get_task_instance_details_start_nifi")[1] }}'
start_nifi_sd = '{{ ti.xcom_pull("get_task_instance_details_start_nifi")[2] }}'
start_nifi_ed = '{{ ti.xcom_pull("get_task_instance_details_start_nifi")[3] }}'
start_nifi_dur = '{{ ti.xcom_pull("get_task_instance_details_start_nifi")[4] }}'
start_nifi_st = "'" + start_nifi_st + "'"
start_nifi_sd = "'" + start_nifi_sd + "'"
start_nifi_ed = "'" + start_nifi_ed + "'"

check_nifi_st= '{{ ti.xcom_pull("get_task_instance_details_check_nifi")[0] }}'
check_nifi_state= '{{ ti.xcom_pull("get_task_instance_details_check_nifi")[1] }}'
check_nifi_sd= '{{ ti.xcom_pull("get_task_instance_details_check_nifi")[2] }}'
check_nifi_ed= '{{ ti.xcom_pull("get_task_instance_details_check_nifi")[3] }}'
check_nifi_dur= '{{ ti.xcom_pull("get_task_instance_details_check_nifi")[4] }}'
check_nifi_st = "'" + check_nifi_st + "'"
check_nifi_sd = "'" + check_nifi_sd + "'"
check_nifi_ed = "'" + check_nifi_ed + "'"

stop_nifi_st = '{{ ti.xcom_pull("get_task_instance_details_stop_nifi")[0] }}'
stop_nifi_state = '{{ ti.xcom_pull("get_task_instance_details_stop_nifi")[1] }}'
stop_nifi_sd = '{{ ti.xcom_pull("get_task_instance_details_stop_nifi")[2] }}'
stop_nifi_ed = '{{ ti.xcom_pull("get_task_instance_details_stop_nifi")[3] }}'
stop_nifi_dur = '{{ ti.xcom_pull("get_task_instance_details_stop_nifi")[4] }}'
stop_nifi_st = "'" + stop_nifi_st + "'"
stop_nifi_sd = "'" + stop_nifi_sd + "'"
stop_nifi_ed = "'" + stop_nifi_ed + "'"


dependency_check_st= '{{ ti.xcom_pull("get_task_instance_details_dependency_check")[0] }}'
dependency_check_state = '{{ ti.xcom_pull("get_task_instance_details_dependency_check")[1] }}'
dependency_check_sd= '{{ ti.xcom_pull("get_task_instance_details_dependency_check")[2] }}'
dependency_check_ed = '{{ ti.xcom_pull("get_task_instance_details_dependency_check")[3] }}'
dependency_check_dur = '{{ ti.xcom_pull("get_task_instance_details_dependency_check")[4] }}'
dependency_check_st = "'" + dependency_check_st + "'"
dependency_check_sd = "'" + dependency_check_sd + "'"
dependency_check_ed = "'" + dependency_check_ed + "'"

ctac_rates_st= '{{ ti.xcom_pull("get_task_instance_details_ctac_rates")[0] }}'
ctac_rates_state = '{{ ti.xcom_pull("get_task_instance_details_ctac_rates")[1] }}'
ctac_rates_st = "'" + ctac_rates_st + "'"

#change here
ctac_etl_tmc_st= '{{ ti.xcom_pull("get_task_instance_details_ctac_etl_tmc")[0] }}'
ctac_etl_tmc_state = '{{ ti.xcom_pull("get_task_instance_details_ctac_etl_tmc")[1] }}'
ctac_etl_tmc_st = "'" + ctac_etl_tmc_st + "'"

remove_ctac_file_st = '{{ ti.xcom_pull("get_task_instance_details_remove_ctac_file")[0] }}'
remove_ctac_file_state = '{{ ti.xcom_pull("get_task_instance_details_remove_ctac_file")[1] }}'
remove_ctac_file_sd = '{{ ti.xcom_pull("get_task_instance_details_remove_ctac_file")[2] }}'
remove_ctac_file_ed = '{{ ti.xcom_pull("get_task_instance_details_remove_ctac_file")[3] }}'
remove_ctac_file_dur = '{{ ti.xcom_pull("get_task_instance_details_remove_ctac_file")[4] }}'
remove_ctac_file_st = "'" + remove_ctac_file_st + "'"
remove_ctac_file_sd = "'" + remove_ctac_file_sd + "'"
remove_ctac_file_ed = "'" + remove_ctac_file_ed + "'"

email_notify_st = '{{ ti.xcom_pull("get_task_instance_details_email_notify")[0] }}'
email_notify_state = '{{ ti.xcom_pull("get_task_instance_details_email_notify")[1] }}'
email_notify_sd = '{{ ti.xcom_pull("get_task_instance_details_email_notify")[2] }}'
email_notify_ed = '{{ ti.xcom_pull("get_task_instance_details_email_notify")[3] }}'
email_notify_dur = '{{ ti.xcom_pull("get_task_instance_details_email_notify")[4] }}'
email_notify_st = "'" + email_notify_st + "'"
email_notify_sd = "'" + email_notify_sd + "'"
email_notify_ed = "'" + email_notify_ed + "'"

file_check_var = "sh /res_wh/prod/ctac/scripts/trigger_python_script_new.sh " + start_time +" "+ 'file_check_task' +" "+ file_check_st +" "+ file_check_state  +" "+ file_check_sd +" "+ file_check_ed + " " + file_check_dur
start_dag_var = "sh /res_wh/prod/ctac/scripts/trigger_python_script_new.sh " + start_time +" "+ 'Start_dag' +" "+ start_dag_st +" "+ start_dag_state  +" "+ start_dag_sd +" "+ start_dag_ed + " " + start_dag_dur
generate_nifi_token_var = "sh /res_wh/prod/ctac/scripts/trigger_python_script_new.sh " + start_time +" "+ 'generate_nifi_token' +" "+ generate_nifi_token_st +" "+ generate_nifi_token_state +" "+ generate_nifi_token_sd +" "+ generate_nifi_token_ed +" "+ generate_nifi_token_dur
check_src_nifi_running_cnt_var = "sh /res_wh/prod/ctac/scripts/trigger_python_script_new.sh " + start_time +" "+ 'Check_src_nifi_running_cnt' +" "+ check_running_src_count_st +" "+ check_running_src_count_state +" "+ check_running_src_count_sd +" "+ check_running_src_count_ed +" "+ check_running_src_count_dur
start_nifi_process_var = "sh /res_wh/prod/ctac/scripts/trigger_python_script_new.sh " + start_time +" "+ 'Start_nifi_process' +" "+ start_nifi_st +" "+ start_nifi_state +" "+ start_nifi_sd +" "+ start_nifi_ed +" "+ start_nifi_dur
check_nifi_status_var = "sh /res_wh/prod/ctac/scripts/trigger_python_script_new.sh " + start_time +" "+ 'check_nifi_status' +" "+ check_nifi_st +" "+ check_nifi_state +" "+ check_nifi_sd +" "+ check_nifi_ed +" "+ check_nifi_dur
stop_nifi_process_var = "sh /res_wh/prod/ctac/scripts/trigger_python_script_new.sh " + start_time +" "+ 'stop_nifi_process' +" "+ stop_nifi_st +" "+ stop_nifi_state +" "+ stop_nifi_sd +" "+ stop_nifi_ed +" "+ stop_nifi_dur
dependency_check_var = "sh /res_wh/prod/ctac/scripts/trigger_python_script_new.sh " + start_time +" "+ 'Dependency_check' +" "+ dependency_check_st +" "+ dependency_check_state +" "+ dependency_check_sd +" "+ dependency_check_ed +" "+ dependency_check_dur
remove_ctac_file_var = "sh /res_wh/prod/ctac/scripts/trigger_python_script_new.sh " + start_time +" "+ 'remove_ctac_file' +" "+ remove_ctac_file_st +" "+ remove_ctac_file_state +" "+ remove_ctac_file_sd +" "+ remove_ctac_file_ed +" "+ remove_ctac_file_dur
success_daily_email_notify_var = "sh /res_wh/prod/ctac/scripts/trigger_python_script_new.sh " + start_time  +" "+ 'Success_Daily_Email_Notify' +" "+ email_notify_st +" "+ email_notify_state  +" "+ email_notify_sd +" "+ email_notify_ed  +" "+ email_notify_dur


ctac_rates_var = "sh /res_wh/prod/ctac/scripts/trigger_python_script_batch_monitoring.sh " + 'ctac_rdwt_tmc_commission_stays_stage_wrapper_load' +" "+ ctac_rates_st +" "+ ctac_rates_state
ctac_etl_tmc_var = "sh /res_wh/prod/ctac/scripts/trigger_python_script_batch_monitoring.sh " + 'ctac_etl_tmc_repl_vs_extract' +" "+ ctac_etl_tmc_st +" "+ ctac_etl_tmc_state

ctac_rdwt_tmc_commission_stays_stage_wrapper_load= "sh /res_wh/prod/ctac/scripts/ctac_rdwt_tmc_commission_stays_stage_wrapper_load.sh " + latest_run_id + " " + start_time
ctac_etl_tmc_repl_vs_extract= "sh /res_wh/prod/ctac/scripts/ctac_etl_tmc_repl_vs_extract.sh " + start_time

file_check_server_var = "sh /pmserv/mdw/prd/scripts/MaestroScripts/TMC/rdws_ctac_fact_commision_stays_file_check.sh "


audit_report_var = "sh -x /res_wh/prod/ctac/scripts/trigger_audit_table_report.sh " + start_time

monitor_var = "sh /res_wh/prod/ctac/scripts/batch_monitoring.sh "

################################################################################
# ********************** Definitions/Functions  **************************#
################################################################################

def final_status(**kwargs):
    time.sleep(180)
    for task_instance in kwargs['dag_run'].get_task_instances():
        if task_instance.current_state() != State.SUCCESS and task_instance.task_id != kwargs['task_instance'].task_id:
            raise AirflowFailException("Failing this DAG run")

def check_task(**context):
    previous_task_ids = list(context['task'].upstream_task_ids)
    previous_task_name = previous_task_ids[0]
    dag_id = context['task'].dag_id
    start_date = context['dag_run'].start_date
    dag_run = context['dag_run']
    dag_state = context['dag_run'].state
    print("previous task id : :",previous_task_name)

    dag_run_tasks = dag_run.get_task_instances()
    task_state = ''

    for task in dag_run_tasks:
        if task.task_id == previous_task_name:
            task_state = task.state
            print("state of previous task : ",task_state)

            if task_state == "success":
                return True
            else:
                return False


def get_task_instance_details(**context):
    previous_task_ids = list(context['task'].upstream_task_ids)
    previous_task_name = previous_task_ids[0]
    dag_id = context['task'].dag_id
    start_date = context['dag_run'].start_date
    dag_run = context['dag_run']
    print("previous task id : :",previous_task_name)
    print("dag id : :",dag_id)
    print("start date : :",start_date)
    dag_run_tasks = dag_run.get_task_instances()
    task_state = ''

    for task in dag_run_tasks:
        if task.task_id == previous_task_name:
            task_state = task.state
            task_start_date  = task.start_date
            task_end_date = task.end_date
            task_duration = task.duration
            print("state of previous task : ",task_state)
            print("task start timestamp : ",task_start_date)
            print("task end timestamp : ",task_end_date)
            print("task duration : ",task_duration)

    return start_date, task_state, task_start_date, task_end_date, task_duration

def generate_start_time(ds, **kwargs):
    run_time_format = datetime.now()
    run_date_time = run_time_format.strftime("%Y%m%d%H%M%S")
    run_time = "'" + run_date_time + "'"
    return (run_time)


## NIFI invoke operation step by step
def check_nifi_status(nifi_token, nifi_process_group):
    response = get_current_status(nifi_token, nifi_process_group)
    RunningCntValue = response["runningCount"]
    print(RunningCntValue)
    if RunningCntValue == 0:
        return (RunningCntValue)
    else:
        raise ValueError('Nifi Process group:CTAC Rate Calculation is still running please verify')


def get_current_status(nifi_token, nifi_process_group):
    endpoint = nifiEndpoint + "nifi-api/process-groups/" + nifi_process_group
    headers = {"Content-Type": "application/json", "Authorization": "Bearer " + nifi_token + ""}
    response = requests.get(endpoint, headers=headers, verify=False).json()
    return response


def getLogStatus(nifi_token, nifi_process_group):
    response = check_Processor_status(nifi_token, nifi_process_group)
    for element in response['processGroupStatus']['aggregateSnapshot']['processorStatusSnapshots']:
        if (element['processorStatusSnapshot']['name'] == 'LogAttribute'):
            if (int(element['processorStatusSnapshot']['bytesIn']) > 0 or int(
                    element['processorStatusSnapshot']['flowFilesIn']) > 0):
                return True
            else:
                return False


def checkStatus(nifi_token, nifi_process_group):
    response = get_current_status(nifi_token, nifi_process_group)
    counter = 2
    seconds = 60
    while (check_queue_count(response) == False):
        time.sleep(counter)
        if (getLogStatus(nifi_token, nifi_process_group) == True):
            print("Waited for " + str(counter + seconds) + " seconds....")
            response = get_current_status(nifi_token, nifi_process_group)
            raise ValueError('Error in: ' + response['bulletins'][len(response['bulletins']) - 1]['bulletin'][
                'sourceName'] + ' Processor\r\nError Message: \r\n' +
                             response['bulletins'][len(response['bulletins']) - 1]['bulletin']['message'])
        response = get_current_status(nifi_token, nifi_process_group)
        counter = counter + seconds
    if (getLogStatus(nifi_token, nifi_process_group) == True):
        print("Waited for " + str(counter + seconds) + " seconds....")
        response = get_current_status(nifi_token, nifi_process_group)
        raise ValueError('Error in: ' + response['bulletins'][len(response['bulletins']) - 1]['bulletin'][
            'sourceName'] + ' Processor\r\nError Message: \r\n' +
                         response['bulletins'][len(response['bulletins']) - 1]['bulletin']['message'])
    print("Waited for " + str(counter + seconds) + " seconds....")
    return "Successfull"


def check_Processor_status(nifi_token, nifi_process_group):
    endpoint = nifiEndpoint + "nifi-api/flow/process-groups/" + nifi_process_group + '/status'
    headers = {"Content-Type": "application/json", "Authorization": "Bearer " + nifi_token + ""}
    processor_response = requests.get(endpoint, headers=headers, verify=False).json()
    return processor_response


def check_queue_count(response):
    queuedCount = int(response["status"]["aggregateSnapshot"]["queuedCount"])
    if queuedCount == 0:
        return True
    else:
        return False


def vault_password():
    headers = {'X-Vault-Namespace': str(namespace)}
    data = '{ "role_id":' + '"' + str(role_id) + '"' + ', "secret_id": ' + '"' + str(secret_id) + '"' + ' }'
    response = requests.post(str(generate_cred_vault_url), headers=headers, data=data, verify=False)
    data = response.json()
    vault_token = data['auth']['client_token']
    headers_pwd = {
        'X-Vault-Namespace': str(namespace),
        'X-Vault-Request': 'true',
        'X-Vault-Token': vault_token,
    }
    pwd_response = requests.get(str(fetch_cred_vault_url), headers=headers_pwd, verify=False)
    pwd_data = pwd_response.json()
    vlt_password = pwd_data['data']['data']['svc-dpsd-ing-nifi']
    return vlt_password


def depdency_check_for_case():
    folder_list = ['src_tmc_biata_piata_1m_comp', 'src_tmc_biata_piata_1p_comp', 
        'src_tmc_biata_piata_3m_comp', 'src_tmc_biata_piata_3p_comp', 
        'src_tmc_biata_piata_fym_comp', 'src_tmc_biata_piata_fyp_comp', 
        'src_tmc_biata_piata_ytm_comp', 'src_tmc_biata_piata_ytp_comp', 
        'src_tmc_biata_piatas', 'src_tmc_biata_rel', 'src_tmc_commission_stays', 
        'src_tmc_gi_comps', 'src_tmc_gi_mini_hotel_master', 'src_tmc_prop_profile', 
        'src_tmc_rdwt_commission_stays', 'src_tmc_vs_biata_rel', 'src_tmc_vs_iata_master']

    curr_date = int(datetime.now().strftime('%Y%m%d'))
    s3 = boto3.resource('s3')
    my_bucket = s3.Bucket('mi-dp-lake-srcd-useast1-prod')
    run_id_list = []
    for objs in my_bucket.objects.filter(Prefix = 'ctac/'):
        file_data = objs.key
        filename_list = file_data.split('/')
        print("early filename_list " ,filename_list)
        if filename_list[1] in folder_list:
            print("filename_list " ,filename_list)
            new_prefix = 'ctac/' + filename_list[1] + '/'
            # print(new_prefix)

            objects = list(my_bucket.objects.filter(Prefix=new_prefix))
            objects.sort(key=lambda o: o.last_modified)

            # print("******")
            # print(objects)
            # print(objects[-1].key)
            # print("******")
            file_data_val = objects[-1].key

            run_id_value = file_data_val.split('/')[2].split('=')[1]
            if run_id_value not in run_id_list:
                run_id_list.append(run_id_value)

            print(run_id_list)

            if len(run_id_list) > 1:
                print("run_id values > 1")
                raise Exception("Latest run id does not match for every folder")
    
                # batch_id = None
                # return batch_id

    if run_id_list:
        latest_run_id = run_id_list[0]
        run_id_date = int(latest_run_id[0:8])
        print(run_id_date, curr_date)
        print(type(run_id_date), type(curr_date))
        if curr_date == run_id_date:
            batch_id = latest_run_id
            print("batch_id if curr date and run id date are same - ", batch_id)
            return batch_id
        else:
            raise Exception("Batch id not matching with current date")

def remove_ctac_file(**kwargs):
    print("trigger file bucket name: ", log_bucket_name)
    print("trigger file object key: ", src_bucket_key_value)
    s3 = boto3.client('s3')
    try:
        response  = s3.delete_object(Bucket=log_bucket_name, Key=src_bucket_key_value)
    except ClientError as e:
        error_code = e.response["Error"]["Code"]
        print("Error while deleting trigger file: ", e)
        raise AirflowException("Failed to delete trigger file, this task will be marked as failed")

# default_args
default_args = {
    'owner': 'svc-dpnz-airflow',
    'depends_on_past': False,
    'start_date': datetime(2021, 7, 27),
    'retries': 0,
    'retry_delay': timedelta(minutes=0),
    'email_on_failure': False,
    'email_on_retry': False,
    # 'on_failure_callback': failure_callback,
    'email': email_list
}

# Create a DAG
dag = DAG('mdp_dpnz_ctac_rates', default_args=default_args,
          access_control={'dpet_airflow_role': {'can_dag_read'}}, catchup=False, schedule_interval='0 11 * * 7')


file_check = SSHOperator(
    task_id='file_check_task',
    ssh_hook=sshHook_1,
    command=file_check_server_var,
    trigger_rule="all_done",
    do_xcom_push=True,
    retries=0,
    dag=dag)



t0 = SSHOperator(
    task_id='pre_post_check',
    ssh_hook=sshHook,
    command=monitor_var,
    trigger_rule="all_done",
    xcom_push=True,
    retries=0,
    email_on_retry=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)

check_task = ShortCircuitOperator(
    task_id='check_pre_post_dep_task',
    provide_context=True,
    trigger_rule="all_done",
    python_callable=check_task,
    email_on_failure=True,
    email=email_list,
    dag=dag
)



## Start DAG
t1 = PythonOperator(
    task_id='Start_Dag',
    provide_context=True,
    python_callable=generate_start_time,
    xcom_push=True,
    email_on_failure=True,
    email=email_list,
    dag=dag)

## NIFi Execution steps
t2 = SimpleHttpOperator(
    task_id='generate_nifi_token', ---nifi token stored in xcom 
    method='POST',
    headers={"Content-Type": "application/x-www-form-urlencoded; charset=UTF-8", "Accept-Encoding": "gzip, deflate, br",
             "Accept": "*/*"},
    data='username=svc-dpnz-nifi&password={{ var.value.nifi_prod_svc_nz_passwd}}',
    http_conn_id=token_conn_id,
    endpoint='nifi-api/access/token',
    trigger_rule="all_success",
    xcom_push=True,
    # on_failure_callback=failure_callback,
    dag=dag)

nifi_token = '{{ ti.xcom_pull("generate_nifi_token") }}'
## NiFI check Existing upload status
t3 = PythonOperator(
    task_id='Check_src_nifi_running_cnt',
    provide_context=False,
    op_kwargs={'nifi_token': nifi_token, 'nifi_process_group': nifi_process_group},
    python_callable=check_nifi_status,  --checking if Nifi is running or not
    trigger_rule="all_success",
    xcom_push=True,
    # on_failure_callback=failure_callback,
    dag=dag)

## NiFI initiating new upload files
t4 = SimpleHttpOperator(
    task_id='Start_nifi_process',
    method='PUT',
    headers={"Content-Type": "application/json", "Authorization": "Bearer " + nifi_token + ""},
    http_conn_id=nifi_conn_id,
    data='{"id":"' + nifi_process_group + '","state":"RUNNING"}',
    endpoint='nifi-api/flow/process-groups/' + nifi_process_group,
    do_xcom_push=True,
    trigger_rule="all_success",
    sla=timedelta(minutes=5),
    # on_failure_callback=failure_callback,
    dag=dag)

## NiFI check post upload status


t5 = S3KeySensor(
    task_id='check_nifi_status',
    bucket_key=src_bucket_key_value,
    wildcard_match=False,
    bucket_name=log_bucket_name,  --poke in s3 log buckets to see the log file generated
    timeout=180000,
    poke_interval=300,
    trigger_rule="all_success",
    email_on_failure=True,
    email=["mary.joseph@marriott-sp.com", "Rakesh.Parameswaran@marriott-sp.com","santoshi.daida@marriott-sp.com"],
    sla=timedelta(minutes=20),
    dag=dag)

## NiFI check post upload status
#t5 = PythonOperator(
#    task_id='check_nifi_status',
#    provide_context=False,
#    op_kwargs={'nifi_token': nifi_token, 'nifi_process_group': nifi_process_group},
#    python_callable=checkStatus,
#    trigger_rule="all_success",
#    do_xcom_push=True,
#    on_failure_callback=failure_callback,
#    dag=dag)

## NiFI initating stop execution
t6 = SimpleHttpOperator(
    task_id='stop_nifi_process',
    method='PUT',
    headers={"Content-Type": "application/json", "Authorization": "Bearer " + nifi_token + ""},
    http_conn_id=nifi_conn_id,
    data='{"id":"' + nifi_process_group + '","state":"STOPPED"}',
    endpoint='nifi-api/flow/process-groups/' + nifi_process_group,
    trigger_rule="all_success",
    xcom_push=True,
    # on_failure_callback=failure_callback,
    dag=dag)

## Extract Run_id from the Nifi Process

t7 = PythonOperator(
    task_id='Dependency_check',
    provide_context=False,
    python_callable=depdency_check_for_case,
    trigger_rule="all_success",
    xcom_push=True,
    # on_failure_callback=failure_callback,
    dag=dag)


t8 = SSHOperator(
    task_id='ctac_rdwt_tmc_commission_stays_stage_wrapper_load',
    ssh_hook=sshHook,
    command=ctac_rdwt_tmc_commission_stays_stage_wrapper_load,
    trigger_rule="all_success",
    do_xcom_push=True,
    retries=0,
    email_on_retry=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)


t9 = SSHOperator(
    task_id='ctac_etl_tmc_repl_vs_extract',
    ssh_hook=sshHook,
    command=ctac_etl_tmc_repl_vs_extract,
    trigger_rule="all_success",
    do_xcom_push=True,
    retries=0,
    email_on_retry=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)

t10 = PythonOperator(
    task_id='remove_ctac_file',
    provide_context=True,
    python_callable=remove_ctac_file,
    do_xcom_push=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)
    
t11 = EmailOperator(
    dag=dag,
    trigger_rule="all_success",
    task_id="Success_Daily_Email_Notify",
    to=email_list,
    subject="CTAC: MDPCTAC001 Rate Refresh- SUCCESS !",
    html_content='<h3>"CTAC Rates Extracts file have been successfully succeeded !" </h3>'
                 f"""<html>
                        <body>
                        <b>mdp_dpnz_ctac_rates Airflow Dag: CTAC Centralized Travel Agency Commission Extract file have been successful- SUCCESS !</b><br/>
                        <b>****************************************************************************************</b><br/>
                        <b>This is an automated message that is system generated.</b> 
                        <b>so please do not reply to this message.</b> 
                        <b>CTAC Centralized Travel Agency Commission Extraction & Insertion successful.</b> 
                        <b>For failed job, Find the attachment for failure description.</b>
                        <b>All tasks completed successfully!</b><br/>
                        <b>****************************************************************************************</b><br/>
                        </body>
                        </html>""")

t12 = SSHOperator(
    task_id='audit_table_report_wrapper',
    ssh_hook=sshHook,
    command=audit_report_var,
    trigger_rule="all_success",
    do_xcom_push=True,
    retries=0,
    email_on_retry=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)



final_status = PythonOperator(
    task_id='final_status',
    provide_context=True,
    python_callable=final_status,
    trigger_rule=TriggerRule.ALL_DONE, # Ensures this task runs even if upstream fails
    dag=dag,
)


t0_1 = SSHOperator(
    task_id='update_util_table_status_start_dag',
    ssh_hook=sshHook,
    command=start_dag_var,
    trigger_rule="all_done",
    xcom_push=True,
    retries=0,
    email_on_retry=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)

t0_2 = SSHOperator(
    task_id='update_util_table_status_generate_nifi_token',
    ssh_hook=sshHook,
    command=generate_nifi_token_var,
    trigger_rule="all_done",
    xcom_push=True,
    retries=0,
    email_on_retry=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)

t0_3 = SSHOperator(
    task_id='update_util_table_status_nifi_running_cnt',
    ssh_hook=sshHook,
    command=check_src_nifi_running_cnt_var,
    trigger_rule="all_done",
    xcom_push=True,
    retries=0,
    email_on_retry=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)

t0_4 = SSHOperator(
    task_id='update_util_table_status_start_nifi',
    ssh_hook=sshHook,
    command=start_nifi_process_var,
    trigger_rule="all_done",
    xcom_push=True,
    retries=0,
    email_on_retry=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)

t0_5 = SSHOperator(
    task_id='update_util_table_status_nifi_status',
    ssh_hook=sshHook,
    command=check_nifi_status_var,
    trigger_rule="all_done",
    xcom_push=True,
    retries=0,
    email_on_retry=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)

t0_6 = SSHOperator(
    task_id='update_util_table_status_stop_nifi',
    ssh_hook=sshHook,
    command=stop_nifi_process_var,
    trigger_rule="all_done",
    xcom_push=True,
    retries=0,
    email_on_retry=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)


t0_7 = SSHOperator(
    task_id='update_util_table_status_dependency_check',
    ssh_hook=sshHook,
    command=dependency_check_var,
    trigger_rule="all_done",
    xcom_push=True,
    retries=0,
    email_on_retry=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)

t0_8 = SSHOperator(
    task_id='update_util_table_status_ctac_rates',
    ssh_hook=sshHook,
    command=ctac_rates_var,
    trigger_rule="all_done",
    xcom_push=True,
    retries=0,
    email_on_retry=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)

t0_9 = SSHOperator(
    task_id='update_util_table_status_ctac_etl_tmc_var',
    ssh_hook=sshHook,
    command=ctac_etl_tmc_var,
    trigger_rule="all_done",
    xcom_push=True,
    retries=0,
    email_on_retry=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)

t0_10 = SSHOperator(
    task_id='update_util_table_status_remove_ctac_file',
    ssh_hook=sshHook,
    command=remove_ctac_file_var,
    trigger_rule="all_done",
    xcom_push=True,
    retries=0,
    email_on_retry=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)

t0_11 = SSHOperator(
    task_id='update_util_table_status_email_notify',
    ssh_hook=sshHook,
    command=success_daily_email_notify_var,
    trigger_rule="all_done",
    xcom_push=True,
    retries=0,
    email_on_retry=False,
    email_on_failure=True,
    # on_failure_callback=failure_callback,
    dag=dag)

t1_1 = PythonOperator(
    task_id='get_task_instance_details_start_dag',
    provide_context=True,
    trigger_rule="all_done",
    python_callable=get_task_instance_details,
    xcom_push=True,
    email_on_failure=True,
    email=email_list,
    dag=dag)

t1_2 = PythonOperator(
    task_id='get_task_instance_details_generate_nifi_token',
    provide_context=True,
    trigger_rule="all_done",
    python_callable=get_task_instance_details,
    xcom_push=True,
    email_on_failure=True,
    email=email_list,
    dag=dag)

t1_3 = PythonOperator(
    task_id='get_task_instance_details_check_running_src_count',
    provide_context=True,
    trigger_rule="all_done",
    python_callable=get_task_instance_details,
    xcom_push=True,
    email_on_failure=True,
    email=email_list,
    dag=dag)

t1_4 = PythonOperator(
    task_id='get_task_instance_details_start_nifi',
    provide_context=True,
    trigger_rule="all_done",
    python_callable=get_task_instance_details,
    xcom_push=True,
    email_on_failure=True,
    email=email_list,
    dag=dag)

t1_5 = PythonOperator(
    task_id='get_task_instance_details_check_nifi',
    provide_context=True,
    trigger_rule="all_done",
    python_callable=get_task_instance_details,
    xcom_push=True,
    email_on_failure=True,
    email=email_list,
    dag=dag)

t1_6 = PythonOperator(
    task_id='get_task_instance_details_stop_nifi',
    provide_context=True,
    trigger_rule="all_done",
    python_callable=get_task_instance_details,
    xcom_push=True,
    email_on_failure=True,
    email=email_list,
    dag=dag)

t1_7 = PythonOperator(
    task_id='get_task_instance_details_dependency_check',
    provide_context=True,
    trigger_rule="all_done",
    python_callable=get_task_instance_details,
    xcom_push=True,
    email_on_failure=True,
    email=email_list,
    dag=dag)

t1_8 = PythonOperator(
    task_id='get_task_instance_details_ctac_rates',
    provide_context=True,
    trigger_rule="all_done",
    python_callable=get_task_instance_details,
    xcom_push=True,
    email_on_failure=True,
    email=email_list,
    dag=dag)

t1_9 = PythonOperator(
    task_id='get_task_instance_details_ctac_etl_tmc',
    provide_context=True,
    trigger_rule="all_done",
    python_callable=get_task_instance_details,
    xcom_push=True,
    email_on_failure=True,
    email=email_list,
    dag=dag)

t1_10 = PythonOperator(
    task_id='get_task_instance_details_remove_ctac_file',
    provide_context=True,
    trigger_rule="all_done",
    python_callable=get_task_instance_details,
    xcom_push=True,
    email_on_failure=True,
    email=email_list,
    dag=dag)

t1_11 = PythonOperator(
    task_id='get_task_instance_details_email_notify',
    provide_context=True,
    trigger_rule="all_done",
    python_callable=get_task_instance_details,
    xcom_push=True,
    email_on_failure=True,
    email=email_list,
    dag=dag)

file_check>>t0
t0>>check_task>>t1
t1>>t1_1>>t0_1
t1>>t2
t2>>t1_2>>t0_2
t2>>t3
t3>>t1_3>>t0_3
t3>>t4
t4>>t1_4>>t0_4
t4>>t5
t5>>t1_5>>t0_5
t5>>t6
t6>>t1_6>>t0_6
t6>>t7
t7>>t1_7>>t0_7
t7>>t8
t8>>t1_8>>t0_8
t8>>t9
t9>>t1_9>>t0_9
t9>>t10
t10>>t1_10>>t0_10
t10>>t11
t11>>t1_11>>t0_11
t11>>t12>>final_status
