from airflow.providers.telegram.hooks.telegram import TelegramHook

def send_telegram_failure_message(context):
    hook = TelegramHook(token='7785892130:AAG4UuQypEK6Ppty5MUbe5X-OGiDI3dAetI', 
                        chat_id='-4643615583')
    dag = context['task_instance_key_str']
    run_id = context['run_id']
    
    message = f'Исполнение DAG {dag} с id={run_id} прошло НЕ успешно!' # определение текста сообщения
    hook.send_message({
        'chat_id': '-4643615583',
        'text': message
    })

def send_telegram_success_message(context):
    hook = TelegramHook(token='7785892130:AAG4UuQypEK6Ppty5MUbe5X-OGiDI3dAetI', 
                        chat_id='-4643615583')
    dag = context['task_instance_key_str']
    run_id = context['run_id']
    
    message = f'Исполнение DAG {dag} с id={run_id} прошло успешно!' # определение текста сообщения
    hook.send_message({
        'chat_id': '-4643615583',
        'text': message
    })