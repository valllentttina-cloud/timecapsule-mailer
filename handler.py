import json
import os
import ssl
import time

import pg8000.dbapi


def handler(event, context):
    failures = []
    for record in event["Records"]:
        try:
            deliver(json.loads(record["body"]))
        except Exception as error:
            print(f'mail retry {record["messageId"]}: {type(error).__name__}')
            failures.append({"itemIdentifier": record["messageId"]})
    return {"batchItemFailures": failures}


def deliver(event):
    payload = event.get("responsePayload", event)
    event_type = payload["eventType"]
    if event_type == "capsule.sealed":
        capsule_ids = [payload["capsuleId"]]
        prefix, suffix = 'Capsule "', '" was sealed for you.'
    elif event_type == "capsule.opened":
        capsule_ids = payload["capsuleIds"]
        prefix, suffix = 'Your capsule "', '" is now open.'
    else:
        raise ValueError("Unsupported event type")

    if not capsule_ids:
        return

    tls = ssl.create_default_context(cafile=os.path.join(os.path.dirname(__file__), "rds-ca.pem"))
    connection = pg8000.dbapi.connect(
        host=os.environ["DB_HOST"],
        database=os.environ["DB_NAME"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        ssl_context=tls,
        timeout=5,
    )
    try:
        cursor = connection.cursor()
        for capsule_id in capsule_ids:
            time.sleep(float(os.getenv("MAIL_DELAY_SECONDS", "3")))
            key = f"{event_type}:{capsule_id}"
            cursor.execute(
                """INSERT INTO notifications (capsule_id, user_id, recipient, message, event_key)
                   SELECT c.id, c.user_id, COALESCE(c.recipient_email, u.email),
                          %s || c.title || %s, %s
                     FROM capsules c JOIN users u ON u.id = c.user_id
                    WHERE c.id = %s
                   ON CONFLICT (event_key) DO NOTHING""",
                (prefix, suffix, key, capsule_id),
            )
            print(f"{key}: inserted={cursor.rowcount}")
        connection.commit()
    finally:
        connection.close()
