"""Background worker: DavDeploy's worker blueprint runs this beside the web app.

It long-polls the job queue named by QUEUE_URL. It handles each job, then
deletes it; a job that keeps failing moves to the dead-letter queue.
"""

import json
import logging
import os
import signal

import boto3

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("worker")
running = True


def stop(*_args):
    global running
    running = False


def handle(job):
    """The work itself; this app only records the job."""
    log.info("processed job: %s", job.get("message", "")[:200])


def poll_once(sqs, queue_url):
    response = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=20)
    handled = 0
    for message in response.get("Messages", []):
        try:
            handle(json.loads(message["Body"]))
        except Exception:
            log.exception("job failed; it will be retried")
            continue
        sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
        handled += 1
    return handled


def main():
    signal.signal(signal.SIGTERM, stop)
    queue_url = os.environ["QUEUE_URL"]
    sqs = boto3.client("sqs")
    log.info("worker started")
    while running:
        poll_once(sqs, queue_url)
    log.info("worker stopped")


if __name__ == "__main__":
    main()
