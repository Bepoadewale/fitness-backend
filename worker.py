"""Background worker: DavDeploy's worker blueprint runs this beside the web app.

It long-polls the job queue named by QUEUE_URL. It handles each job, then
deletes it; a job that keeps failing moves to the dead-letter queue.
"""

import json
import logging
import os
import signal

from services.aws_client import client as aws_client

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("worker")
running = True


def stop(*_args):
    global running
    running = False


def cache():
    """The cache DavDeploy's add-on injects (REDIS_HOST from a parameter), or None."""
    host = os.environ.get("REDIS_HOST")
    if not host:
        return None
    import redis

    return redis.Redis(host=host, port=int(os.environ.get("REDIS_PORT", "6379")),
                       ssl=os.environ.get("REDIS_TLS") == "true", socket_timeout=5)


def handle(job, counter=None):
    """The work itself; this app records the job, and counts it in the cache if there is one."""
    log.info("processed job: %s", job.get("message", "")[:200])
    if counter is not None:
        counter.incr("jobs:processed")


def poll_once(sqs, queue_url, counter=None):
    response = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=20)
    handled = 0
    for message in response.get("Messages", []):
        try:
            handle(json.loads(message["Body"]), counter)
        except Exception:
            log.exception("job failed; it will be retried")
            continue
        sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
        handled += 1
    return handled


def main():
    signal.signal(signal.SIGTERM, stop)
    queue_url = os.environ["QUEUE_URL"]
    sqs = aws_client("sqs")
    counter = cache()
    log.info("worker started%s", " with a cache" if counter is not None else "")
    while running:
        poll_once(sqs, queue_url, counter)
    log.info("worker stopped")


if __name__ == "__main__":
    main()
