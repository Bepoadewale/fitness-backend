"""Background worker: DavDeploy's worker blueprint runs this beside the web app.

It long-polls the job queue named by QUEUE_URL. It handles each job, then
deletes it; a job that keeps failing moves to the dead-letter queue.
"""

import json
import logging
import os
import signal

from services.aws_client import client as aws_client
from services import container_workload_store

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
    """Claim, execute and durably complete a job exactly once."""
    job_id = job.get("job_id")
    if not isinstance(job_id, str):
        raise ValueError("queue message has no durable job identity")
    claim = container_workload_store.claim_job(job_id)
    if claim is None:
        return "duplicate" if container_workload_store.job_status(job_id) == "complete" else "leased"
    payload = claim.get("payload")
    if not isinstance(payload, dict) or not isinstance(payload.get("message"), str):
        raise ValueError("durable job payload is invalid")
    if claim.get("fail_once") and claim.get("attempts") == 1:
        # The visible SQS message will be redelivered after this worker task exits.
        # Its durable lease expires first, so the replacement must reclaim the job.
        container_workload_store.abandon_first_attempt(job_id, claim["lease_token"])
        os.kill(os.getpid(), signal.SIGKILL)
        raise RuntimeError("worker termination test hook did not terminate the process")
    result = {"message": payload["message"], "processed": True}
    if not container_workload_store.complete_job(job_id, claim["lease_token"], result):
        raise RuntimeError("the worker no longer owns the job lease")
    log.info("completed job %s", job_id)
    if counter is not None:
        counter.incr("jobs:processed")
    return "processed"


def poll_once(sqs, queue_url, counter=None):
    response = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=20,
                                  VisibilityTimeout=60)
    handled = 0
    for message in response.get("Messages", []):
        try:
            outcome = handle(json.loads(message["Body"]), counter)
        except Exception:
            log.exception("job failed; it will be retried")
            continue
        if outcome == "leased":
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
