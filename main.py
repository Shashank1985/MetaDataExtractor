import asyncio
import os
from typing import Any, Dict

from application_sdk.clients.utils import get_workflow_client
from application_sdk.worker import Worker
from application_sdk.observability.logger_adaptor import get_logger

# Import all of our custom components
from src.clients.couchDBclient import CouchDBClient
from src.activities.couchDBextractor import CouchDBMetadataExtractionActivities
from src.handlers.couchDBhandler import CouchDBHandler
from src.workflows.couchDBworkflow import CouchDBMetadataExtractionWorkflow

APPLICATION_NAME = "couchdb-source-sense"
logger = get_logger(__name__)

async def run_couchdb_application(daemon: bool = False) -> Dict[str, Any]:
    """Sets up and runs the CouchDB metadata extraction workflow."""
    logger.info(f"Starting CouchDB application: {APPLICATION_NAME}")

    workflow_client = get_workflow_client(application_name=APPLICATION_NAME)
    await workflow_client.load()

    activities = CouchDBMetadataExtractionActivities(
        client_class=CouchDBClient,
    )
    handler = CouchDBHandler()

    # 3. Set up the Temporal worker, registering our custom workflow and activities
    worker = Worker(
        workflow_client=workflow_client,
        workflow_classes=[CouchDBMetadataExtractionWorkflow],
        workflow_activities=CouchDBMetadataExtractionWorkflow.get_activities(activities, handler),
    )

    # 4. Configure workflow arguments (credentials are loaded from environment variables)
    workflow_args = {
        "credentials": {
            "host": os.getenv("COUCHDB_HOST", "localhost"),
            "port": os.getenv("COUCHDB_PORT", "5984"),
            "username": os.getenv("COUCHDB_USER", "user"),
            "password": os.getenv("COUCHDB_PASSWORD", "12345"),
        },
        "connection": {
            "connection_name": "test-couchdb-connection",
            "connection_qualified_name": f"default/couchdb/{APPLICATION_NAME}",
        },
        "metadata": {
        },
        "tenant_id": os.getenv("ATLAN_TENANT_ID", "default"),
    }
    
    # 5. Start the workflow execution
    logger.info("Starting workflow...")
    workflow_response = await workflow_client.start_workflow(
        workflow_args, CouchDBMetadataExtractionWorkflow
    )
    logger.info(f"Workflow started: {workflow_response}")
    
    # 6. Start the Temporal worker to process tasks
    await worker.start(daemon=daemon)

    return workflow_response

# Run the application
if __name__ == "__main__":
    asyncio.run(run_couchdb_application(daemon=False))