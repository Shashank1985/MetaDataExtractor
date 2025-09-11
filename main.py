import asyncio
import os

from application_sdk.application.metadata_extraction.sql import (
    BaseSQLMetadataExtractionApplication,
)
from application_sdk.common.error_codes import ApiError
from application_sdk.observability.logger_adaptor import get_logger
from application_sdk.observability.decorators.observability_decorator import observability
from application_sdk.observability.metrics_adaptor import get_metrics
from application_sdk.observability.traces_adaptor import get_traces

# Import all of our custom components
from src.clients.couchDBclient import CouchDBClient
from src.activities.couchDBextractor import CouchDBMetadataExtractionActivities
from src.handlers.couchDBhandler import CouchDBHandler
from src.workflows.couchDBworkflow import CouchDBMetadataExtractionWorkflow


APPLICATION_NAME = "couchdb-source-sense"
logger = get_logger(__name__)
metrics = get_metrics()
traces = get_traces()


# Define a custom application class for CouchDB
class CouchDBMetadataExtractionApplication(BaseSQLMetadataExtractionApplication):
    """
    A specific application class that wraps the CouchDB components.
    """

    def __init__(self, **kwargs):
        super().__init__(
            name=APPLICATION_NAME,
            client_class=CouchDBClient,
            workflow_class=CouchDBMetadataExtractionWorkflow,
            activities_class=CouchDBMetadataExtractionActivities,
            handler_class=CouchDBHandler,
            **kwargs
        )


@observability(logger=logger, metrics=metrics, traces=traces)
async def main():
    """Sets up and runs the CouchDB metadata extraction application."""
    try:
        # Initialize the application
        application = CouchDBMetadataExtractionApplication()

        # Set up the workflow and activities
        await application.setup_workflow(
            workflow_and_activities_classes=[
                (CouchDBMetadataExtractionWorkflow, CouchDBMetadataExtractionActivities)
            ],
        )

        # Start the Temporal worker
        await application.start_worker()

        # Setup and start the application server
        await application.setup_server(
            workflow_class=CouchDBMetadataExtractionWorkflow,
        )

        await application.start_server()

    except ApiError:
        logger.error(f"{ApiError.SERVER_START_ERROR}", exc_info=True)
        raise


if __name__ == "__main__":
    asyncio.run(main())