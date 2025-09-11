import asyncio
from typing import Any, Callable, Coroutine, Dict, List
from application_sdk.workflows.metadata_extraction import MetadataExtractionWorkflow
from application_sdk.observability.logger_adaptor import get_logger
from temporalio import workflow
from temporalio.common import RetryPolicy
from src.activities.couchDBextractor import CouchDBMetadataExtractionActivities

logger = get_logger(__name__)


@workflow.defn
class CouchDBMetadataExtractionWorkflow(MetadataExtractionWorkflow):
    """
    Workflow that orchestrates metadata extraction from a CouchDB instance.
    """

    activities_cls = CouchDBMetadataExtractionActivities
    
    def get_fetch_functions(
        self,
    ) -> List[
        Callable[
            [CouchDBMetadataExtractionActivities, Dict[str, Any]],
            Coroutine[Any, Any, Any],
        ]
    ]:
        """Get the list of functions for fetching CouchDB metadata."""
        return [
            self.activities_cls.fetch_database_list,
            self.activities_cls.fetch_cluster_info,
        ]

    @workflow.run
    async def run(self, workflow_config: dict):
        """
        Runs the CouchDB metadata extraction workflow.
        
        This workflow defines the sequence of activities to:
        1. Fetch a list of databases.
        2. Fetch detailed metadata for each database.
        3. Validate and transform the raw metadata using the handler.
        4. Return the transformed entities.
        """
        start_time = workflow.time()
        workflow_id = workflow_config["workflow_id"]
        workflow_success = False

        try:
            logger.info("Starting CouchDB metadata extraction workflow.")
            await super().run(workflow_config)
            
            # StateStore approach - retrieve workflow configuration from state store
            workflow_args: Dict[str, Any] = await workflow.execute_activity_method(
                self.activities_cls.get_workflow_args,
                workflow_config,
                retry_policy=RetryPolicy(maximum_attempts=3, backoff_coefficient=2),
                start_to_close_timeout=self.default_start_to_close_timeout,
                heartbeat_timeout=self.default_heartbeat_timeout,
            )

            # Get the list of all databases first
            db_list = await workflow.execute_activity_method(
                self.activities_cls.fetch_database_list,
                workflow_args,
                start_to_close_timeout=self.default_start_to_close_timeout,
            )
            
            if not db_list:
                logger.warning("No databases found. Workflow stopping.")
                return {"status": "success", "message": "No databases found."}

            # Fetch detailed metadata for each database and the cluster concurrently
            tasks = []
            tasks.append(
                workflow.execute_activity_method(
                    self.activities_cls.fetch_cluster_info,
                    workflow_args,
                )
            )
            
            for db_name in db_list:
                tasks.append(
                    workflow.execute_activity_method(
                        self.activities_cls.fetch_database_info,
                        db_name,
                        workflow_args,
                    )
                )
                tasks.append(
                    workflow.execute_activity_method(
                        self.activities_cls.fetch_documents_and_attachments,
                        db_name,
                        workflow_args,
                    )
                )
                tasks.append(
                    workflow.execute_activity_method(
                        self.activities_cls.fetch_views_and_view_info,
                        db_name,
                        workflow_args,
                    )
                )
            
            # Wait for all extraction activities to complete
            results = await asyncio.gather(*tasks)
            
            all_raw_metadata = {
                "databases": {},
                "cluster_info": results.pop(0), # The first result is cluster info
            }
            
            current_db_index = 0
            for db_name in db_list:
                db_info = results[current_db_index]
                docs = results[current_db_index + 1]
                views = results[current_db_index + 2]
                
                all_raw_metadata["databases"][db_name] = {
                    "info": db_info,
                    "documents": docs,
                    "views": views,
                }
                current_db_index += 3

            # Validate and Transform the raw metadata using the Handler
            transformed_entities = await workflow.execute_activity_method(
                self.activities_cls.transform_to_atlan_entities,
                all_raw_metadata,
                workflow_args,
            )
            
            logger.info(f"Generated {len(transformed_entities)} Atlan entities. Ready for upload.")
            workflow_success = True
            
        except Exception as e:
            logger.error(f"Workflow failed for {workflow_id}: {str(e)}")
            workflow_success = False
            raise
        finally:
            execution_time = workflow.time() - start_time
            # Record workflow execution time metric
            metrics = workflow.get_metrics()
            metrics.record_metric(
                name="workflow_execution_time_seconds",
                value=execution_time,
                metric_type="GAUGE",
                labels={
                    "workflow_id": workflow_id,
                    "workflow_type": "couchdb_metadata_extraction",
                    "status": "success" if workflow_success else "error",
                },
                description="Total execution time of CouchDB metadata extraction workflow in seconds",
                unit="s",
            )