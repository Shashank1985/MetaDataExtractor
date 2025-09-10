from pyatlan.model.assets import AtlanConnection
from application_sdk.workflows.metadata_extraction import MetadataExtractionWorkflow
from application_sdk.observability.logger_adaptor import get_logger
from temporalio import workflow

logger = get_logger(__name__)

class CouchDBMetadataExtractionWorkflow(MetadataExtractionWorkflow):
    """
    Workflow that orchestrates metadata extraction from a CouchDB instance.
    """

    @workflow.run
    async def run(self, workflow_args: dict):
        """
        Runs the CouchDB metadata extraction workflow.
        
        This workflow defines the sequence of activities to:
        1. Fetch a list of databases.
        2. Fetch detailed metadata for each database.
        3. Validate and transform the raw metadata using the handler.
        4. Return the transformed entities.
        """
        logger.info("Starting CouchDB metadata extraction workflow.")
        
        # 1. Fetch a list of all databases from the instance
        db_list = await self.activities.fetch_database_list()
        
        if not db_list:
            logger.warning("No databases found. Workflow stopping.")
            return {"status": "success", "message": "No databases found."}

        # 2. Fetch detailed metadata for each database and the cluster
        # This is a concurrent execution of all metadata fetching activities,
        # which is a best practice for performance and scalability.
        all_raw_metadata = {
            "databases": {},
            "cluster_info": await self.activities.fetch_cluster_info(),
        }
        
        tasks = []
        for db_name in db_list:
            tasks.append(
                self.activities.fetch_database_info(db_name)
            )
            tasks.append(
                self.activities.fetch_documents_and_attachments(db_name)
            )
            tasks.append(
                self.activities.fetch_views_and_view_info(db_name)
            )
        
        # Wait for all extraction activities to complete
        results = await workflow.all(tasks)

        # 3. Aggregate results into the final raw metadata structure
        current_db_index = 0
        for db_name in db_list:
            db_info = results[current_db_index]
            docs = results[current_db_index + 1]
            views = results[current_db_index + 2]
            
            all_raw_metadata["databases"][db_name] = {
                **db_info,
                **docs,
                **views,
            }
            current_db_index += 3

        # 4. Validate and Transform the raw metadata using the Handler
        validated_metadata = self.handler.validate_metadata(all_raw_metadata)
        transformed_entities = self.handler.transform_to_atlan_entities(
            validated_metadata=validated_metadata,
            connection_qualified_name=workflow_args["connection"]["connection_qualified_name"],
            connection_name=workflow_args["connection"]["connection_name"]
        )
        
        logger.info(f"Generated {len(transformed_entities)} Atlan entities. Ready for upload.")
        
        return {"status": "success", "result": transformed_entities}