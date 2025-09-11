import json
from typing import Any, Dict, List, Sequence, Callable
from application_sdk.activities.metadata_extraction.base import BaseMetadataExtractionActivities
from application_sdk.observability.logger_adaptor import get_logger
from src.clients.couchDBclient import CouchDBClient
from src.handlers.couchDBhandler import CouchDBHandler
from temporalio import activity

logger = get_logger(__name__)


class CouchDBMetadataExtractionActivities(BaseMetadataExtractionActivities):
    """
    Activities to extract comprehensive metadata from a CouchDB instance.
    """
    
    client_class = CouchDBClient
    handler_class = CouchDBHandler

    @activity.defn
    async def get_workflow_args(self, workflow_config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Gets workflow arguments, setting up the state for the current workflow execution.
        """
        await self._set_state(workflow_config)
        return workflow_config

    @activity.defn
    async def transform_to_atlan_entities(self, raw_metadata: dict, workflow_args: dict):
        """
        Activity to transform raw CouchDB metadata into Atlan entities.
        """
        workflow_id = activity.info().workflow_id
        await self._set_state(workflow_id)
        handler = self._state[workflow_id].handler
        
        # You'll need to pass the connection details from workflow_args
        connection_qualified_name = workflow_args["connection"]["connection_qualified_name"]
        connection_name = workflow_args["connection"]["connection_name"]
        
        validated_metadata = handler.validate_metadata(raw_metadata)
        transformed_entities = handler.transform_to_atlan_entities(
            validated_metadata=validated_metadata,
            connection_qualified_name=connection_qualified_name,
            connection_name=connection_name
        )
        return transformed_entities
    
    @activity.defn
    async def fetch_database_list(self, workflow_args: dict):
        """
        Fetches a list of all databases from the CouchDB server.
        """
        workflow_id = activity.info().workflow_id
        await self._set_state(workflow_id)
        
        try:
            server = self._state[workflow_id].client.get_connection()
            databases = [db for db in server]
            logger.info("Fetched database list from CouchDB.", databases=databases)
            return databases
        except Exception as e:
            logger.error("Failed to fetch database list.", error=str(e))
            raise

    @activity.defn
    async def fetch_database_info(self, database_name: str, workflow_args: dict):
        """
        Fetches metadata for a single database.
        """
        workflow_id = activity.info().workflow_id
        await self._set_state(workflow_id)

        try:
            server = self._state[workflow_id].client.get_connection()
            db_resource = server.resource.get(f"/{database_name}")
            db_info = db_resource.json()
            logger.info("Fetched database info.", database_name=database_name, info=db_info)
            return db_info
        except Exception as e:
            logger.error(f"Failed to fetch database info for '{database_name}'.", error=str(e))
            raise

    @activity.defn
    async def fetch_documents_and_attachments(self, database_name: str, workflow_args: dict, sample_size: int = 100):
        """
        Fetches a sample of documents and their attachments from a database.
        """
        workflow_id = activity.info().workflow_id
        await self._set_state(workflow_id)

        try:
            server = self._state[workflow_id].client.get_connection()
            db_view_all_docs = server.resource.get(
                f"/{database_name}/_all_docs",
                params={"include_docs": "true", "limit": str(sample_size)}
            )
            documents = [doc_row.get("doc") for doc_row in db_view_all_docs.json().get("rows", []) if doc_row.get("doc")]
            logger.info(
                "Fetched sample of documents and attachments.",
                database_name=database_name,
                document_count=len(documents)
            )
            return documents
        except Exception as e:
            logger.error(f"Failed to fetch documents from '{database_name}'.", error=str(e))
            raise

    @activity.defn
    async def fetch_views_and_view_info(self, database_name: str, workflow_args: dict):
        """
        Fetches metadata for all views in a database.
        """
        workflow_id = activity.info().workflow_id
        await self._set_state(workflow_id)
        
        try:
            server = self._state[workflow_id].client.get_connection()
            
            db_view_design_docs = server.resource.get(f"/{database_name}/_design_docs", params={"include_docs": "true"})
            design_docs = [ddoc_row.get("doc") for ddoc_row in db_view_design_docs.json().get("rows", []) if ddoc_row.get("doc")]

            view_index_info = {}
            for ddoc in design_docs:
                ddoc_name = ddoc.get("_id", "").replace("_design/", "")
                try:
                    info_response = server.resource.get(f"/{database_name}/_design/{ddoc_name}/_info")
                    view_index_info[ddoc_name] = info_response.json()
                except Exception as e:
                    logger.warning(f"Failed to fetch view index info for design doc '{ddoc_name}'.", error=str(e))
            
            logger.info(
                "Fetched view metadata.",
                database_name=database_name,
                design_doc_count=len(design_docs),
                view_info_count=len(view_index_info)
            )
            return {"design_documents": design_docs, "view_index_info": view_index_info}
        except Exception as e:
            logger.error(f"Failed to fetch views from '{database_name}'.", error=str(e))
            raise

    @activity.defn
    async def fetch_cluster_info(self, workflow_args: dict):
        """
        Fetches cluster-level metadata for the CouchDB instance.
        """
        workflow_id = activity.info().workflow_id
        await self._set_state(workflow_id)

        try:
            server = self._state[workflow_id].client.get_connection()
            cluster_info = {
                "membership": server.resource.get("/_membership").json(),
                "cluster_state": server.resource.get("/_cluster/_info").json(),
            }
            logger.info("Fetched cluster information.")
            return cluster_info
        except Exception as e:
            logger.warning("Could not fetch cluster information. This might be a single-node setup.", error=str(e))
            raise