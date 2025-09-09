import json
from application_sdk.activities.metadata_extraction.base import BaseMetadataExtractionActivities
from application_sdk.observability.logger_adaptor import get_logger
from src.clients.couchDBclient import CouchDBClient

logger = get_logger(__name__)

class CouchDBMetadataExtractionActivities(BaseMetadataExtractionActivities):
    """
    Activities to extract comprehensive metadata from a CouchDB instance.
    """

    def __init__(self, client_class=CouchDBClient, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._client = client_class(credentials=self.credentials)

    def fetch_database_list(self):
        """
        Fetches a list of all databases from the CouchDB server.

        Returns:
            list: A list of database names.
        """
        try:
            server = self._client.get_connection()
            databases = [db for db in server]
            logger.info("Fetched database list from CouchDB.", databases=databases)
            return databases
        except Exception as e:
            logger.error("Failed to fetch database list.", error=str(e))
            raise

    def fetch_database_info(self, database_name: str):
        """
        Fetches metadata for a single database.

        Args:
            database_name (str): The name of the database.

        Returns:
            dict: A dictionary of metadata for the specified database.
        """
        try:
            server = self._client.get_connection()
            db_resource = server.resource.get(f"/{database_name}")
            db_info = db_resource.json()
            logger.info("Fetched database info.", database_name=database_name, info=db_info)
            return {"info": db_info}
        except Exception as e:
            logger.error(f"Failed to fetch database info for '{database_name}'.", error=str(e))
            return None

    def fetch_documents_and_attachments(self, database_name: str, sample_size: int = 100):
        """
        Fetches a sample of documents and their attachments from a database.

        Args:
            database_name (str): The name of the database.
            sample_size (int): The number of documents to sample.

        Returns:
            list: A list of dictionaries, where each dict is a document with its metadata.
        """
        try:
            server = self._client.get_connection()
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
            return {"documents": documents}
        except Exception as e:
            logger.error(f"Failed to fetch documents from '{database_name}'.", error=str(e))
            return None

    def fetch_views_and_view_info(self, database_name: str):
        """
        Fetches metadata for all views in a database.

        Args:
            database_name (str): The name of the database.

        Returns:
            dict: A dictionary containing design documents and view index info.
        """
        try:
            server = self._client.get_connection()
            
            # Fetching design documents to get view source code
            db_view_design_docs = server.resource.get(f"/{database_name}/_design_docs", params={"include_docs": "true"})
            design_docs = [ddoc_row.get("doc") for ddoc_row in db_view_design_docs.json().get("rows", []) if ddoc_row.get("doc")]

            # Fetching view index information from _info endpoint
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
            return None

    def fetch_cluster_info(self):
        """
        Fetches cluster-level metadata for the CouchDB instance.

        Returns:
            dict: A dictionary with cluster membership and state.
        """
        try:
            server = self._client.get_connection()
            cluster_info = {
                "membership": server.resource.get("/_membership").json(),
                "cluster_state": server.resource.get("/_cluster/_info").json(),
            }
            logger.info("Fetched cluster information.")
            return {"cluster": cluster_info}
        except Exception as e:
            logger.warning("Could not fetch cluster information. This might be a single-node setup.", error=str(e))
            return {"cluster": {}}