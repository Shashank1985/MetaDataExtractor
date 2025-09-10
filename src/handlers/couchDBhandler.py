import json
from application_sdk.handlers.base import BaseHandler
from application_sdk.observability.logger_adaptor import get_logger

logger = get_logger(__name__)

class CouchDBHandler(BaseHandler):
    """
    Handles the validation and transformation of raw CouchDB metadata.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

    def validate_metadata(self, raw_metadata: dict):
        """
        Performs preflight checks and validates the raw metadata extracted from CouchDB.
        
        Args:
            raw_metadata (dict): The raw metadata fetched by the activities.
        
        Returns:
            dict: The validated raw metadata.
        
        Raises:
            ValueError: If any critical validation checks fail.
        """
        logger.info("Starting metadata validation...")

        #ensure core data structures are present.
        if "databases" not in raw_metadata or not isinstance(raw_metadata["databases"], dict):
            raise ValueError("Raw metadata must contain a 'databases' dictionary.")

        for db_name, db_data in raw_metadata["databases"].items():
            if not db_data or "info" not in db_data or "documents" not in db_data:
                logger.error(f"Missing essential data for database: {db_name}")
                raise ValueError(f"Essential data is missing for database '{db_name}'.")

            # Validate that a sufficient number of documents were sampled for schema inference
            document_count = len(db_data["documents"])
            if document_count < 10 and db_data["info"].get("doc_count", 0) > 100:
                logger.warning(
                    f"Only {document_count} documents were sampled for '{db_name}'. "
                    "This may result in an incomplete schema inference."
                )

        logger.info("Metadata validation successful.")
        return raw_metadata

    def transform_to_atlan_entities(self, validated_metadata: dict):
        """
        Converts the validated CouchDB metadata into Atlan-compatible entities.
        
        Args:
            validated_metadata (dict): The validated raw metadata.
        
        Returns:
            list: A list of Atlan entity objects (dictionaries in this example).
        """
        atlan_entities = []
        logger.info("Starting metadata transformation...")

        if validated_metadata.get("cluster_info"):
            cluster_entity = self._create_cluster_entity(validated_metadata["cluster_info"])
            atlan_entities.append(cluster_entity)

        for db_name, db_data in validated_metadata["databases"].items():
            atlan_db_entity = self._create_database_entity(db_name, db_data["info"])
            atlan_entities.append(atlan_db_entity)

            document_entities = self._transform_document_schema(
                db_name,
                db_data["documents"]
            )
            atlan_entities.extend(document_entities)

            view_entities = self._transform_views(
                db_name,
                db_data.get("design_documents", []),
                db_data.get("view_index_info", {})
            )
            atlan_entities.extend(view_entities)

        logger.info("Metadata transformation complete.")
        return atlan_entities

    def _create_cluster_entity(self, cluster_info: dict):
        """
        Transforms CouchDB cluster info into an Atlan entity. Placeholder
        """
        return {
            "entity_type": "Cluster",
            "metadata": cluster_info,
        }
    
    def _create_database_entity(self, db_name: str, db_info: dict):
        """
        Transforms CouchDB database info into an Atlan Database entity. Placeholder
        """
        return {
            "entity_type": "Database",
            "name": db_name,
            "metadata": db_info,
        }

    def _transform_document_schema(self, db_name: str, documents: list):
        """
        Infers schema from sampled documents and creates Atlan Table and Column entities.
        
        This is a key part of handling schemaless data. Placeholder
        """
        field_counts = {}
        for doc in documents:
            for field, value in doc.items():
                if field not in field_counts:
                    field_counts[field] = {"count": 0, "types": set()}
                field_counts[field]["count"] += 1
                field_counts[field]["types"].add(type(value).__name__)

        entities = []
        # Create a single "table" representing the document type for simplicity
        table_name = f"{db_name}_documents"
        entities.append({
            "entity_type": "Table",
            "name": table_name,
            "qualified_name": f"{db_name}/{table_name}",
            "description": "Represents the document structure inferred from a sample of documents.",
        })

        # Create a column for each unique field found
        for field, stats in field_counts.items():
            column_name = field
            data_type = ", ".join(sorted(list(stats["types"])))
            
            entities.append({
                "entity_type": "Column",
                "name": column_name,
                "data_type": data_type,
                "qualified_name": f"{db_name}/{table_name}/{column_name}",
                "description": f"Field type(s): {data_type}. Found in {stats['count']} documents.",
                "quality_metrics": {
                    "field_frequency": stats["count"],
                    "data_type_consistency": "Inconsistent" if len(stats["types"]) > 1 else "Consistent"
                }
            })
            
        return entities

    def _transform_views(self, db_name: str, design_docs: list, view_info: dict):
        """
        Transforms views and their metadata into Atlan entities. Placeholder
        """
        entities = []
        for ddoc in design_docs:
            ddoc_id = ddoc.get("_id")
            for view_name, view_data in ddoc.get("views", {}).items():
                view_entity = {
                    "entity_type": "View",
                    "name": view_name,
                    "qualified_name": f"{db_name}/{ddoc_id}/{view_name}",
                    "map_function": view_data.get("map"),
                    "reduce_function": view_data.get("reduce"),
                    "view_index_info": view_info.get(ddoc_id, {})
                }
                entities.append(view_entity)
        return entities