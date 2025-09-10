import json
from pyatlan.model.assets import (
    AtlanConnection,
    AtlanDatabase,
    AtlanTable,
    AtlanColumn,
    AtlanProcess,
    AtlanCustomAttribute,
)
from pyatlan.model.core import AtlanTag, AtlanImage
from pyatlan.model.enums import AtlanType
from application_sdk.handlers.base import BaseHandler
from application_sdk.observability.logger_adaptor import get_logger

logger = get_logger(__name__)

class CouchDBHandler(BaseHandler):
    """
    Handles the validation and transformation of raw CouchDB metadata using pyatlan.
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

        if "databases" not in raw_metadata or not isinstance(raw_metadata["databases"], dict):
            raise ValueError("Raw metadata must contain a 'databases' dictionary.")

        for db_name, db_data in raw_metadata["databases"].items():
            if not db_data or "info" not in db_data or "documents" not in db_data:
                logger.error(f"Missing essential data for database: {db_name}")
                raise ValueError(f"Essential data is missing for database '{db_name}'.")

            document_count = len(db_data["documents"])
            if document_count < 10 and db_data["info"].get("doc_count", 0) > 100:
                logger.warning(
                    f"Only {document_count} documents were sampled for '{db_name}'. "
                    "This may result in an incomplete schema inference."
                )

        logger.info("Metadata validation successful.")
        return raw_metadata

    def transform_to_atlan_entities(self, validated_metadata: dict, connection_qualified_name: str, connection_name: str):
        """
        Converts the validated CouchDB metadata into pyatlan-compatible entities.
        
        Args:
            validated_metadata (dict): The validated raw metadata.
            connection_qualified_name (str): The qualified name of the Atlan connection.
            connection_name (str): The name of the Atlan connection.

        Returns:
            list: A list of pyatlan entity objects.
        """
        atlan_entities = []
        logger.info("Starting metadata transformation to pyatlan entities...")
        
        connection_ref = AtlanConnection.ref_by_qualified_name(connection_qualified_name)

        # Iterate through each database to transform its metadata
        for db_name, db_data in validated_metadata["databases"].items():
            # Create Atlan Database entity
            atlan_db_entity = self._create_database_entity(
                db_name, db_data["info"], connection_qualified_name, connection_name
            )
            atlan_entities.append(atlan_db_entity)

            # Transform document schema into tables and columns
            document_entities = self._transform_document_schema(
                db_name,
                db_data["documents"],
                atlan_db_entity.qualified_name
            )
            atlan_entities.extend(document_entities)

            # Transform views and design documents (modeling as AtlanProcess)
            view_entities = self._transform_views(
                db_name,
                db_data.get("design_documents", []),
                db_data.get("view_index_info", {}),
                atlan_db_entity.qualified_name
            )
            atlan_entities.extend(view_entities)

        logger.info("Metadata transformation complete.")
        return atlan_entities

    def _create_database_entity(self, db_name: str, db_info: dict, connection_qualified_name: str, connection_name: str):
        """
        Transforms CouchDB database info into a pyatlan AtlanDatabase entity.
        """
        qualified_name = f"{connection_qualified_name}/{db_name}"
        
        return AtlanDatabase.create_for_asset(
            name=db_name,
            connection_qualified_name=connection_qualified_name,
            connection_name=connection_name,
            qualified_name=qualified_name,
            atlan_tags=[AtlanTag(typeName="CouchDB")], # Custom tag to identify the source
            database_update_sequence=db_info.get("update_seq"),
            database_instance_start_time=db_info.get("instance_start_time"),
            database_disk_size=db_info.get("disk_size"),
            description=f"CouchDB database with {db_info.get('doc_count', 0)} documents.",
            
        )

    def _transform_document_schema(self, db_name: str, documents: list, database_qualified_name: str):
        """
        Infers schema from sampled documents and creates Atlan Table and Column entities.
        """
        field_counts = {}
        for doc in documents:
            for field, value in doc.items():
                if field not in field_counts:
                    field_counts[field] = {"count": 0, "types": set()}
                field_counts[field]["count"] += 1
                field_counts[field]["types"].add(type(value).__name__)

        entities = []
        table_name = "inferred_document_schema"
        table_qualified_name = f"{database_qualified_name}/{table_name}"

        # Create the AtlanTable entity
        atlan_table = AtlanTable.create_for_asset(
            name=table_name,
            qualified_name=table_qualified_name,
            database_qualified_name=database_qualified_name,
            database_name=db_name,
            attributes=AtlanTable.Attributes(
                atlan_tags=[AtlanTag(typeName="CouchDB_Collection")],
                description=f"Inferred schema from a sample of {len(documents)} documents.",
            )
        )
        entities.append(atlan_table)

        # Create a column for each unique field found
        for field, stats in field_counts.items():
            column_name = field
            data_type = ", ".join(sorted(list(stats["types"])))
            column_qualified_name = f"{atlan_table.qualified_name}/{column_name}"
            
            atlan_column = AtlanColumn.create_for_asset(
                name=column_name,
                qualified_name=column_qualified_name,
                type_name=data_type,
                parent_qualified_name=atlan_table.qualified_name,
                parent_name=atlan_table.name,
                description=f"Field type(s): {data_type}. Found in {stats['count']} documents.",
                # Example of adding a custom attribute for quality metrics
                custom_attributes={
                    "fieldFrequency": stats["count"],
                    "dataTypeConsistency": "Inconsistent" if len(stats["types"]) > 1 else "Consistent"
                }
            )
            entities.append(atlan_column)
            
        return entities

    def _transform_views(self, db_name: str, design_docs: list, view_info: dict, database_qualified_name: str):
        """
        Transforms views and their metadata into Atlan entities, modeling them as Processes.
        """
        entities = []
        for ddoc in design_docs:
            ddoc_id = ddoc.get("_id")
            for view_name, view_data in ddoc.get("views", {}).items():
                process_name = f"{db_name}/{ddoc_id}/{view_name}"
                qualified_name = f"{database_qualified_name}/{ddoc_id}/{view_name}"
                
                view_entity = AtlanProcess.create_for_asset(
                    name=process_name,
                    qualified_name=qualified_name,
                    # Add descriptive attributes
                    description=f"CouchDB view for design document '{ddoc_id}'.",
                    source_code_language="javascript",
                    source_code=json.dumps(view_data),
                    atlan_tags=[AtlanTag(typeName="CouchDB_View")]
                )
                entities.append(view_entity)
        return entities