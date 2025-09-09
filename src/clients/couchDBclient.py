import couchdb
from application_sdk.clients.base import BaseClient
from application_sdk.observability.logger_adaptor import get_logger

logger = get_logger(__name__)

class CouchDBClient(BaseClient):
    """
    A custom client for establishing connections to a CouchDB instance.
    """
    
    # This dictionary defines the required connection parameters for CouchDB
    CREDENTIAL_CONFIG = {
        "required": ["host", "port", "username", "password"],
    }
    
    def __init__(self, credentials: dict):
        """
        Initializes the CouchDB client with provided credentials.
        """
        super().__init__(credentials)
        self.host = credentials.get("host")
        self.port = credentials.get("port")
        self.username = credentials.get("username")
        self.password = credentials.get("password")

    def get_connection(self):
        """
        Establishes a connection to the CouchDB instance.
        
        Returns:
            A couchdb.Server object representing the connection.
        
        Raises:
            ConnectionError: If the client fails to connect to the CouchDB server.
        """
        try:
            couch_url = f"http://{self.username}:{self.password}@{self.host}:{self.port}"
            server = couchdb.Server(couch_url)
            list(server)
            
            logger.info("Successfully connected to CouchDB server.", host=self.host, port=self.port)
            return server
            
        except Exception as e:
            logger.error("Failed to connect to CouchDB server.", host=self.host, port=self.port, error=str(e))
            raise ConnectionError(f"Failed to connect to CouchDB at {self.host}:{self.port}") from e

