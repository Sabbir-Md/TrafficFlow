
# TrafficFlow Storage Infrastructure

## 1. Overview

TrafficFlow uses Hadoop Distributed File System (HDFS) as its distributed storage layer.

The storage infrastructure provides persistent storage for processed data products and enables integration between local Python applications and HDFS through the WebHDFS REST API.

The deployment uses Docker Compose with Apache Hadoop 3.5.0.

### Architecture

The storage infrastructure consists of:

- **NameNode:** Manages HDFS filesystem metadata and namespace.
- **DataNode:** Stores actual HDFS data blocks.
- **HDFS Permissions Service:** Initializes persistent volume ownership for Hadoop.
- **HDFS Client:** Provides Python-based access to HDFS through WebHDFS.
- **Storage Manager:** Provides a higher-level interface for local and HDFS file operations.
- **Metadata Manager:** Generates and loads metadata catalogs for registered data products.

The deployment uses one NameNode and one DataNode, with a replication factor of one. This is a development and academic project configuration, not a production high-availability deployment.

## 2. Technology Stack

| Component | Technology |
|---|---|
| Distributed filesystem | Apache HDFS |
| Hadoop version | 3.5.0 |
| Container runtime | Docker |
| Container orchestration | Docker Compose |
| Python integration | WebHDFS REST API |
| HTTP client | Requests |
| Metadata extraction | PyArrow |
| Metadata format | JSON |

## 3. Project Structure

```text
TrafficFlow/
├── compose.yaml
├── configs/
│   └── hadoop/
│       ├── core-site.xml
│       └── hdfs-site.xml
├── src/
│   └── storage/
│       ├── __init__.py
│       ├── hdfs_client.py
│       ├── storage_manager.py
│       └── metadata_manager.py
├── tests/
│   └── storage/
│       ├── test_hdfs_client.py
│       ├── test_storage_manager.py
│       └── test_metadata_manager.py
└── docs/
    └── storage/
        └── README.md
```

## 4. Docker Deployment

### Prerequisites

- Docker Desktop
- Docker Compose
- Python 3.12 or compatible project environment

### Start HDFS

From the project root:

```powershell
docker compose up -d
```

Check container status:

```powershell
docker compose ps
```

Expected services:

- trafficflow-namenode
- trafficflow-datanode
- trafficflow-hdfs-permissions

Check NameNode logs:

```powershell
docker compose logs namenode
```

Check DataNode logs:

```powershell
docker compose logs datanode
```

### Stop HDFS

```powershell
docker compose down
```

The named Docker volumes preserve HDFS data across container restarts and normal Compose shutdowns.

**Important:** Do not use `docker compose down -v` unless intentionally deleting all HDFS persistent data.

## 5. HDFS Configuration

Configuration files are stored in `configs/hadoop/`.

### core-site.xml

The default HDFS filesystem is:

```text
hdfs://namenode:9000
```

This hostname is used by containers inside the Docker network.

The configuration also defines Hadoop's temporary runtime directory.

### hdfs-site.xml

Important configuration properties:

| Property | Value | Purpose |
|---|---|---|
| dfs.replication | 1 | Single DataNode replication |
| dfs.webhdfs.enabled | true | Enables WebHDFS |
| dfs.namenode.http-address | 0.0.0.0:9870 | NameNode web interface |
| dfs.datanode.hostname | datanode | DataNode hostname |
| dfs.datanode.http.address | 0.0.0.0:9864 | DataNode HTTP endpoint |

### Persistent Storage

Docker named volumes:

- `trafficflow_namenode_data`
- `trafficflow_datanode_data`

These volumes store NameNode metadata and DataNode blocks respectively.

## 6. Network Endpoints

| Service | Endpoint | Purpose |
|---|---|---|
| NameNode RPC | localhost:9000 | HDFS client communication |
| NameNode Web UI | http://localhost:9870 | HDFS monitoring |
| DataNode HTTP | localhost:9864 | DataNode HTTP access |

The internal Docker network uses the service hostnames `namenode` and `datanode`.

## 7. Python Storage Components

### 7.1 HDFSClient

File: `src/storage/hdfs_client.py`

The HDFS client provides Python access to HDFS through WebHDFS.

Supported operations include:

- Create HDFS directories.
- Upload local files.
- Download HDFS files.
- List directory contents.
- Check file and directory existence.
- Delete HDFS files and directories.
- Manage HTTP sessions and client resources.

The client also handles WebHDFS redirects between the NameNode and DataNode.

### 7.2 StorageManager

File: `src/storage/storage_manager.py`

The storage manager provides a higher-level interface for storage operations.

Responsibilities include:

- Managing local processed-data storage.
- Uploading files to HDFS.
- Downloading files from HDFS.
- Creating HDFS directories.
- Listing HDFS contents.
- Checking file existence.
- Deleting HDFS resources.
- Managing HDFS client lifecycle.

### 7.3 MetadataManager

File: `src/storage/metadata_manager.py`

The metadata manager generates a JSON metadata catalog for enabled registered data products.

Recorded metadata includes:

- Product name and version.
- Storage layer and file format.
- Local and optional HDFS paths.
- File size.
- Row and column counts.
- SHA-256 checksum.
- Actual Parquet column names, types, and nullability.
- Metadata generation timestamp.
- Product availability status.

Generated catalog:

```text
data/processed/reports/product_metadata_catalog.json
```

The metadata catalog describes product files; it is not an external metadata database or catalog service.

## 8. Data Product Metadata

The metadata manager currently processes three enabled products:

| Product | Records |
|---|---:|
| traffic_hourly_v1 | 40,575 |
| traffic_features_v1 | 48,187 |
| road_image_manifest_v1 | 7,481 |

Each product receives a SHA-256 checksum to support file integrity verification.

Generate the catalog:

```powershell
python -m src.storage.metadata_manager
```

Load the catalog programmatically:

```python
from src.storage.metadata_manager import load_metadata_catalog

catalog = load_metadata_catalog()

print(catalog["overall_status"])
print(catalog["products"].keys())
```

## 9. HDFS Verification

Check HDFS cluster status:

```powershell
docker exec trafficflow-namenode hdfs dfsadmin -report
```

List the HDFS root directory:

```powershell
docker exec trafficflow-namenode hdfs dfs -ls /
```

Create a test directory:

```powershell
docker exec trafficflow-namenode hdfs dfs -mkdir -p /trafficflow/test
```

Upload a test file:

```powershell
docker exec trafficflow-namenode hdfs dfs -put /etc/hostname /trafficflow/test/
```

Verify the uploaded file:

```powershell
docker exec trafficflow-namenode hdfs dfs -ls /trafficflow/test
```

Read the uploaded file:

```powershell
docker exec trafficflow-namenode hdfs dfs -cat /trafficflow/test/hostname
```

Remove the test directory when finished:

```powershell
docker exec trafficflow-namenode hdfs dfs -rm -r /trafficflow/test
```

## 10. Automated Testing

Storage tests are located in:

```text
tests/storage/
```

Run all storage tests:

```powershell
python -m pytest tests/storage -v
```

Run the complete project test suite:

```powershell
python -m pytest tests -v
```

The storage test suite covers:

- WebHDFS client operations.
- HTTP response and error handling.
- Storage manager operations.
- Metadata extraction.
- SHA-256 checksum generation.
- Metadata catalog generation and loading.
- Invalid files and missing products.

## 11. Current Implementation Status

| Feature | Status |
|---|---|
| Docker-based HDFS deployment | Implemented |
| NameNode and DataNode | Implemented |
| Persistent HDFS volumes | Implemented |
| WebHDFS connectivity | Tested |
| Python HDFS client | Implemented |
| Local/HDFS storage manager | Implemented |
| Parquet upload/download integrity test | Passed |
| Product metadata manager | Implemented |
| JSON metadata catalog | Generated |
| Automated storage tests | Passed |

**Latest project-wide test result:** 90 passed.

## 12. Limitations and Future Improvements

The current deployment is designed for development and academic demonstration.

Potential improvements include:

- Multiple DataNodes and increased replication.
- NameNode high availability.
- Production authentication and authorization.
- HDFS capacity monitoring.
- Integration with Spark for distributed processing.
- Automated publishing of processed data products to HDFS.
- Centralized metadata catalog services.

The next development phase will integrate distributed processing using Apache Spark and PySpark.
