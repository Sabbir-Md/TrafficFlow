# TrafficFlow — System Architecture

## 1. Overview

TrafficFlow is a smart city traffic data platform developed as an academic Big Data Technologies and Applications project.

The platform demonstrates how data from multiple sources can be ingested, stored, processed, analysed, and published as reusable data products. It combines batch processing and real-time stream processing with a web-based dashboard for data exploration and visualisation.

The architecture is organised into the following major components:

- **Data Sources:** Traffic, weather, NYC taxi, and KITTI road-image datasets.
- **Data Ingestion:** Loading source datasets into the platform.
- **Distributed Storage:** Hadoop Distributed File System (HDFS).
- **Batch Processing:** Apache Spark and PySpark.
- **Stream Processing:** Apache Kafka and Apache Flink.
- **Data Products:** Curated datasets stored in Parquet format.
- **Application Layer:** Streamlit and Plotly dashboard.

## 2. High-Level System Architecture

The following diagram illustrates the overall TrafficFlow architecture and the relationship between its major components.

```mermaid
flowchart TB
    subgraph SOURCES["1. Data Sources"]
        A["Traffic Dataset"]
        B["Weather Dataset"]
        C["NYC Taxi Dataset"]
        D["KITTI Road Images"]
        E["Live Traffic Events"]
    end

    subgraph INGESTION["2. Data Ingestion"]
        F["Dataset Ingestion"]
        G["Kafka Producer"]
    end

    subgraph STORAGE["3. Distributed Storage"]
        H[("HDFS")]
        I["Raw Layer"]
        J["Silver Layer"]
        K["Gold Layer"]
        H --- I
        H --- J
        H --- K
    end

    subgraph PROCESSING["4. Data Processing"]
        L["Apache Spark / PySpark"]
        M["Apache Flink"]
    end

    subgraph PRODUCTS["5. Data Products"]
        N["Traffic Features"]
        O["Hourly Traffic"]
        P["Road Image Manifest"]
        Q["Window Metrics"]
    end

    subgraph APPLICATION["6. Application Layer"]
        R["Streamlit Dashboard"]
        S["Plotly Visualisations"]
        T["Dataset Upload and Download"]
    end

    A --> F
    B --> F
    C --> F
    D --> F
    F --> I
    I --> L
    L --> J
    L --> K
    J --> L
    K --> N
    K --> O
    K --> P

    E --> G
    G --> M
    M --> Q
    Q --> K

    K --> R
    Q --> R
    R --> S
    R --> T
    T --> H
```

The architecture separates batch and streaming workloads while using HDFS as the shared distributed storage layer.

## 3. Architectural Layers

### 3.1 Data Source Layer

TrafficFlow uses several datasets to demonstrate multi-source data engineering.

| Data source | Description | Purpose |
|---|---|---|
| Traffic dataset | Historical traffic observations | Traffic analysis and feature generation |
| Weather dataset | Historical weather observations | Weather and traffic analysis |
| NYC Taxi dataset | Taxi trip records | Mobility and trip analysis |
| KITTI dataset | Road-scene images and annotations | Road-image metadata processing |
| Live traffic events | Event messages produced for streaming | Real-time window aggregation |

The datasets provide different data structures and processing requirements, demonstrating the platform's ability to handle multiple types of data.

### 3.2 Data Ingestion Layer

The ingestion layer introduces source data into the platform.

Batch datasets are loaded and prepared for storage and subsequent processing. The streaming path uses a Kafka producer to publish traffic events to the `traffic-events` topic.

This separation allows historical datasets and continuously arriving events to be handled using appropriate processing approaches.

### 3.3 Distributed Storage Layer

TrafficFlow uses Hadoop Distributed File System (HDFS) for distributed data storage.

The storage architecture follows a layered data organisation:

| Layer | Purpose |
|---|---|
| Raw | Stores ingested source data |
| Silver | Stores cleaned and prepared datasets |
| Gold | Stores curated and analytical data products |
| Staging | Holds user-uploaded datasets before further processing |

The layered organisation makes it easier to distinguish original data, processed data, and published analytical outputs.

### 3.4 Batch Processing Layer

Apache Spark and PySpark perform distributed batch processing.

The batch workflow includes:

- Data cleaning and validation.
- Timestamp and schema handling.
- Traffic and weather data integration.
- Feature engineering.
- Hourly traffic aggregation.
- Taxi trip analysis.
- Data product generation.

Processed outputs are stored in HDFS, with Parquet used for analytical datasets.

### 3.5 Stream Processing Layer

Apache Kafka and Apache Flink provide the real-time processing pipeline.

Kafka receives traffic event messages through the `traffic-events` topic. Flink consumes these messages and performs event-time aggregation using five-minute tumbling windows and a 30-second watermark delay.

The resulting window metrics are written to HDFS in Parquet format.

The basic Kafka-to-Flink-to-HDFS processing path was demonstrated through the Phase 6 smoke test. Advanced late-event routing, sustained-streaming testing, and failure-recovery testing remain deferred.

### 3.6 Data Product Layer

The Gold layer contains reusable outputs produced by the processing pipelines.

The main data products include:

| Data product | Description |
|---|---|
| `traffic_features_v1` | Traffic dataset with engineered analytical features |
| `traffic_hourly_v1` | Hourly traffic aggregation |
| `road_image_manifest_v1` | KITTI road-image metadata and annotation manifest |
| `traffic_window_metrics_v1` | Five-minute streaming traffic window metrics |

Additional taxi analytical products include aggregations by pickup hour, payment type, pickup location, and distance band.

These products provide structured outputs for analysis and application-level consumption.

## 4. Batch Processing Flow

The batch workflow processes historical datasets and produces curated analytical outputs.

```mermaid
flowchart TD
    A["Historical Source Datasets"] --> B["Data Ingestion"]
    B --> C["Raw Data in HDFS"]
    C --> D["Data Cleaning and Validation"]
    D --> E["Silver Datasets"]
    E --> F["Spark Feature Engineering"]
    F --> G["Data Integration and Aggregation"]
    G --> H["Gold Data Products"]
    H --> I["Parquet Storage in HDFS"]
    I --> J["Dashboard and Analytics"]

    K["NYC Taxi Dataset"] --> L["Taxi Cleaning"]
    L --> M["Taxi Analytical Aggregations"]
    M --> I

    N["KITTI Dataset"] --> O["Image Metadata Processing"]
    O --> P["Road Image Manifest"]
    P --> I
```

### Batch workflow explanation

1. Historical datasets are ingested into the platform.
2. Source data is stored in the Raw layer.
3. Spark performs cleaning, validation, and transformation.
4. Prepared datasets are stored in the Silver layer.
5. Feature engineering and analytical aggregation generate curated outputs.
6. Gold data products are stored in HDFS in Parquet format.
7. The dashboard reads the published products for visualisation and analysis.

The NYC Taxi and KITTI processing workflows produce additional analytical and metadata outputs.

## 5. Real-Time Streaming Flow

The streaming pipeline demonstrates event ingestion, real-time processing, and analytical output publication.

```mermaid
flowchart TD
    A["Traffic Event Producer"] --> B["Apache Kafka"]
    B --> C["traffic-events Topic"]
    C --> D["Apache Flink Consumer"]
    D --> E["Event-Time Processing"]
    E --> F["30-Second Watermark"]
    F --> G["Five-Minute Tumbling Windows"]
    G --> H["Traffic Window Aggregation"]
    H --> I["Parquet Output"]
    I --> J[("HDFS Gold Layer")]
    J --> K["Streamlit Dashboard"]
```

### Streaming workflow explanation

1. A producer publishes traffic events to Kafka.
2. Kafka stores the messages in the `traffic-events` topic.
3. Apache Flink consumes the incoming events.
4. Event-time processing and watermark handling are applied.
5. Events are grouped into five-minute tumbling windows.
6. Flink calculates event counts, average traffic volume, minimum, maximum, and total traffic volume.
7. The resulting metrics are written as Parquet files to HDFS.
8. The published streaming product can be consumed by the dashboard.

The current implementation demonstrates the basic processing and output path. It does not claim complete validation of late-event handling or failure recovery.

## 6. Data Product and Application Flow

The Streamlit application provides an interface for exploring published data products and working with uploaded datasets.

```mermaid
flowchart TD
    A["User"] --> B["Streamlit Web Application"]

    B --> C["Dashboard"]
    B --> D["Analytics"]
    B --> E["Datasets"]
    B --> F["Upload"]
    B --> G["Download"]

    C --> H["Published Data Products"]
    D --> H
    E --> H
    G --> H

    H --> I[("HDFS Gold Layer")]

    F --> J["CSV / Parquet Validation"]
    J --> K["Upload Confirmation"]
    K --> L["HDFS Staging Layer"]

    L --> M["Available for Uploaded Dataset Analysis"]
```

### Application components

| Application page | Responsibility |
|---|---|
| Dashboard | Displays platform KPIs, traffic trends, and streaming information |
| Analytics | Provides traffic, weather, taxi, and uploaded-dataset analysis |
| Datasets | Displays available data products and their metadata |
| Upload | Accepts CSV and Parquet files and stores them in HDFS staging |
| Download | Allows users to export published data products |

Uploaded datasets are stored in the HDFS staging area. They are not automatically promoted into the Gold layer or used to overwrite existing curated products.

## 7. Infrastructure and Deployment Architecture

TrafficFlow uses Docker Compose to run its main infrastructure services in containers.

The main infrastructure components include:

- Hadoop NameNode and DataNode for HDFS.
- Apache Kafka for event ingestion.
- Apache Flink JobManager and TaskManager for stream processing.
- Streamlit for the web application.
- Apache Spark for batch processing.

The infrastructure provides an integrated development environment in which the platform's storage, processing, and application components can communicate.

The current HDFS deployment uses one NameNode and one DataNode with replication factor 1. It is a project demonstration environment rather than a highly available production deployment.

## 8. Technology Responsibilities

| Technology | Responsibility |
|---|---|
| Python | Application and data processing development |
| Apache Hadoop HDFS | Distributed data storage |
| Apache Spark / PySpark | Batch processing and analytics |
| Apache Kafka | Streaming event ingestion |
| Apache Flink | Real-time event processing |
| Pandas | Data preparation and supporting analysis |
| PyArrow | Parquet data handling and validation |
| Streamlit | Web application interface |
| Plotly | Interactive data visualisation |
| Docker Compose | Container orchestration |

## 9. Key Architectural Design Considerations

### Separation of batch and streaming processing

Historical datasets and incoming events have different processing requirements. TrafficFlow therefore uses Spark for batch processing and Flink for streaming workloads.

### Layered data storage

The Raw, Silver, Gold, and Staging organisation provides a clear distinction between source data, processed datasets, published products, and user uploads.

### Reusable data products

The platform publishes structured data products that can be reused by the dashboard and other analytical workflows.

### Open and analytical storage format

Parquet is used for analytical storage because it provides columnar data access and performed favourably in the project's storage benchmark, particularly for read operations and storage size.

### Separation of uploaded and curated data

User uploads are stored in staging rather than directly modifying published Gold products. This protects existing analytical outputs from accidental replacement.

## 10. Current Architecture Limitations

The architecture was developed to demonstrate Big Data engineering concepts within an academic project.

The following limitations are acknowledged:

- The HDFS deployment does not provide NameNode high availability.
- The streaming smoke test demonstrates the basic processing path, but advanced late-event routing, sustained streaming, and failure recovery have not been validated.
- Uploaded datasets are stored in staging and are not automatically integrated into the main batch processing pipeline.
- The application and infrastructure are designed for an academic demonstration environment rather than production-scale deployment.
- Performance measurements are based on specific project experiments and should not be treated as universal benchmarks.

## 11. Conclusion

TrafficFlow integrates distributed storage, batch processing, real-time stream processing, data quality management, analytical data products, and web-based visualisation into a single Big Data platform.

Its architecture demonstrates how multiple data sources can be processed through separate batch and streaming workflows, stored in HDFS, and made accessible through a common application layer.

The resulting platform provides an end-to-end academic demonstration of a modern data engineering workflow, from source ingestion to analytical data publication and user-facing exploration.