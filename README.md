# Feature Store Project

## 🚀 Overview
The Feature Store is a system designed to centralize the creation, storage, and serving of machine learning features. It aims to provide a consistent, versioned, and reusable source of features for various ML models, decoupling feature engineering from model training/serving pipelines.

**Status:** This project is currently in an experimental development phase and is not yet fully developed or production-ready. The architecture outlined below represents the intended design flow.

## 🗺️ Architecture Diagram
The high-level data processing flow is illustrated by the following Mermaid diagram:

```mermaid
graph TD
    subgraph Feature Store System
        FS[FeatureStore] -->|Initializes & Coordinates| DPR(DataProductRegistry)
        FS -->|Uses| FE(FeatureEngine)
        FE -->|Manages State via| SB(SpineBuilder)
        DPR -->|Registers/Retrieves| DP_CLS[DataProduct Abstract Class]

        subgraph Feature Calculation Pipeline
            DP_CLS -->|Defines Metrics & Schema| MD(MetricDefinition)
            MD -->|Generates Specs| FG(FeatureGenerator)
            FG -->|Creates Executable Plan| FSPEC(FeatureSpec)
            FE -->|Orchestrates| AE(AggregationEngine)
            FE -->|Calculates Variations| DFE(DerivedFeatureEngine)

            AE -->|Joins Source Data to Spine| SB
            DFE -->|Uses Base Features from| AE
        end

        SB -- Canonical Population (ID, Date) --> FE
        DP_CLS -->|Provides Raw Data| DP_SRC[Source Data]
        DP_SRC -->|Input for Aggregation| AE
    end
```

## ⚙️ Core Components & Modules

The system is composed of several interconnected modules, each responsible for a specific part of the feature lifecycle.

### `fs_core/feature_store.py` (Public API)
*   **Purpose**: The main entry point and public-facing API for the entire Feature Store system. It initializes and coordinates all core components (`DataProductRegistry`, `FeatureEngine`).
*   **Key Methods**:
    *   `__init__(spark: SparkSession)`: Initializes the store, registers built-in products, and sets up the `FeatureEngine`.
    *   `calculate_for_spine(...)`: Runs feature calculation in a development/testing mode using an existing Spine DataFrame.
    *   `calculate_for_people(...)`: Runs feature calculation in production mode, allowing the system to build the necessary Spine internally.

### `fs_core/data_product_registry.py` (Registry)
*   **Purpose**: Acts as a central registry for all available `DataProduct` implementations. It ensures that feature generation only proceeds with registered products.
*   **Key Functions**:
    *   `register(product_cls)`: Registers a new product class by name.
    *   `get(name)`: Retrieves a registered `DataProduct` class type.

### `fs_core/feature_engine.py` (Orchestrator)
*   **Purpose**: The core orchestration layer that executes the feature generation pipeline. It manages the flow from source data preparation to final derived features, coordinating components like `AggregationEngine` and `DerivedFeatureEngine`.
*   **Key Methods**:
    *   `run()`: The main execution method that processes products sequentially.
    *   `prepare_spine(...)`: Prepares or validates the input Spine DataFrame based on runtime parameters.

### Data Product Base Class (`fs_core/products/data_product.py`)
*   **Purpose**: Defines the abstract base class (`DataProduct`) that all concrete data sources must inherit from. It enforces a contract for defining product metadata, source reading, and feature definition.
*   **Key Methods**:
    *   `prepare_source_data(spark: SparkSession)`: Reads and normalizes the raw source data into a DataFrame.
    *   `metrics()`: Returns all defined `MetricDefinition` objects for the product.

### Feature Generation Pipeline Components
1.  **Metadata Definition (`fs_core/products/definitions/*`)**:
    *   Defines core metadata structures like `MetricDefinition`, `FeatureSpec`, and `OutputSchema`.
2.  **Feature Generator (`fs_core/products/utils/feature_generator.py`)**:
    *   Translates high-level, declarative `MetricDefinition` objects into low-level, executable `FeatureSpec` objects that the aggregation engine can use.
3.  **Spine Builder (`fs_core/spine/spine_builder.py`)**:
    *   Manages and builds the canonical "Spine" DataFrame (ID, Date). This acts as the core population table against which all features are calculated and joined.

### Feature Calculation Engines
*   **`AggregationEngine` (`fs_core/aggregation/engine/aggregation_engine.py`)**: Handles standard aggregated feature computation for a single product by joining source data to the Spine and executing window-based aggregations.
*   **`DerivedFeatureEngine` (`fs_core/aggregation/derived_feature_engine.py`)**: Responsible for calculating derived features, specifically relative variations between different time windows of an aggregated feature (e.g., percentage change).

## 🔄 Data Flow Summary
The process generally follows these steps:
1.  **Initialization**: `FeatureStore` initializes the system using `DataProductRegistry`.
2.  **Source Data Retrieval**: The `FeatureEngine` calls a concrete `DataProduct` to get its raw source data (`DP_SRC`).
3.  **Metadata Processing**: The product defines metrics, which are processed by the `FeatureGenerator` into executable `FeatureSpec`s.
4.  **Spine Preparation**: The `SpineBuilder` ensures a canonical population table (ID/Date) is available.
5.  **Aggregation**: The `AggregationEngine` joins the source data to the Spine and computes base aggregated features (`AE`).
6.  **Derivation**: The `DerivedFeatureEngine` takes these base features and calculates advanced variations (`DFE`).
7.  **Finalization**: All results are merged back into a unified feature set, which is then finalized by the `FeatureStore`.

## 📂 Directory Structure Reference
*   `fs_core/products/data_product/`: Contains concrete implementations of data sources (e.g., `BankStatementDataProduct`).
*   `fs_core/aggregation/`: Houses the core calculation logic (`engine`, `derived_feature_engine`, etc.).
*   `fs_core/spine/`: Manages the canonical identity and date structure (`SpineBuilder`).
*   `examples/`: Contains validation scripts for testing the framework.