# Feature Store Architecture Diagram

This diagram illustrates the high-level flow of data processing within the feature store framework, based on the interactions between core components like `FeatureStore`, `FeatureEngine`, and foundational elements such as `Identity` and `DataProductRegistry`.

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

    style FS fill:#f9f,stroke:#333,stroke-width:2px
    style DPR fill:#ccf,stroke:#333,stroke-width:1px
    style FE fill:#ffc,stroke:#333,stroke-width:2px
```