# Feature Store Architecture Validation Plan

## Objective

Validate that the current Feature Store implementation is internally consistent and follows the intended architecture.

This is **NOT** a request to redesign the framework.

The architecture has already been decided.

The objective is to verify that:

- each class has a single responsibility;
- data flows correctly through the framework;
- responsibilities are not duplicated;
- no circular dependencies exist;
- every object contains only the information it should own;
- the execution strategy supports large-scale feature generation.

Do not suggest introducing new architectural patterns unless there is a concrete flaw in the current design.

---

# Architecture Overview

Execution flow:

```

FeatureStore
│
▼
FeatureEngine
│
▼
SpineHandler
│
▼
PopulationContext
│
▼
DataProduct.prepare_source_data()
│
▼
MetricDefinitions
│
▼
FeatureGenerator
│
▼
FeatureSpecs
│
▼
ExecutionPlanner
│
▼
ExecutionPlans
│
▼
AggregationEngine
│
▼
DerivedFeatureEngine
│
▼
OutputSchema
│
▼
Writer (future)

```

The architecture intentionally separates:

Metadata

↓

Planning

↓

Execution

↓

Persistence

---

# Important Design Decisions

## DataProduct

DataProducts are responsible for:

- defining identity
- reading source tables
- joining auxiliary source tables
- cleaning source data
- defining metrics
- defining output schema

DataProducts MUST NOT:

- perform aggregations
- generate FeatureSpecs
- perform window calculations
- perform derived feature calculations

---

## MetricDefinition

MetricDefinition is the source of truth for feature generation.

It defines:

- metric name
- source column
- aggregations
- windows
- variation pairs
- datatype
- description

FeatureSpecs are automatically generated from MetricDefinitions.

---

## FeatureGenerator

Responsible only for converting:

MetricDefinition

↓

FeatureSpec

No Spark code.

No DataFrames.

---

## FeatureSpec

Represents one aggregation feature.

Contains only metadata required for execution.

Should not contain persistence information.

---

## FeatureNameBuilder

Responsible only for naming.

Every feature name in the framework must come from this class.

No duplicated naming logic should exist.

---

## SpineHandler

Responsible for building the canonical population.

Responsibilities:

- normalize ids
- normalize dates
- validate spine
- create PopulationContext

Must NOT contain aggregation logic.

---

## PopulationContext

Represents the execution population.

Supports three execution modes:

Development

- spine_df

Production

- people_to_process
- reference_date

Backfill

- reference_date only

The rest of the framework should not know which execution mode is being used.

---

## ExecutionPlanner

Groups FeatureSpecs into execution plans.

Currently groups by:

- window

Future versions may group by:

- window
- filters
- execution strategy

AggregationEngine should not know how plans are built.

---

## AggregationEngine

Responsible only for executing aggregations.

Must optimize execution by:

- joining the spine once
- persisting prepared source data
- grouping FeatureSpecs by execution plan
- performing one groupBy().agg() per execution plan

Must NOT:

loop over FeatureSpecs executing individual joins.

---

## DerivedFeatureEngine

Responsible only for derived features.

Current MVP supports:

- relative variation

Relative variation is generated only from AVG aggregation features.

Formula:

(current - previous) /
greatest(abs(previous), 0.01)

rounded to 2 decimals.

No aggregation should occur here.

---

## OutputSchema

Responsible only for persistence metadata.

Defines:

- final feature name
- datatype
- nullable
- description

Should not influence feature generation.

---

# Validation Tasks

## 1. Dependency Review

Check every import.

Verify:

- no circular dependencies
- dependencies point in the correct direction
- metadata layers never depend on execution layers

Expected dependency direction:

Spine

↓

Products

↓

Planning

↓

Aggregation

↓

FeatureEngine

↓

FeatureStore

---

## 2. Class Responsibility Review

For every class verify:

- Does it have one responsibility?
- Is there duplicated logic elsewhere?
- Does it contain logic belonging to another layer?

---

## 3. Data Flow Validation

Validate the complete data flow.

Expected:

Population

↓

prepare_source_data()

↓

MetricDefinitions

↓

FeatureGenerator

↓

FeatureSpecs

↓

ExecutionPlanner

↓

AggregationEngine

↓

DerivedFeatureEngine

↓

OutputSchema

---

## 4. Execution Flow Validation

Ensure AggregationEngine:

does NOT

for feature:

join

groupBy

aggregate

Instead it should:

join once

↓

group FeatureSpecs

↓

aggregate by execution plan

↓

merge outputs

---

## 5. Metadata Flow Validation

Ensure metadata flows only in this direction:

MetricDefinition

↓

FeatureSpec

↓

ExecutionPlan

No reverse dependencies.

---

## 6. Feature Naming Validation

Verify every generated feature uses FeatureNameBuilder.

No hardcoded feature names.

---

## 7. Derived Feature Validation

Verify:

relative variations

depend only on AVG features

and never recompute aggregations.

---

## 8. DataProduct Validation

Verify DataProducts define only:

identity

prepare_source_data()

metrics()

output_schema()

No aggregation code.

---

## 9. Scalability Review

Review architecture for approximately:

- 50 DataProducts
- 4000 features
- millions of customers

Focus on:

- Spark execution
- shuffle minimization
- scans
- joins

Do not evaluate micro-optimizations.

Evaluate architectural scalability.

---

## 10. Future Extensibility

Evaluate whether the architecture can naturally support:

- new DataProducts
- new aggregation functions
- new derived features
- new execution strategies

without modifying existing classes.

---

# Deliverables

For each file provide:

## Correct

Explain why the implementation matches the architecture.

or

## Issue

Describe:

- file
- class
- method
- problem
- why it violates the architecture
- recommended correction

Do not rewrite code unless necessary.

Focus on validating architecture, responsibilities, execution flow, and scalability.