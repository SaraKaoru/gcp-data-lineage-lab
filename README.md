# GCP Data Lineage

A hands-on exploration of data lineage concepts and lineage integration in Google Cloud.

This project introduces how data lineage can help data teams understand data origins, transformation paths, and downstream dependencies across data platforms.

## Technologies

- **Google Cloud Knowledge Catalog** — discover data assets and explore their metadata and lineage relationships.
- **BigQuery** — data warehouse assets whose upstream and downstream relationships can be inspected.
- **Managed Service for Apache Spark** — process and transform data while capturing lineage in supported Google Cloud workflows.
- **Data Lineage API** — query lineage relationships and integrate lineage information programmatically.
- **OpenLineage** — represent lineage events in a standard format and exchange lineage information from external data-processing jobs.
- **Apache Spark** — distributed data processing framework used in data transformation workflows.

## Key Concepts

### Data Lineage

Data lineage describes where data comes from, how it is transformed, and where it flows. It provides visibility into relationships between data assets.

### Upstream and Downstream Dependencies

- **Upstream** identifies the sources and dependencies that contribute to a data asset.
- **Downstream** identifies the data assets and processes that depend on it.

These relationships help teams understand data flows and investigate the potential impact of changes.

### Impact Analysis

Lineage information can support impact analysis by helping identify downstream dependencies before changing or removing a data asset.

### Metadata and Aspects

Metadata adds context to data assets. Reusable aspect types provide a structured way to attach additional metadata and classify assets.

### Native and External Lineage

- **Native lineage capture** records lineage through supported Google Cloud services and workflows.
- **External lineage integration** allows lineage information from other processing environments to be added through OpenLineage events and the Data Lineage API.

## Architecture Overview

```text
                 Data Processing
                /               \
       Google Cloud          External Systems
          Services           (e.g. Spark jobs)
              |                    |
       Native lineage       OpenLineage events
              |                    |
              |             Data Lineage API
              |                    |
              +---------+----------+
                        |
                 Knowledge Catalog
                        |
                 Lineage Exploration
                        |
                 Impact Analysis
```

## What This Project Covers

- Exploring lineage relationships between data assets.
- Understanding upstream and downstream dependencies.
- Using metadata to identify important data assets.
- Understanding how lineage supports impact analysis.
- Comparing native lineage capture with external lineage integration.
- Exploring the roles of OpenLineage and the Data Lineage API.

## References

- [Google Cloud Data Lineage](https://cloud.google.com/dataplex/docs/about-data-lineage)
- [OpenLineage](https://openlineage.io/)
- [OpenLineage Specification](https://openlineage.io/docs/spec/)

---

*Learning notes and a technology overview. This repository is not an official Google Cloud sample or a reproduction of the lab instructions.*
