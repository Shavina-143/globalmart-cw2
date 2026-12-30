# GlobalMart Omnichannel Intelligence Platform
6DATA006W Big Data Analytics, Coursework 2. Student ID 20836733, Track ODD.

## Dataset
| Item | Detail |
|---|---|
| Name | Predict Consumer Electronics Sales Dataset |
| URL | https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset |
| Publisher | rabieelkharoua (Kaggle) |
| Date accessed | 30 December 2026 |
| File | data/raw/consumer_electronics_sales_data.csv (unmodified) |
| Size | 9,000 rows, 9 columns, no empty cells, no duplicate rows |
| Licence | CC BY 4.0 |
| Columns | ProductID, ProductCategory, ProductBrand, ProductPrice, CustomerAge, CustomerGender, PurchaseFrequency, CustomerSatisfaction, PurchaseIntent |

The file's SHA-256 is in docs/evidence/raw_sha256.txt.

## Silver mapping
| Silver column | Source | Native or generated |
|---|---|---|
| record_id | "ces-" + ProductID (every ProductID is unique) | Derived |
| product_id | ProductID as text | Native |
| category | ProductCategory | Native |
| primary_metric | ProductPrice, US dollars | Native |
| secondary_metric | CustomerSatisfaction, 1 to 5 | Native |
| target_label | PurchaseIntent, 0 or 1 | Native |
| scd_value | ProductPrice | Native |
| event_timestamp | 1 Jan 2026 + crc32(record_id) mod 90 days | GENERATED |
| summary_context | Sentence from brand, category, price, satisfaction | GENERATED |

The price changes in 04_scd2 are SYNTHETIC: a fixed 10% rise on the first 500 products by ID.

## Phase 1 run order
Run the notebooks in phase1_lakehouse in number order on a Databricks cluster (runtime 18 LTS, Photon off, Dedicated access).
The storage key is read from a Databricks secret and is never stored in this repository.

## Folders
- data/raw: original dataset
- exports: Silver and Gold files used by later phases
- phase1_lakehouse, phase2_streaming, phase3_serving, phase4_mlops: code for each phase
- docs/evidence: logs and checks

