# datasets/

Local sample CSVs. **Not** for production data. Copied to MinIO's `landing` bucket by `make seed`.

Layout mirrors source systems:

```
datasets/
├── source_crm/
│   └── cust_info.csv
└── source_erp/
    ├── cust_az12.csv
    ├── loc_a101.csv
    └── px_cat_g1v2.csv
```
