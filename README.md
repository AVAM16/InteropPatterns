# InteropPatterns project

---

## How to run locally

1. Clone this repository
2. Run the script `setup.sh` to install XChainDataGen and all dependencies or download a dataset from [Zenodo](https://zenodo.org/records/15341722).
3. Run `load_dumps.py` to load the dumps into a PostgreSQL database. 
4. Run `postgres_to_neo4j.py` to convert the PostgreSQL database into a Neo4j graph database.
