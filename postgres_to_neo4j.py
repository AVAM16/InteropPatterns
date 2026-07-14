import gc
import os

import dotenv
import polars as pl
from neo4j import GraphDatabase
from polars.dataframe.frame import DataFrame


def get_query_by_bridge(database_name: str) -> str:
    is_across: bool = False
    if database_name == "across":
        is_across = True
    elif database_name == "stargate":
        database_name = "stargate_oft"
    return f"""
    SELECT
      src_blockchain,
      src_transaction_hash,
      dst_transaction_hash,
      src_from_address,
      src_to_address,
      src_fee::double precision AS src_fee,
      src_fee_usd,
      src_timestamp,
      dst_blockchain,
      dst_from_address,
      dst_to_address,
      dst_fee::double precision AS dst_fee,
      dst_fee_usd,
      dst_timestamp,
      depositor,
      recipient,
      {"output_" if is_across else ""}amount::double precision AS amount,
      {"output_" if is_across else ""}amount_usd AS amount_usd
    FROM {database_name}_cross_chain_transactions
  """


class Neo4jHandler:
    def __init__(self, uri, user, password) -> None:
        self.driver = GraphDatabase.driver(uri, auth=(user, password))
        self.driver.verify_connectivity()
        self.driver.execute_query("MATCH (n) DETACH DELETE n")  # Clear existing data
        self.driver.execute_query(
            (
                "CREATE CONSTRAINT user_address_chain IF NOT EXISTS FOR (u:User) "
                "REQUIRE (u.address, u.blockchain) IS UNIQUE"
            )
        )

    def close(self) -> None:
        self.driver.close()

    def create_transactions_batch(self, batch: list[dict]) -> None:
        # UNWIND makes this fast
        self.driver.execute_query(
            """//cypher
            UNWIND $batch AS row
            MERGE (a: User {address: row.depositor, blockchain: row.src_blockchain})
            MERGE (b: User {address: row.recipient, blockchain: row.dst_blockchain})
            CREATE (a)-[r:SENT {
                amount_usd: row.amount_usd, 
                src_transaction_hash: row.src_transaction_hash,
                dst_transaction_hash: row.dst_transaction_hash,
                src_fee_usd: row.src_fee_usd, 
                dst_fee_usd: row.dst_fee_usd,
                src_timestamp: row.src_timestamp,
                dst_timestamp: row.dst_timestamp,
                bridge: row.bridge
            }]->(b)
            """,
            batch=batch,
        )


dotenv.load_dotenv()

handler: Neo4jHandler = Neo4jHandler(
    uri=os.getenv("NEO4J_URI"), user=os.getenv("NEO4J_USER"), password=os.getenv("NEO4J_PASSWORD")
)

databases: list[str] = ["cctp", "across", "ccip", "stargate"]

DATABASE_URL: str | None = os.getenv("TEMP_DATABASE_URL")
if DATABASE_URL is None:
    raise ValueError("DATABASE_URL environment variable is not set.")


for database_name in databases:
    print("Processing database:" + database_name)
    query: str = get_query_by_bridge(database_name)
    cross_chain_transactions_df: DataFrame = pl.read_database_uri(
        query=query, uri=f"{DATABASE_URL}/{database_name}", engine="adbc"
    )
    cross_chain_transactions_df = cross_chain_transactions_df.with_columns(
        pl.lit(database_name).alias("bridge")
    )

    BATCH_SIZE: int = 5000
    total_records: int = len(cross_chain_transactions_df)

    print(f"Total records to process for {database_name}: {total_records}")

    for i in range(0, total_records, BATCH_SIZE):
        batch_df: DataFrame = cross_chain_transactions_df.slice(i, BATCH_SIZE)
        batch = batch_df.to_dicts()
        handler.create_transactions_batch(batch)

    print("Finished processing database:" + database_name)

    del cross_chain_transactions_df
    gc.collect()


handler.close()
