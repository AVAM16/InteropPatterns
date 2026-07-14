import marimo

__generated_with = "0.23.2"
app = marimo.App()


@app.cell
def _():
    import os
    from typing import LiteralString

    import dotenv
    import matplotlib.pyplot as plt
    import polars as pl
    import seaborn as sns
    from neo4j import GraphDatabase, Record, Result

    dotenv.load_dotenv()
    return GraphDatabase, LiteralString, Record, Result, os, pl, plt, sns


@app.cell
def _(GraphDatabase, os):
    uri: str | None = os.getenv("NEO4J_URI")
    user: str | None = os.getenv("NEO4J_USER")
    password: str | None = os.getenv("NEO4J_PASSWORD")
    if not uri or not user or not password:
        raise ValueError(
            "NEO4J_URI, NEO4J_USER, and NEO4J_PASSWORD must be set in the environment variables."
        )
    driver = GraphDatabase.driver(uri, auth=(user, password))
    driver.verify_connectivity()
    return (driver,)


@app.cell
def _(LiteralString, Record, Result, driver):
    # query to see the AVG src_fee and dst_fee 
    # grouped by bridge
    queryAvgFee: LiteralString = """
    MATCH (u:User)-[s:SENT]->(u2:User)
    WHERE s.amount_usd IS NOT NULL 
      AND coalesce(s.src_fee_usd, 0) + coalesce(s.dst_fee_usd, 0) < s.amount_usd
    RETURN s.bridge AS bridge, 
           AVG(coalesce(s.src_fee_usd, 0)) AS avg_src_fee, 
           AVG(coalesce(s.dst_fee_usd, 0)) AS avg_dst_fee
    """

    with driver.session() as session:
        result: Result = session.run(queryAvgFee)
        records: list[Record] = list(result)
    return (records,)


@app.cell
def _(pl, records: "list[Record]"):
    avgs_df: pl.DataFrame = pl.DataFrame(
        [
            {
                "bridge": record["bridge"],
                "avg_src_fee": record["avg_src_fee"],
                "avg_dst_fee": record["avg_dst_fee"],
            }
            for record in records
        ]
    )
    avgs_df
    return (avgs_df,)


@app.cell
def _(avgs_df: "pl.DataFrame", plt):
    # plot with matplotlib the avg_src_fee (x-axis) and avg_dst_fee (y-axis) for each bridge
    plt.figure(figsize=(10, 6))
    plt.scatter(avgs_df["avg_src_fee"], avgs_df["avg_dst_fee"], color="blue")
    plt.title("Average Source Fee vs Average Destination Fee by Bridge, excluding outliers")
    plt.xlabel("Average Source Fee (USD)")
    plt.ylabel("Average Destination Fee (USD)")
    plt.grid()
    for i, bridge in enumerate(avgs_df["bridge"]):
        plt.annotate(bridge, (avgs_df["avg_src_fee"][i]+0.01, avgs_df["avg_dst_fee"][i] + 0.05))
    plt.savefig("Images/avg_fees_by_bridge.png", dpi=300)
    plt.show()
    return


@app.cell
def _(LiteralString, Record, Result, driver):
    # queryavgfee, but group by bridge and (src_chain, dst_chain)
    queryAvgFeeByChain: LiteralString = """
    MATCH (u:User)-[s:SENT]->(u2:User)
    WHERE s.amount_usd IS NOT NULL 
      AND coalesce(s.src_fee_usd, 0) + coalesce(s.dst_fee_usd, 0) < s.amount_usd
    RETURN s.bridge AS bridge, u.blockchain AS src_chain, 
    u2.blockchain AS dst_chain, avg(coalesce(s.src_fee_usd, 0) + coalesce(s.dst_fee_usd, 0)) AS avg_fee
    """

    with driver.session() as session1:
        result1: Result = session1.run(queryAvgFeeByChain)
        records1: list[Record] = list(result1)
    return (records1,)


@app.cell
def _(pl, records1: "list[Record]"):
    avgs_by_chain_df: pl.DataFrame = pl.DataFrame(
        [
            {
                "bridge": record["bridge"],
                "src_chain": record["src_chain"],
                "dst_chain": record["dst_chain"],
                "avg_fee": record["avg_fee"],
            }
            for record in records1
        ]
    )
    avgs_by_chain_df
    return (avgs_by_chain_df,)


@app.cell
def _(avgs_by_chain_df: "pl.DataFrame", plt, sns):
    # Convert to pandas for easier pivoting with Seaborn
    pdf = avgs_by_chain_df.to_pandas()
    unique_bridges = pdf["bridge"].unique()

    # Create a 2x2 grid of subplots for the 4 bridges
    fig, axes = plt.subplots(2, 2, figsize=(16, 12))
    axes = axes.flatten()

    for index, bridge_to_use in enumerate(unique_bridges):
        subset = pdf[pdf["bridge"] == bridge_to_use]

        # Pivot the data to create a matrix: Source(Rows) x Destination(Columns)
        pivot_matrix = subset.pivot(index="src_chain", columns="dst_chain", values="avg_fee")

        # Draw the heatmap
        sns.heatmap(
            pivot_matrix,
            annot=True,
            fmt=".2f",
            cmap="YlOrRd",
            ax=axes[index],
            cbar_kws={"label": "Avg Fee (USD)"},
        )
        bridge_label = bridge_to_use.capitalize() if len(bridge_to_use) > 4 else bridge_to_use.upper()
        axes[index].set_title(f"Average Fees: {bridge_label}")
        axes[index].set_xlabel("Destination Chain")
        axes[index].set_ylabel("Source Chain")

        axes[index].tick_params(axis="x", labelrotation=45)
        axes[index].tick_params(axis="y", labelrotation=45)

    plt.tight_layout()
    plt.savefig("Images/avg_fee_by_chain_pair_and_bridge.png", dpi=300)
    plt.show()
    return


if __name__ == "__main__":
    app.run()
