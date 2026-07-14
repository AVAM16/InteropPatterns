import marimo

__generated_with = "0.23.9"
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
    # query to see the count of each SENT.bridge
    querybridgecount: LiteralString = """
    MATCH (:User)-[s:SENT]->(:User)
    RETURN s.bridge AS bridge, count(*) AS count
    ORDER BY count DESC
    """

    with driver.session() as session:
        result: Result = session.run(querybridgecount)
        records: list[Record] = list(result)
    return (records,)


@app.cell
def _(pl, records: "list[Record]"):
    querybridgecount_df: pl.DataFrame = pl.DataFrame(
        [
            {
                "bridge": record["bridge"],
                "count": record["count"],
            }
            for record in records
        ]
    )
    querybridgecount_df
    return


@app.cell
def _(LiteralString, Record, Result, driver):
    # query to see the total financial value of each bridge
    querybridgetotalvalue: LiteralString = """
    MATCH (:User)-[s:SENT]->(:User)
    RETURN s.bridge AS bridge, sum(coalesce(s.amount_usd, 0)) AS total_volume_usd
    ORDER BY total_volume_usd DESC
    """

    with driver.session() as session1:
        result1: Result = session1.run(querybridgetotalvalue)
        records1: list[Record] = list(result1)
    return (records1,)


@app.cell
def _(pl, records1: "list[Record]"):
    querybridgetotalvalue_df: pl.DataFrame = pl.DataFrame(
        [
            {
                "bridge": record["bridge"],
                "total_volume_usd": record["total_volume_usd"],
            }
            for record in records1
        ]
    )
    querybridgetotalvalue_df
    return


@app.cell
def _(LiteralString, Record, Result, driver):
    # query to get the % of pair (src_chain, dst_chain) for each bridge
    queryRoutePercentage: LiteralString = """
    MATCH (u:User)-[s:SENT]->(u2:User)
    WITH s.bridge AS bridge, u.blockchain AS src_chain, u2.blockchain AS dst_chain,
    count(s) AS route_count
    WITH bridge, sum(route_count) AS total_bridge_tx, 
    collect({src: src_chain, dst: dst_chain, count: route_count}) AS routes
    UNWIND routes AS route
    RETURN bridge, 
           route.src AS src_chain, 
           route.dst AS dst_chain, 
           (toFloat(route.count) / toFloat(total_bridge_tx)) * 100 AS percentage
    ORDER BY bridge, percentage DESC
    """

    with driver.session() as session2:
        result2: Result = session2.run(queryRoutePercentage)
        records2: list[Record] = list(result2)
    return (records2,)


@app.cell
def _(pl, records2: "list[Record]"):
    route_pct_df: pl.DataFrame = pl.DataFrame(
        [
            {
                "bridge": record["bridge"],
                "src_chain": record["src_chain"],
                "dst_chain": record["dst_chain"],
                "percentage": record["percentage"],
            }
            for record in records2
        ]
    )
    route_pct_df
    return (route_pct_df,)


@app.cell
def _(plt, route_pct_df: "pl.DataFrame", sns):
    pdf_routes = route_pct_df.to_pandas()
    unique_bridges = pdf_routes["bridge"].unique()

    # Create a 2x2 grid of subplots for the bridges
    fig, axes = plt.subplots(2, 2, figsize=(16, 12))
    axes = axes.flatten()

    for index, bridge_to_use in enumerate(unique_bridges):
        subset = pdf_routes[pdf_routes["bridge"] == bridge_to_use]

        # Pivot the data to create a matrix: Source(Rows) x Destination(Columns)
        pivot_matrix = subset.pivot(index="src_chain", columns="dst_chain", values="percentage")

        # Draw the heatmap
        sns.heatmap(
            pivot_matrix,
            annot=True,
            fmt=".1f",  # 1 decimal place for %
            cmap="Blues",  # Blue palette to distinguish from the fees heatmap
            ax=axes[index],
            cbar_kws={"label": "Traffic Percentage (%)"},
            vmin=0,  # Set minimum color threshold to 0%
            vmax=100,  # Set maximum color threshold to 100%
        )

        bridge_label = bridge_to_use.capitalize() if len(bridge_to_use) > 4 else bridge_to_use.upper()
        axes[index].set_title(f"Route Traffic Share: {bridge_label}")
        axes[index].set_xlabel("Destination Chain")
        axes[index].set_ylabel("Source Chain")

        axes[index].tick_params(axis="x", labelrotation=45)
        axes[index].tick_params(axis="y", labelrotation=45)

    plt.tight_layout()
    plt.savefig("Images/route_percentage_by_chain_pair.png", dpi=300)
    plt.show()
    return


if __name__ == "__main__":
    app.run()
