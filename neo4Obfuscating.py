import marimo

__generated_with = "0.23.6"
app = marimo.App()


@app.cell
def _():
    import os
    from typing import LiteralString

    import dotenv
    import plotly.express as px
    import polars as pl
    from neo4j import GraphDatabase, Record, Result

    dotenv.load_dotenv()
    return GraphDatabase, LiteralString, Record, Result, os, pl, px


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
    # We have two things in my graph: nodes named "User" and relationships named "SENT"
    # I want to find a list of 3 or more continuous SENT relationships between User nodes where
    # the attribute "bridge" of the relationship is not the same on all relationships.
    # In other words, I want to find paths of the form:
    # (u1:User)-[:SENT {bridge: "A"}]->(u2:User)-[:SENT {bridge: "B"}]
    # ->(u3:User)-[:SENT {bridge: "C"}]->(u4:User)- ...
    # where A, B, and C are not the same value. (more than 3 relationships is also fine)

    OBFUSCATING_PATH_QUERY: LiteralString = """
    MATCH (u:User)

    // Find paths of SENT between min_hops and max_hops hops
    CALL apoc.path.expandConfig(u, {
        relationshipFilter: "SENT>",
        labelFilter: "User",
        minLevel: $min_hops,
        maxLevel: $max_hops,
        uniqueness: "NODE_GLOBAL"
    })
    YIELD path

    WITH path, relationships(path) AS rels
    WITH path, rels,
        [rel IN rels | rel.bridge] AS bridges,
        [rel IN rels | rel.src_timestamp] AS timestamps,
        [rel IN rels | rel.amount_usd] AS amounts

    // 1. Minimum number of distinct bridges using native Cypher
    WHERE size(coll.distinct(bridges)) >= $min_distinct_bridges

    // 2. Timestamps are in increasing order and no more than max_time_diff apart
    AND all(idx IN range(0, size(timestamps)-2) 
            WHERE timestamps[idx] <= timestamps[idx+1] 
            AND timestamps[idx+1] - timestamps[idx] <= $max_time_diff)

    // 3. Maximum variation check using extracted amounts
    AND all(idx IN range(0, size(amounts)-2) 
            WHERE abs(amounts[idx] - amounts[idx+1]) <= $max_amount_variation)

    RETURN path
    """

    with driver.session() as session:
        result: Result = session.run(
            OBFUSCATING_PATH_QUERY,
            min_hops=3,
            max_hops=-1,
            min_distinct_bridges=2,
            max_time_diff=24 * 60 * 60,  # 24 hours in seconds
            max_amount_variation=1000,
        )
        # G: VisualizationGraph = from_neo4j(result)
        records: list[Record] = list(result)


    # html: HTML = G.render()
    # with open("graph.html", "w") as f:
    #     f.write(html.data if html.data else "")
    return (records,)


@app.cell
def _(pl, records: "list[Record]"):
    obfuscating_transactions_df: pl.DataFrame = pl.DataFrame(
        [
            {
                "start_address": path.start_node["address"],
                "start_blockchain": path.start_node["blockchain"],
                "end_address": path.end_node["address"],
                "end_blockchain": path.end_node["blockchain"],
                "hops": len(path.relationships),
                "used_bridges": list(set(rel["bridge"] for rel in path.relationships)),
            }
            for record in records
            for path in [record["path"]]
        ]
    )

    obfuscating_transactions_df
    return (obfuscating_transactions_df,)


@app.cell
def _(obfuscating_transactions_df: "pl.DataFrame"):
    # obtain stats such as max hops found, max distinct bridges used
    max_hops = obfuscating_transactions_df["hops"].max()
    max_distinct_bridges = (
        obfuscating_transactions_df["used_bridges"].map_elements(lambda bridges: len(bridges)).max()
    )
    print(f"Number of obfuscating transactions found: {len(obfuscating_transactions_df)}")
    print(f"Max hops found: {max_hops}")
    print(f"Max distinct bridges used: {max_distinct_bridges}")
    return


@app.cell
def _(obfuscating_transactions_df: "pl.DataFrame", px):
    chain_flow = (
        obfuscating_transactions_df
        .group_by("start_blockchain", "end_blockchain")
        .len(name="path_count")
        .to_pandas())

    fig = px.density_heatmap(
        chain_flow,
        x="end_blockchain",
        y="start_blockchain",
        z="path_count",
        labels={
            "end_blockchain": "End Blockchain",
            "start_blockchain": "Start Blockchain",
            "path_count": "Number of Paths"
        },
        color_continuous_scale="Viridis",
        text_auto=True,
    )
    fig.update_layout(
        margin=dict(t=15, b=25))
    fig.write_image("Images/obfuscating_transactions_heatmap.svg")
    fig.show()
    return


if __name__ == "__main__":
    app.run()
