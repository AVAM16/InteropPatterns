import marimo

__generated_with = "0.23.9"
app = marimo.App()


@app.cell
def _():
    import os
    from typing import LiteralString

    import dotenv
    import marimo as mo
    import matplotlib.pyplot as plt
    import neo4j
    import numpy as np
    import polars as pl
    from graphdatascience import GraphDataScience
    from neo4j import GraphDatabase, Record, Result

    dotenv.load_dotenv()
    return (
        GraphDataScience,
        GraphDatabase,
        LiteralString,
        Record,
        Result,
        mo,
        neo4j,
        np,
        os,
        pl,
        plt,
    )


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
    return driver, password, uri, user


@app.cell
def _(
    GraphDataScience,
    password: str | None,
    uri: str | None,
    user: str | None,
):
    gds = GraphDataScience(endpoint=uri, auth=(user, password))
    print(gds.server_version())
    return (gds,)


@app.cell
def _(gds):
    gds.run_cypher("CALL gds.graph.drop('obfuscating_transactions', false) YIELD graphName")
    # gds.run_cypher("""
    #     MATCH ()-[r:SENT]->()
    #     WHERE r.amount_usd IS NOT NULL AND r.amount_usd >= 0 AND r.amount_usd_log IS NULL
    #     CALL {
    #         WITH r
    #         SET r.amount_usd_log = log10(r.amount_usd + 1)
    #     } IN TRANSACTIONS OF 10000 ROWS;
    # """)

    GDS, _ = gds.graph.project(
        "obfuscating_transactions",  #  Graph name
        "User",  #  Node projection
        {"SENT": {"properties": ["amount_usd_log"]}}    # Relationship projection with properties
    )
    return (GDS,)


@app.cell
def _():
    # GDS, result1 = gds.graph.cypher.project(
    #         """
    #         MATCH (n)-[rel:SENT]->(m)
    #         WITH n, m, rel, rand() AS r
    #         ORDER BY r
    #         LIMIT 100000

    #         RETURN gds.graph.project($graph_name, n, m, {
    #             sourceNodeLabels: $label,
    #             targetNodeLabels: $label,
    #             relationshipType: $rel_type,
    #             relationshipProperties: rel { . amount_usd }
    #         })   
    #         """,
    #         graph_name="obfuscating_transactions",
    #         label="User",
    #         rel_type="SENT",
    #     )
    # probably also use this: SET r.weight = log10(r.amount_usd + 1) to use a fairer louvain
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Generate datasets
    """)
    return


@app.cell
def _(GDS, gds, os, pl):
    # Strongly Connected Components
    if os.path.exists("Datasets/obfuscating_transactions_scc.csv"):
        df_scc = pl.read_csv("Datasets/obfuscating_transactions_scc.csv")
    else:
        df_scc: pl.DataFrame = pl.from_pandas(gds.scc.stream(GDS))
        df_scc.write_csv("Datasets/obfuscating_transactions_scc.csv")
    df_scc
    return (df_scc,)


@app.cell
def _(GDS, gds, os, pl):
    # Weightless Louvain
    if os.path.exists("Datasets/obfuscating_transactions_louvain.csv"):
        df_louvain = pl.read_csv("Datasets/obfuscating_transactions_louvain.csv")
    else:
        df_louvain: pl.DataFrame = pl.from_pandas(
            gds.louvain.stream(
                GDS,
                # relationshipWeightProperty="amount_usd_log"
            )
        )
        df_louvain.write_csv("Datasets/obfuscating_transactions_louvain.csv")
    df_louvain = df_louvain.rename({"communityId": "componentId"})
    df_louvain
    return (df_louvain,)


@app.cell
def _(GDS, gds, os, pl):
    # Weakly Connected Components
    if os.path.exists("Datasets/obfuscating_transactions_wcc.csv"):
        df_wcc = pl.read_csv("Datasets/obfuscating_transactions_wcc.csv")
    else:
        df_wcc: pl.DataFrame = pl.from_pandas(gds.wcc.stream(GDS))
        df_wcc.write_csv("Datasets/obfuscating_transactions_wcc.csv")
    df_wcc
    return (df_wcc,)


@app.cell
def _(GDS, gds, os, pl):
    # Triangle Count
    if os.path.exists("Datasets/obfuscating_transactions_triangle_count.csv"):
        df_triangle_count = pl.read_csv("Datasets/obfuscating_transactions_triangle_count.csv")
    else:
        df_triangle_count: pl.DataFrame = pl.from_pandas(
            gds.triangleCount.stream(GDS)
        )
        df_triangle_count.write_csv("Datasets/obfuscating_transactions_triangle_count.csv")
    df_triangle_count
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # General functions
    """)
    return


@app.cell
def _(LiteralString):
    COMMUNITY_QUERY: LiteralString = """
        MATCH (u:User) -[r:SENT]->(m:User)
        WHERE id(u) IN $node_ids AND id(m) IN $node_ids
        RETURN u, r, m
    """
    return (COMMUNITY_QUERY,)


@app.cell
def _(COMMUNITY_QUERY: "LiteralString", Record, Result, driver, pl):
    def get_communities_df(
        components_with_multiple_nodes: pl.DataFrame, top_n: int, df: pl.DataFrame
    ) -> pl.DataFrame:
        # get all the nodes and transactions in communities with more than 1 user
        communities: dict[int, list[Record]] = {}

        with driver.session() as session:
            for component_id in components_with_multiple_nodes["componentId"].head(top_n):
                node_ids: list[int] = (
                    df.filter(pl.col("componentId") == component_id)
                    .select("nodeId")
                    .to_series()
                    .to_list()
                )
                result_community: Result = session.run(COMMUNITY_QUERY, node_ids=node_ids)
                records_community: list[Record] = list(result_community)
                communities[component_id] = records_community

        communities_df = pl.DataFrame(
            [
                {
                    "component_id": co_id,
                    "start_address": record_c["u"]["address"],
                    "start_blockchain": record_c["u"]["blockchain"],
                    "end_address": record_c["m"]["address"],
                    "end_blockchain": record_c["m"]["blockchain"],
                    "amount_usd": record_c["r"]["amount_usd"],
                    "bridge": record_c["r"]["bridge"],
                }
                for co_id, records_c in communities.items()
                for record_c in records_c
            ]
        )

        return communities_df

    return (get_communities_df,)


@app.cell
def _():
    top_n_communities: int = 500
    threshold: float = 0.35
    return threshold, top_n_communities


@app.cell
def _(pl, plt):
    def plot_total_transaction_volume_vs_community_size(
        communities_df: pl.DataFrame,
        components_with_multiple_nodes: pl.DataFrame,
        top_n_communities: int,
        algorithm_name: str,
    ) -> pl.DataFrame:
        total_transaction_volume_per_community = (
            communities_df.group_by("component_id")
            .agg(pl.sum("amount_usd").alias("total_amount_usd"))
            .sort("total_amount_usd", descending=True)
        )

        total_transaction_volume_per_community_size = total_transaction_volume_per_community.join(
            components_with_multiple_nodes.select(
                pl.col("componentId").alias("component_id"),
                pl.col("node_count"),
            ),
            on="component_id",
            how="inner",
        ).sort("total_amount_usd", descending=True)

        plt.figure(figsize=(10, 6))
        plt.scatter(
            total_transaction_volume_per_community_size["node_count"],
            total_transaction_volume_per_community_size["total_amount_usd"],
        )
        plt.xlabel("Community Size (Number of Nodes)")
        plt.ylabel("Total Transaction Volume (USD) (Log Scale)")

        plt.grid(True, which="both", ls="--", lw=0.5)
        plt.yscale("log")
        plt.tight_layout()
        plt.savefig(
            f"Images/total_transaction_volume_vs_{algorithm_name}_{top_n_communities}_community_size.svg",
            dpi=300,
        )
        return total_transaction_volume_per_community_size

    return (plot_total_transaction_volume_vs_community_size,)


@app.cell
def _(pl):
    def avg_percentage_same_bridge_for_all_communities(
        communities_df: pl.DataFrame, components_with_multiple_nodes: pl.DataFrame
    ) -> tuple[float, int]:
        if communities_df.is_empty():
            return (0.0, 0)

        communities_with_bridge_info = communities_df.join(
            components_with_multiple_nodes.select(
                pl.col("componentId").alias("component_id"),
                pl.col("node_count"),
            ),
            on="component_id",
            how="inner",
        )

        percentage_same_bridge_per_community = communities_with_bridge_info.group_by(
            "component_id"
        ).agg(
            (pl.col("bridge").drop_nulls().value_counts().struct.field("count").max() / pl.len()).alias(
                "percentage_same_bridge"
            )
        )

        number_of_percentages_diff_from_100 = percentage_same_bridge_per_community.filter(
            pl.col("percentage_same_bridge") != 1.0
        ).height

        mean_percentage = percentage_same_bridge_per_community.select(
            pl.col("percentage_same_bridge").mean().cast(pl.Float64)
        ).item()

        return (
            (0.0, 0)
            if mean_percentage is None
            else (mean_percentage, number_of_percentages_diff_from_100)
        )

    return (avg_percentage_same_bridge_for_all_communities,)


@app.cell
def _(pl):
    def sweep_conductance(
        df_pr: pl.DataFrame, df_edges: pl.DataFrame, df_volumes: pl.DataFrame
    ) -> pl.DataFrame:
        sorted_nodes = [int(x) for x in df_pr.sort("score", descending=True)["nodeId"].to_list()]

        # Build local adjacency map for strictly INTERNAL edges
        adj = {}
        for row in df_edges.iter_rows(named=True):
            u, v = int(row["source"]), int(row["target"])
            w = row["weight"] if row["weight"] is not None else 1.0

            if u not in adj:
                adj[u] = {}
            if v not in adj:
                adj[v] = {}

            adj[u][v] = adj[u].get(v, 0.0) + w
            adj[v][u] = adj[v].get(u, 0.0) + w

        # Map global volumes
        volumes = {int(row["nodeId"]): row["volume"] for row in df_volumes.iter_rows(named=True)}

        S = set()
        vol_S = 0.0
        internal_edges_S = 0.0
        sweep_results = []

        # Iteratively add nodes and calculate conductance
        for i, node in enumerate(sorted_nodes):
            S.add(node)

            # 1. Add the node's true global database degree to the total volume
            vol_S += volumes.get(node, 0.0)

            # 2. Add up all the internal edges that connect this new node to existing nodes in S
            node_adj = adj.get(node, {})
            for neighbor, weight in node_adj.items():
                if neighbor in S:
                    # We only count this once here since we sweep node-by-node
                    internal_edges_S += weight

            # 3. Mathematical Cut = Total Volume of S minus (2 * Internal Edges of S)
            cut_S = vol_S - (2 * internal_edges_S)

            # Calculate Conductance
            conductance = (cut_S / vol_S) if vol_S > 0 else 1.0

            sweep_results.append(
                {
                    "k_size": i + 1,
                    "nodeId": node,
                    "cut": cut_S,
                    "volume": vol_S,
                    "conductance": conductance,
                }
            )

        return pl.DataFrame(sweep_results)


    def find_local_minimum_cluster(sweep_df):
        conds = sweep_df["conductance"].to_list()
        for i in range(1, len(conds) - 1):
            if conds[i] < conds[i - 1] and conds[i] < conds[i + 1]:
                k = sweep_df["k_size"][i]
                return sweep_df[:k]["nodeId"].to_list(), conds[i]
        # fallback: absolute minimum
        idx = sweep_df["conductance"].arg_min()
        k = sweep_df["k_size"][idx]
        return sweep_df[:k]["nodeId"].to_list(), conds[idx]

    return find_local_minimum_cluster, sweep_conductance


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # SCC
    """)
    return


@app.cell
def _(mo):
    # 5 largest scc communities
    mo.image("Images/largest_communities_scc.png")
    return


@app.cell
def _(df_scc, pl):
    components_with_multiple_nodes_scc: pl.DataFrame = (
        df_scc.group_by("componentId")
        .agg(pl.count("nodeId").alias("node_count"))
        .filter(pl.col("node_count") > 2)
    )

    components_with_multiple_nodes_scc: pl.DataFrame = components_with_multiple_nodes_scc.sort(
        "node_count", descending=True
    )
    components_with_multiple_nodes_scc
    return (components_with_multiple_nodes_scc,)


@app.cell
def _(
    components_with_multiple_nodes_scc: "pl.DataFrame",
    df_scc,
    get_communities_df,
    pl,
    top_n_communities: int,
):
    scc_communities_df: pl.DataFrame = get_communities_df(
        components_with_multiple_nodes_scc, top_n_communities, df_scc
    )
    scc_communities_df.head()
    return (scc_communities_df,)


@app.cell
def _(
    avg_percentage_same_bridge_for_all_communities,
    components_with_multiple_nodes_scc: "pl.DataFrame",
    scc_communities_df: "pl.DataFrame",
):
    avg_percentage_same_bridge_for_all_communities(
        scc_communities_df, components_with_multiple_nodes_scc
    )
    return


@app.cell
def _(
    components_with_multiple_nodes_scc: "pl.DataFrame",
    pl,
    scc_communities_df: "pl.DataFrame",
):
    # get how many times the biggest community appears in scc_communities_df
    com_id = components_with_multiple_nodes_scc.select("componentId").head(1).to_series()[0]
    scc_count: int = scc_communities_df.filter(pl.col("component_id") == com_id).height
    print(f"Component ID {com_id} appears {scc_count} times in scc_communities_df.")
    return


@app.cell
def _(
    components_with_multiple_nodes_scc: "pl.DataFrame",
    plot_total_transaction_volume_vs_community_size,
    plt,
    scc_communities_df: "pl.DataFrame",
    top_n_communities: int,
):
    total_transaction_volume_per_community_size_scc = plot_total_transaction_volume_vs_community_size(
        scc_communities_df,
        components_with_multiple_nodes_scc,
        top_n_communities,
        "SCC",
    )
    plt.show()
    return (total_transaction_volume_per_community_size_scc,)


@app.cell
def _(total_transaction_volume_per_community_size_scc):
    total_transaction_volume_per_community_size_scc.sort("total_amount_usd", descending=True)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Page Rank Analysis
    """)
    return


@app.cell
def _(df_scc, driver, gds, mo, neo4j, pl, scc_communities_df: "pl.DataFrame"):
    dfs_pageRanks: list[pl.DataFrame] = []
    dfs_edges: list[pl.DataFrame] = []
    dfs_volumes: list[pl.DataFrame] = []
    with mo.status.progress_bar(total=len(scc_communities_df["component_id"].unique())) as bar:
        for scc_community in scc_communities_df["component_id"].unique():
            gds.run_cypher("CALL gds.graph.drop('scc_community', false) YIELD graphName")
            gds.run_cypher("CALL gds.graph.drop('scc_neighborhood', false) YIELD graphName")

            node_ids = (
                df_scc.filter(pl.col("componentId") == scc_community)
                .select("nodeId")
                .to_series()
                .to_list()
            )

            # Project the SCC and 1-hop neighbors
            gds_scc_community, _ = gds.graph.cypher.project(
                """
                // 1. Get SCC nodes and their 1-hop neighbors (undirected)
                MATCH (s:User) WHERE id(s) IN $node_ids
                OPTIONAL MATCH (s)-[:SENT]-(neighbor:User)
                WITH collect(DISTINCT id(s)) + collect(DISTINCT id(neighbor)) AS mixed_ids
                UNWIND mixed_ids AS n_id
                WITH collect(DISTINCT n_id) AS neighborhood_ids

                // 2. Project connections within this expanded neighborhood
                MATCH (n:User)-[rel:SENT]->(m:User)
                WHERE id(n) IN neighborhood_ids AND id(m) IN neighborhood_ids

                RETURN gds.graph.project($graph_name, n, m, {
                    sourceNodeLabels: $label,
                    targetNodeLabels: $label,
                    relationshipType: $rel_type,
                    relationshipProperties: rel { . amount_usd_log }
                })
                """,
                graph_name="scc_neighborhood",
                label="User",
                rel_type="SENT",
                node_ids=node_ids,
            )

            # Run PageRank specifically seeded from the core SCC nodes
            df_page_rank_scc_community = pl.from_pandas(
                gds.pageRank.stream(
                    gds_scc_community,
                    maxIterations=100,
                    dampingFactor=0.85,
                    sourceNodes=node_ids,  # Seed the diffusion from the SCC core!
                    relationshipWeightProperty="amount_usd_log",
                )
            )

            # 1. Get ONLY the internal edges
            df_edges = pl.from_pandas(
                driver.execute_query(
                    """
                    MATCH (n:User)-[r:SENT]->(m:User)
                    WHERE id(n) IN $neighborhood_ids AND id(m) IN $neighborhood_ids
                    RETURN id(n) AS source, id(m) AS target, r.amount_usd_log AS weight
                    """,
                    neighborhood_ids=df_page_rank_scc_community["nodeId"].to_list(),
                    result_transformer_=neo4j.Result.to_df,
                )
            )

            # 2. Get the GLOBAL volume (degree) for each node
            df_volumes = pl.from_pandas(
                driver.execute_query(
                    """
                    MATCH (n:User)-[r:SENT]-()
                    WHERE id(n) IN $neighborhood_ids
                    RETURN id(n) AS nodeId, sum(coalesce(r.amount_usd_log, 1.0)) AS volume
                    """,
                    neighborhood_ids=df_page_rank_scc_community["nodeId"].to_list(),
                    result_transformer_=neo4j.Result.to_df,
                )
            )

            dfs_pageRanks.append(df_page_rank_scc_community)
            dfs_edges.append(df_edges)
            dfs_volumes.append(df_volumes)

            bar.update()


    dfs_pageRanks[0]
    return dfs_edges, dfs_pageRanks, dfs_volumes


@app.cell
def _(
    dfs_edges: "list[pl.DataFrame]",
    dfs_pageRanks: "list[pl.DataFrame]",
    dfs_volumes: "list[pl.DataFrame]",
    np,
    plt,
    sweep_conductance,
):
    plt.figure(figsize=(10, 6))

    # Define a common percentage axis (0 to 1.0)
    common_pct = np.linspace(0, 1, 100)
    interpolated_conductances = []

    for i in range(len(dfs_pageRanks)):
        df_sweep = sweep_conductance(dfs_pageRanks[i], dfs_edges[i], dfs_volumes[i])

        max_k = df_sweep["k_size"].max()
        if isinstance(max_k, (int, float)) and max_k > 0:
            # Convert k_size to a percentage (0.0 to 1.0)
            pct_nodes = df_sweep["k_size"].to_numpy() / max_k
            conductance = df_sweep["conductance"].to_numpy()

            # Interpolate this community's conductance onto the common percentage axis
            interp_cond = np.interp(common_pct, pct_nodes, conductance)
            interpolated_conductances.append(interp_cond)

    if interpolated_conductances:
        # Calculate mean and standard deviation
        mean_conductance = np.mean(interpolated_conductances, axis=0)
        std_conductance = np.std(interpolated_conductances, axis=0)

        # Plot average line and standard deviation shading
        plt.plot(
            common_pct * 100, mean_conductance, label="Average Conductance", color="blue", linewidth=2
        )
        plt.fill_between(
            common_pct * 100,
            np.clip(mean_conductance - std_conductance, 0, 1),  # Conductance doesn't go below 0
            np.clip(mean_conductance + std_conductance, 0, 1),  # or above 1.0
            color="blue",
            alpha=0.2,
            label="+-1 Std Dev",
        )

    plt.xlabel("Percentage of Nodes in Cluster (%)")
    plt.ylabel("Average Conductance (Lower = Better defined)")
    plt.grid(True, which="both", ls="--", lw=0.5)
    plt.legend()
    plt.tight_layout()
    plt.savefig("Images/average_conductance_sweep_profile_scc.svg", dpi=300)

    plt.show()
    return


@app.cell
def _(
    dfs_edges: "list[pl.DataFrame]",
    dfs_pageRanks: "list[pl.DataFrame]",
    dfs_volumes: "list[pl.DataFrame]",
    find_local_minimum_cluster,
    pl,
    scc_communities_df: "pl.DataFrame",
    sweep_conductance,
):
    optimal_clusters_data = []

    # Assuming the order of dfs_pageRanks matches the unique component IDs
    scc_ids = scc_communities_df["component_id"].unique().to_list()

    for ind, scc_id in enumerate(scc_ids[: len(dfs_pageRanks)]):
        # 1. Regenerate the sweep for this specific community
        df_sweep_1 = sweep_conductance(dfs_pageRanks[ind], dfs_edges[ind], dfs_volumes[ind])

        # 2. Use Fan Chung's method to find the local minimum cut
        cluster_nodes, min_cond = find_local_minimum_cluster(df_sweep_1)

        # 3. Store the metrics
        optimal_clusters_data.append(
            {
                "original_scc_id": scc_id,
                "neighborhood_size": len(dfs_pageRanks[ind]),  # Total nodes considered in the PPR
                "optimal_cluster_size": len(
                    cluster_nodes
                ),  # The size of the graph AT the local minimum
                "optimal_conductance": round(min_cond, 4),  # The actual conductance score
                "optimal_node_ids": cluster_nodes,  # The final list of wallets in the fraud ring
            }
        )

    # Create a dataframe
    df_optimal_clusters = pl.DataFrame(optimal_clusters_data)

    # Sort by the best lowest conductance to see the tightest communities first
    df_optimal_clusters = df_optimal_clusters.sort("optimal_conductance")

    df_optimal_clusters
    return (df_optimal_clusters,)


@app.cell
def _(df_optimal_clusters, pl, threshold: float):
    # 1. Aggregate Statistics
    median_conductance = df_optimal_clusters["optimal_conductance"].median()
    print(f"Median Optimal Conductance: {median_conductance}")

    # 2. Compare Sizes (Calculate how many nodes the PageRank sweep pruned)
    df_optimal_clusters_mod = df_optimal_clusters.with_columns(
        (pl.col("neighborhood_size") - pl.col("optimal_cluster_size")).alias("nodes_pruned")
    )
    avg_pruned = df_optimal_clusters_mod["nodes_pruned"].mean()
    print(f"Average nodes pruned from 1-hop neighborhood: {avg_pruned:.2f}")

    # 3. Filter for High-Confidence Inflation Communities
    high_confidence_clusters = df_optimal_clusters.filter(pl.col("optimal_conductance") < threshold)
    print(
        f"Number of high-confidence clusters (conductance < {threshold}):"
        f"{len(high_confidence_clusters)}"
    )
    return (high_confidence_clusters,)


@app.cell
def _(df_optimal_clusters, plt, threshold: float):
    # 4. Scatter Plot: Size vs. Conductance
    plt.figure(figsize=(10, 6))
    plt.scatter(
        df_optimal_clusters["optimal_cluster_size"],
        df_optimal_clusters["optimal_conductance"],
        alpha=0.7,
        color="purple",
        edgecolors="k",
    )
    plt.xlim(0, 200)  # to limit a 700 outlier that skews the plot
    plt.axhline(
        threshold, color="red", linestyle="--", label=f"High-Confidence Threshold (< {threshold})"
    )
    plt.xlabel("Number of Nodes in Optimal Cluster")
    plt.ylabel("Optimal Conductance (Lower = Better)")
    plt.legend()
    plt.grid(True, ls="--", alpha=0.5)
    plt.tight_layout()
    plt.savefig("Images/optimal_clusters_distribution_scc.svg", dpi=300)
    plt.show()
    return


@app.cell
def _(high_confidence_clusters):
    high_confidence_clusters
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Local expansion/ Seed-node analysis
    """)
    return


@app.cell
def _(
    df_scc,
    driver,
    find_local_minimum_cluster,
    gds,
    mo,
    neo4j,
    os,
    pl,
    scc_communities_df: "pl.DataFrame",
    sweep_conductance,
):
    # SCC-only local expansion / seed-node analysis
    # Uses transaction volume + degree to rank suspicious seeds inside each SCC.


    def get_seed_candidates_for_component(
        component_id: int,
        top_k: int = 10,
    ) -> pl.DataFrame:
        node_ids = (
            df_scc.filter(pl.col("componentId") == component_id).select("nodeId").to_series().to_list()
        )

        result = driver.execute_query(
            """
            MATCH (n:User)-[r:SENT]->()
            WHERE id(n) IN $node_ids
            WITH
                n,
                count(r) AS out_deg,
                sum(coalesce(r.amount_usd, 0.0)) AS total_volume_usd,
                count { (m)-[:SENT]->(n) } AS in_deg
            RETURN
                id(n) AS nodeId,
                (out_deg + in_deg) AS degree,
                total_volume_usd,
                (out_deg + in_deg) + log10(total_volume_usd + 1.0) AS seed_score
            ORDER BY seed_score DESC
            LIMIT $top_k
            """,
            node_ids=node_ids,
            top_k=top_k,
            result_transformer_=neo4j.Result.to_df,
        )

        return pl.from_pandas(result)


    def run_local_expansion_for_seed(
        seed_node_id: int,
        max_iterations: int = 100,
        damping_factor: float = 0.85,
    ) -> dict:
        # Drop any previous temporary graph
        gds.run_cypher("CALL gds.graph.drop('seed_local', false) YIELD graphName")

        # 1) Project the seed + its 1-hop neighborhood
        gds_seed_local, _ = gds.graph.cypher.project(
            """
            MATCH (s:User) WHERE id(s) = $seed_node_id
            OPTIONAL MATCH (s)-[r1:SENT]->(n1:User)
            OPTIONAL MATCH (n2:User)-[r2:SENT]->(s)
            WITH collect(DISTINCT id(s))
                 + collect(DISTINCT id(n1))
                 + collect(DISTINCT id(n2)) AS mixed_ids
            UNWIND mixed_ids AS n_id
            WITH collect(DISTINCT n_id) AS neighborhood_ids

            MATCH (n:User)-[rel:SENT]->(m:User)
            WHERE id(n) IN neighborhood_ids AND id(m) IN neighborhood_ids
            RETURN gds.graph.project($graph_name, n, m, {
                sourceNodeLabels: $label,
                targetNodeLabels: $label,
                relationshipType: $rel_type,
                relationshipProperties: rel { . amount_usd }
            })
            """,
            graph_name="seed_local",
            label="User",
            rel_type="SENT",
            seed_node_id=seed_node_id,
        )

        # 2) Run PageRank seeded from the suspicious node
        df_pr = pl.from_pandas(
            gds.pageRank.stream(
                gds_seed_local,
                maxIterations=max_iterations,
                dampingFactor=damping_factor,
                sourceNodes=[seed_node_id],
                relationshipWeightProperty="amount_usd",
            )
        )

        # 3) Internal edges inside this local neighborhood
        df_edges = pl.from_pandas(
            driver.execute_query(
                """
                MATCH (n:User)-[r:SENT]->(m:User)
                WHERE id(n) IN $node_ids AND id(m) IN $node_ids
                RETURN id(n) AS source, id(m) AS target, r.amount_usd AS weight
                """,
                node_ids=df_pr["nodeId"].to_list(),
                result_transformer_=neo4j.Result.to_df,
            )
        )

        # 4) Global volume (weighted degree) for the local neighborhood
        df_volumes = pl.from_pandas(
            driver.execute_query(
                """
                MATCH (n:User)-[r:SENT]-()
                WHERE id(n) IN $node_ids
                RETURN id(n) AS nodeId, sum(coalesce(r.amount_usd, 1.0)) AS volume
                """,
                node_ids=df_pr["nodeId"].to_list(),
                result_transformer_=neo4j.Result.to_df,
            )
        )

        # 5) Conductance sweep and local minimum
        df_sweep = sweep_conductance(df_pr, df_edges, df_volumes)
        cluster_nodes, min_cond = find_local_minimum_cluster(df_sweep)

        return {
            "seed_node_id": seed_node_id,
            "neighborhood_size": len(df_pr),
            "optimal_cluster_size": len(cluster_nodes),
            "optimal_conductance": round(float(min_cond), 4),
            "optimal_node_ids": cluster_nodes,
            "sweep_df": df_sweep,
        }


    # Run it for the top SCC communities and their top-ranked seeds
    seed_analysis = []

    if os.path.exists("Datasets/seed_analysis_scc.json"):
        df_seed_analysis = pl.read_json("Datasets/seed_analysis_scc.json")
        print("Loaded existing seed analysis from JSON.")
    else:
        # Keep this small at first to avoid a very long run
        with mo.status.progress_bar(total=len(scc_communities_df["component_id"].unique())) as bar10:
            for component_id in scc_communities_df["component_id"].unique().to_list():
                seed_candidates = get_seed_candidates_for_component(int(component_id), top_k=8)

                for row in seed_candidates.iter_rows(named=True):
                    result = run_local_expansion_for_seed(int(row["nodeId"]))
                    seed_analysis.append(
                        {
                            "scc_component_id": int(component_id),
                            "seed_node_id": int(row["nodeId"]),
                            "seed_degree": int(row["degree"]),
                            "seed_total_volume_usd": float(row["total_volume_usd"]),
                            "seed_score": float(row["seed_score"]),
                            "neighborhood_size": int(result["neighborhood_size"]),
                            "optimal_cluster_size": int(result["optimal_cluster_size"]),
                            "optimal_conductance": float(result["optimal_conductance"]),
                            "optimal_node_ids": result["optimal_node_ids"],
                        }
                    )
                bar10.update()

        df_seed_analysis = pl.DataFrame(seed_analysis).sort("optimal_conductance")
    df_seed_analysis
    return (df_seed_analysis,)


@app.cell
def _(df_seed_analysis):
    # save df_seed_analysis (has nested data) to a json file
    df_seed_analysis.write_json("Datasets/seed_analysis_scc.json")
    return


@app.cell
def _(df_seed_analysis, pl):
    # Summary of the local expansion run
    df_seed_analysis.select(
        pl.col("scc_component_id"),
        pl.col("seed_node_id"),
        pl.col("seed_degree"),
        pl.col("seed_total_volume_usd"),
        pl.col("optimal_conductance"),
        pl.col("optimal_cluster_size"),
    )
    return


@app.cell
def _(df_seed_analysis, pl, threshold: float):
    # Top most promising local seeds (lowest conductance)
    df_seed_analysis.filter(pl.col("optimal_conductance") < threshold).sort("optimal_conductance")
    return


@app.cell
def _(df_seed_analysis, pl, threshold: float):
    df_seed_analysis_formatted = df_seed_analysis.with_columns(
        (pl.col("neighborhood_size") - pl.col("optimal_cluster_size")).alias("nodes_pruned"),
        pl.col("seed_total_volume_usd").fill_null(0.0).alias("seed_total_volume_usd"),
    )

    df_seed_analysis_filtered = df_seed_analysis.filter(
        pl.col("optimal_conductance") < threshold
    )
    return (df_seed_analysis_formatted,)


@app.cell
def _(df_seed_analysis_formatted, plt, threshold: float):
    # 1) Conductance distribution (all seeds)
    plt.figure(figsize=(10, 6))
    plt.hist(
        df_seed_analysis_formatted["optimal_conductance"].to_numpy(),
        bins=40,
        color="tab:blue",
        alpha=0.7,
        edgecolor="black",
    )
    plt.axvline(
        threshold,
        color="red",
        linestyle="--",
        linewidth=2,
        label=f"Threshold = {threshold}",
    )
    plt.xlabel("Optimal Conductance")
    plt.ylabel("Number of Seed Expansions")
    # plt.title("SCC seed expansion: conductance distribution")
    plt.legend()
    plt.grid(True, ls="--", alpha=0.4)
    plt.tight_layout()
    plt.savefig("Images/scc_seed_conductance_distribution.svg")
    plt.show()
    return


@app.cell
def _(df_seed_analysis_formatted, plt, threshold: float):
    # 2) Scatter: cluster size vs conductance
    # color = seed total transaction volume (larger = more suspicious-looking)
    plt.figure(figsize=(10, 6))
    plt.scatter(
        df_seed_analysis_formatted["optimal_cluster_size"].to_numpy(),
        df_seed_analysis_formatted["optimal_conductance"].to_numpy(),
        c=df_seed_analysis_formatted["seed_total_volume_usd"].to_numpy(),
        cmap="viridis",
        alpha=0.75,
        edgecolors="k",
        s=45,
    )
    plt.axhline(
        threshold,
        color="red",
        linestyle="--",
        linewidth=2,
        label=f"High-confidence threshold (< {threshold})",
    )
    plt.xlabel("Optimal Cluster Size")
    plt.ylabel("Optimal Conductance")
    plt.title("SCC seed expansion: cluster size vs conductance")
    plt.colorbar(label="Seed total volume (USD)")
    plt.legend()
    plt.grid(True, ls="--", alpha=0.4)
    plt.tight_layout()
    plt.savefig("Images/scc_seed_size_vs_conductance.svg", dpi=300)
    plt.show()
    return


@app.cell
def _(df_seed_analysis_formatted, pl, plt):
    # 4) Top 20 seeds by seed_score (most suspicious by degree + volume)
    top_seeds = (
        df_seed_analysis_formatted.sort("seed_score", descending=True)
        .head(20)
        .with_columns(
            pl.col("seed_score").round(4).alias("seed_score_rounded")
        )
    )

    plt.figure(figsize=(12, 6))
    plt.bar(
        top_seeds["seed_node_id"].cast(pl.Utf8).to_list(),
        top_seeds["seed_score"].to_list(),
        color="tab:green",
        alpha=0.8,
    )
    plt.xticks(rotation=45, ha="right")
    plt.xlabel("Seed node id")
    plt.ylabel("Seed score")
    plt.title("Top 20 SCC seed nodes by degree + volume score")
    plt.grid(True, axis="y", ls="--", alpha=0.4)
    plt.tight_layout()
    plt.savefig("Images/scc_seed_top20_score_bar.svg", dpi=300)
    plt.show()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # WCC
    """)
    return


@app.cell
def _(df_wcc, pl):
    components_with_multiple_nodes_wcc: pl.DataFrame = (
        df_wcc.group_by("componentId")
        .agg(pl.count("nodeId").alias("node_count"))
        .filter(pl.col("node_count") > 2)
        .filter(pl.col("node_count") < 5000)
    )

    components_with_multiple_nodes_wcc: pl.DataFrame = components_with_multiple_nodes_wcc.sort(
        "node_count", descending=True
    )
    components_with_multiple_nodes_wcc
    return (components_with_multiple_nodes_wcc,)


@app.cell
def _(
    components_with_multiple_nodes_wcc: "pl.DataFrame",
    df_wcc,
    get_communities_df,
    pl,
    top_n_communities: int,
):
    wcc_communities_df: pl.DataFrame = get_communities_df(
        components_with_multiple_nodes_wcc, top_n_communities, df_wcc
    )
    wcc_communities_df.head()
    return (wcc_communities_df,)


@app.cell
def _(
    avg_percentage_same_bridge_for_all_communities,
    components_with_multiple_nodes_wcc: "pl.DataFrame",
    wcc_communities_df: "pl.DataFrame",
):
    avg_percentage_same_bridge_for_all_communities(
        wcc_communities_df, components_with_multiple_nodes_wcc
    )
    return


@app.cell
def _(
    components_with_multiple_nodes_wcc: "pl.DataFrame",
    pl,
    wcc_communities_df: "pl.DataFrame",
):
    # get how many times the biggest community appears in scc_communities_df
    com_id_wcc = components_with_multiple_nodes_wcc.select("componentId").head(1).to_series()[0]
    wcc_count: int = wcc_communities_df.filter(pl.col("component_id") == com_id_wcc).height
    print(f"Component ID {com_id_wcc} appears {wcc_count} times in wcc_communities_df.")
    return


@app.cell
def _(
    components_with_multiple_nodes_wcc: "pl.DataFrame",
    plot_total_transaction_volume_vs_community_size,
    plt,
    top_n_communities: int,
    wcc_communities_df: "pl.DataFrame",
):
    total_transaction_volume_per_community_size_wcc = plot_total_transaction_volume_vs_community_size(
        wcc_communities_df,
        components_with_multiple_nodes_wcc,
        top_n_communities,
        "WCC",
    )
    plt.show()
    return (total_transaction_volume_per_community_size_wcc,)


@app.cell
def _(total_transaction_volume_per_community_size_wcc):
    total_transaction_volume_per_community_size_wcc.sort("total_amount_usd", descending=True)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Page Rank Analysis
    """)
    return


@app.cell
def _(df_wcc, driver, gds, mo, neo4j, pl, wcc_communities_df: "pl.DataFrame"):
    dfs_pageRanks_wcc: list[pl.DataFrame] = []
    dfs_edges_wcc: list[pl.DataFrame] = []
    dfs_volumes_wcc: list[pl.DataFrame] = []
    with mo.status.progress_bar(total=len(wcc_communities_df["component_id"].unique())) as bar_wcc:
        for wcc_community in wcc_communities_df["component_id"].unique():
            gds.run_cypher("CALL gds.graph.drop('wcc_community', false) YIELD graphName")
            gds.run_cypher("CALL gds.graph.drop('wcc_neighborhood', false) YIELD graphName")

            node_ids_wcc = (
                df_wcc.filter(pl.col("componentId") == wcc_community)
                .select("nodeId")
                .to_series()
                .to_list()
            )

            # Project the WCC and 1-hop neighbors
            gds_wcc_community, _ = gds.graph.cypher.project(
                """
                // 1. Get WCC nodes and their 1-hop neighbors (undirected)
                MATCH (s:User) WHERE id(s) IN $node_ids
                OPTIONAL MATCH (s)-[:SENT]-(neighbor:User)
                WITH collect(DISTINCT id(s)) + collect(DISTINCT id(neighbor)) AS mixed_ids
                UNWIND mixed_ids AS n_id
                WITH collect(DISTINCT n_id) AS neighborhood_ids

                // 2. Project connections within this expanded neighborhood
                MATCH (n:User)-[rel:SENT]->(m:User)
                WHERE id(n) IN neighborhood_ids AND id(m) IN neighborhood_ids

                RETURN gds.graph.project($graph_name, n, m, {
                    sourceNodeLabels: $label,
                    targetNodeLabels: $label,
                    relationshipType: $rel_type,
                    relationshipProperties: rel { . amount_usd_log }
                })
                """,
                graph_name="wcc_neighborhood",
                label="User",
                rel_type="SENT",
                node_ids=node_ids_wcc,
            )

            # Run PageRank specifically seeded from the core WCC nodes
            df_page_rank_wcc_community = pl.from_pandas(
                gds.pageRank.stream(
                    gds_wcc_community,
                    maxIterations=100,
                    dampingFactor=0.85,
                    sourceNodes=node_ids_wcc,  # Seed the diffusion from the WCC core!
                    relationshipWeightProperty="amount_usd_log",
                )
            )

            # 1. Get ONLY the internal edges
            df_edges_wcc = pl.from_pandas(
                driver.execute_query(
                    """
                    MATCH (n:User)-[r:SENT]->(m:User)
                    WHERE id(n) IN $neighborhood_ids AND id(m) IN $neighborhood_ids
                    RETURN id(n) AS source, id(m) AS target, r.amount_usd_log AS weight
                    """,
                    neighborhood_ids=df_page_rank_wcc_community["nodeId"].to_list(),
                    result_transformer_=neo4j.Result.to_df,
                )
            )

            # 2. Get the GLOBAL volume (degree) for each node
            df_volumes_wcc = pl.from_pandas(
                driver.execute_query(
                    """
                    MATCH (n:User)-[r:SENT]-()
                    WHERE id(n) IN $neighborhood_ids
                    RETURN id(n) AS nodeId, sum(coalesce(r.amount_usd_log, 1.0)) AS volume
                    """,
                    neighborhood_ids=df_page_rank_wcc_community["nodeId"].to_list(),
                    result_transformer_=neo4j.Result.to_df,
                )
            )

            dfs_pageRanks_wcc.append(df_page_rank_wcc_community)
            dfs_edges_wcc.append(df_edges_wcc)
            dfs_volumes_wcc.append(df_volumes_wcc)

            bar_wcc.update()


    dfs_pageRanks_wcc[0]
    return dfs_edges_wcc, dfs_pageRanks_wcc, dfs_volumes_wcc


@app.cell
def _(
    dfs_edges_wcc: "list[pl.DataFrame]",
    dfs_pageRanks_wcc: "list[pl.DataFrame]",
    dfs_volumes_wcc: "list[pl.DataFrame]",
    np,
    plt,
    sweep_conductance,
):
    plt.figure(figsize=(10, 6))

    # Define a common percentage axis (0 to 1.0)
    common_pct_wcc = np.linspace(0, 1, 100)
    interpolated_conductances_wcc = []

    for i_wcc in range(len(dfs_pageRanks_wcc)):
        df_sweep_wcc = sweep_conductance(
            dfs_pageRanks_wcc[i_wcc], dfs_edges_wcc[i_wcc], dfs_volumes_wcc[i_wcc]
        )

        max_k_wcc = df_sweep_wcc["k_size"].max()
        if isinstance(max_k_wcc, (int, float)) and max_k_wcc > 0:
            # Convert k_size to a percentage (0.0 to 1.0)
            pct_nodes_wcc = df_sweep_wcc["k_size"].to_numpy() / max_k_wcc
            conductance_wcc = df_sweep_wcc["conductance"].to_numpy()

            # Interpolate this community's conductance onto the common percentage axis
            interp_cond_wcc = np.interp(common_pct_wcc, pct_nodes_wcc, conductance_wcc)
            interpolated_conductances_wcc.append(interp_cond_wcc)

    if interpolated_conductances_wcc:
        # Calculate mean and standard deviation
        mean_conductance_wcc = np.mean(interpolated_conductances_wcc, axis=0)
        std_conductance_wcc = np.std(interpolated_conductances_wcc, axis=0)

        # Plot average line and standard deviation shading
        plt.plot(
            common_pct_wcc * 100,
            mean_conductance_wcc,
            label="Average Conductance",
            color="blue",
            linewidth=2,
        )
        plt.fill_between(
            common_pct_wcc * 100,
            np.clip(mean_conductance_wcc - std_conductance_wcc, 0, 1),  # Conductance doesn't go below 0
            np.clip(mean_conductance_wcc + std_conductance_wcc, 0, 1),  # or above 1.0
            color="blue",
            alpha=0.2,
            label="+-1 Std Dev",
        )

    plt.xlabel("Percentage of Nodes in Cluster (%)")
    plt.ylabel("Average Conductance (Lower = Better defined)")
    plt.grid(True, which="both", ls="--", lw=0.5)
    plt.legend()
    plt.tight_layout()
    plt.savefig("Images/average_conductance_sweep_profile_wcc.png", dpi=300)

    plt.show()
    return


@app.cell
def _(
    dfs_edges_wcc: "list[pl.DataFrame]",
    dfs_pageRanks_wcc: "list[pl.DataFrame]",
    dfs_volumes_wcc: "list[pl.DataFrame]",
    find_local_minimum_cluster,
    pl,
    scc_communities_df: "pl.DataFrame",
    sweep_conductance,
):
    optimal_clusters_data_wcc = []

    # Assuming the order of dfs_pageRanks matches the unique component IDs
    wcc_ids = scc_communities_df["component_id"].unique().to_list()

    for ind_wcc, wcc_id in enumerate(wcc_ids[: len(dfs_pageRanks_wcc)]):
        # 1. Regenerate the sweep for this specific community
        df_sweep_1_wcc = sweep_conductance(
            dfs_pageRanks_wcc[ind_wcc], dfs_edges_wcc[ind_wcc], dfs_volumes_wcc[ind_wcc]
        )

        # 2. Use Fan Chung's method to find the local minimum cut
        cluster_nodes_wcc, min_cond_wcc = find_local_minimum_cluster(df_sweep_1_wcc)

        # 3. Store the metrics
        optimal_clusters_data_wcc.append(
            {
                "original_wcc_id": wcc_id,
                "neighborhood_size": len(
                    dfs_pageRanks_wcc[ind_wcc]
                ),  # Total nodes considered in the PPR
                "optimal_cluster_size": len(
                    cluster_nodes_wcc
                ),  # The size of the graph AT the local minimum
                "optimal_conductance": round(min_cond_wcc, 4),  # The actual conductance score
                "optimal_node_ids": cluster_nodes_wcc,  # The final list of wallets in the fraud ring
            }
        )

    # Create a dataframe
    df_optimal_clusters_wcc = pl.DataFrame(optimal_clusters_data_wcc)

    # Sort by the best lowest conductance to see the tightest communities first
    df_optimal_clusters_wcc = df_optimal_clusters_wcc.sort("optimal_conductance")

    df_optimal_clusters_wcc
    return (df_optimal_clusters_wcc,)


@app.cell
def _(df_optimal_clusters_wcc, pl, threshold: float):
    # 1. Aggregate Statistics
    median_conductance_wcc = df_optimal_clusters_wcc["optimal_conductance"].median()
    print(f"Median Optimal Conductance: {median_conductance_wcc}")

    # 2. Compare Sizes (Calculate how many nodes the PageRank sweep pruned)
    df_optimal_clusters_mod_wcc = df_optimal_clusters_wcc.with_columns(
        (pl.col("neighborhood_size") - pl.col("optimal_cluster_size")).alias("nodes_pruned")
    )
    avg_pruned_wcc = df_optimal_clusters_mod_wcc["nodes_pruned"].mean()
    print(f"Average nodes pruned from 1-hop neighborhood: {avg_pruned_wcc:.2f}")

    # 3. Filter for High-Confidence Inflation Communities
    high_confidence_clusters_wcc = df_optimal_clusters_wcc.filter(
        pl.col("optimal_conductance") < threshold
    )
    print(
        f"Number of high-confidence clusters (conductance < {threshold}):"
        f"{len(high_confidence_clusters_wcc)}"
    )
    return (high_confidence_clusters_wcc,)


@app.cell
def _(df_optimal_clusters_wcc, plt, threshold: float):
    # 4. Scatter Plot: Size vs. Conductance
    plt.figure(figsize=(10, 6))
    plt.scatter(
        df_optimal_clusters_wcc["optimal_cluster_size"],
        df_optimal_clusters_wcc["optimal_conductance"],
        alpha=0.7,
        color="purple",
        edgecolors="k",
    )
    plt.xlim(0, 200)  # to limit the window, there are more small communities
    plt.axhline(
        threshold, color="red", linestyle="--", label=f"High-Confidence Threshold (< {threshold})"
    )
    plt.xlabel("Number of Nodes in Optimal Cluster")
    plt.ylabel("Optimal Conductance (Lower = Better)")
    plt.legend()
    plt.grid(True, ls="--", alpha=0.5)
    plt.savefig("Images/optimal_clusters_distribution_wcc.png", dpi=300)
    plt.show()
    return


@app.cell
def _(high_confidence_clusters_wcc):
    high_confidence_clusters_wcc
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Louvain
    """)
    return


@app.cell
def _(df_louvain, pl):
    components_with_multiple_nodes_louvain: pl.DataFrame = (
        df_louvain.group_by("componentId")
        .agg(pl.count("nodeId").alias("node_count"))
        .filter(pl.col("node_count") > 2)
        .filter(pl.col("node_count") < 5000)
    )
    components_with_multiple_nodes_louvain: pl.DataFrame = components_with_multiple_nodes_louvain.sort(
        "node_count", descending=True
    )
    components_with_multiple_nodes_louvain
    return (components_with_multiple_nodes_louvain,)


@app.cell
def _(
    components_with_multiple_nodes_louvain: "pl.DataFrame",
    df_louvain,
    get_communities_df,
    pl,
    top_n_communities: int,
):
    louvain_communities_df: pl.DataFrame = get_communities_df(
        components_with_multiple_nodes_louvain, top_n_communities, df_louvain
    )
    louvain_communities_df.head()
    return (louvain_communities_df,)


@app.cell
def _(
    avg_percentage_same_bridge_for_all_communities,
    components_with_multiple_nodes_louvain: "pl.DataFrame",
    louvain_communities_df: "pl.DataFrame",
):
    avg_percentage_same_bridge_for_all_communities(
        louvain_communities_df, components_with_multiple_nodes_louvain
    )
    return


@app.cell
def _(
    components_with_multiple_nodes_louvain: "pl.DataFrame",
    louvain_communities_df: "pl.DataFrame",
    pl,
):
    # get how many times the biggest community appears in scc_communities_df
    com_id_louvain = components_with_multiple_nodes_louvain.select("componentId").head(1).to_series()[0]
    louvain_count: int = louvain_communities_df.filter(pl.col("component_id") == com_id_louvain).height
    print(f"Component ID {com_id_louvain} appears {louvain_count} times in louvain_communities_df.")
    return


@app.cell
def _(
    components_with_multiple_nodes_louvain: "pl.DataFrame",
    louvain_communities_df: "pl.DataFrame",
    plot_total_transaction_volume_vs_community_size,
    plt,
    top_n_communities: int,
):
    total_transaction_volume_per_community_size_louvain = (
        plot_total_transaction_volume_vs_community_size(
            louvain_communities_df,
            components_with_multiple_nodes_louvain,
            top_n_communities,
            "Louvain",
        )
    )
    plt.show()
    return (total_transaction_volume_per_community_size_louvain,)


@app.cell
def _(total_transaction_volume_per_community_size_louvain):
    total_transaction_volume_per_community_size_louvain.sort("total_amount_usd", descending=True)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Page Rank Analysis
    """)
    return


@app.cell
def _(
    df_louvain,
    driver,
    gds,
    louvain_communities_df: "pl.DataFrame",
    mo,
    neo4j,
    pl,
):
    dfs_pageRanks_louvain: list[pl.DataFrame] = []
    dfs_edges_louvain: list[pl.DataFrame] = []
    dfs_volumes_louvain: list[pl.DataFrame] = []
    with mo.status.progress_bar(
        total=len(louvain_communities_df["component_id"].unique())
    ) as bar_louvain:
        for louvain_community in louvain_communities_df["component_id"].unique():
            gds.run_cypher("CALL gds.graph.drop('louvain_community', false) YIELD graphName")
            gds.run_cypher("CALL gds.graph.drop('louvain_neighborhood', false) YIELD graphName")

            node_ids_louvain = (
                df_louvain.filter(pl.col("componentId") == louvain_community)
                .select("nodeId")
                .to_series()
                .to_list()
            )

            # Project the WCC and 1-hop neighbors
            gds_louvain_community, _ = gds.graph.cypher.project(
                """
                // 1. Get Louvain nodes and their 1-hop neighbors
                MATCH (s:User) WHERE id(s) IN $node_ids
                OPTIONAL MATCH (s)-[:SENT]-(neighbor:User)
                WITH collect(DISTINCT id(s)) + collect(DISTINCT id(neighbor)) AS mixed_ids
                UNWIND mixed_ids AS n_id
                WITH collect(DISTINCT n_id) AS neighborhood_ids

                // 2. Project connections within this expanded neighborhood
                MATCH (n:User)-[rel:SENT]->(m:User)
                WHERE id(n) IN neighborhood_ids AND id(m) IN neighborhood_ids

                RETURN gds.graph.project($graph_name, n, m, {
                    sourceNodeLabels: $label,
                    targetNodeLabels: $label,
                    relationshipType: $rel_type,
                    relationshipProperties: rel { . amount_usd_log }
                })
                """,
                graph_name="louvain_neighborhood",
                label="User",
                rel_type="SENT",
                node_ids=node_ids_louvain,
            )

            # Run PageRank specifically seeded from the core Louvain nodes
            df_page_rank_louvain_community = pl.from_pandas(
                gds.pageRank.stream(
                    gds_louvain_community,
                    maxIterations=100,
                    dampingFactor=0.85,
                    sourceNodes=node_ids_louvain,  # Seed the diffusion from the Louvain core!
                    relationshipWeightProperty="amount_usd_log",
                )
            )

            # 1. Get ONLY the internal edges
            df_edges_louvain = pl.from_pandas(
                driver.execute_query(
                    """
                    MATCH (n:User)-[r:SENT]->(m:User)
                    WHERE id(n) IN $neighborhood_ids AND id(m) IN $neighborhood_ids
                    RETURN id(n) AS source, id(m) AS target, r.amount_usd_log AS weight
                    """,
                    neighborhood_ids=df_page_rank_louvain_community["nodeId"].to_list(),
                    result_transformer_=neo4j.Result.to_df,
                )
            )

            # 2. Get the GLOBAL volume (degree) for each node
            df_volumes_louvain = pl.from_pandas(
                driver.execute_query(
                    """
                    MATCH (n:User)-[r:SENT]-()
                    WHERE id(n) IN $neighborhood_ids
                    RETURN id(n) AS nodeId, sum(coalesce(r.amount_usd_log, 1.0)) AS volume
                    """,
                    neighborhood_ids=df_page_rank_louvain_community["nodeId"].to_list(),
                    result_transformer_=neo4j.Result.to_df,
                )
            )

            dfs_pageRanks_louvain.append(df_page_rank_louvain_community)
            dfs_edges_louvain.append(df_edges_louvain)
            dfs_volumes_louvain.append(df_volumes_louvain)

            bar_louvain.update()


    dfs_pageRanks_louvain[0]
    return dfs_edges_louvain, dfs_pageRanks_louvain, dfs_volumes_louvain


@app.cell
def _(
    dfs_edges_louvain: "list[pl.DataFrame]",
    dfs_pageRanks_louvain: "list[pl.DataFrame]",
    dfs_volumes_louvain: "list[pl.DataFrame]",
    np,
    plt,
    sweep_conductance,
):
    plt.figure(figsize=(10, 6))

    # Define a common percentage axis (0 to 1.0)
    common_pct_louvain = np.linspace(0, 1, 100)
    interpolated_conductances_louvain = []

    for i_louvain in range(len(dfs_pageRanks_louvain)):
        df_sweep_louvain = sweep_conductance(
            dfs_pageRanks_louvain[i_louvain],
            dfs_edges_louvain[i_louvain],
            dfs_volumes_louvain[i_louvain],
        )

        max_k_louvain = df_sweep_louvain["k_size"].max()
        if isinstance(max_k_louvain, (int, float)) and max_k_louvain > 0:
            # Convert k_size to a percentage (0.0 to 1.0)
            pct_nodes_louvain = df_sweep_louvain["k_size"].to_numpy() / max_k_louvain
            conductance_louvain = df_sweep_louvain["conductance"].to_numpy()

            # Interpolate this community's conductance onto the common percentage axis
            interp_cond_louvain = np.interp(common_pct_louvain, pct_nodes_louvain, conductance_louvain)
            interpolated_conductances_louvain.append(interp_cond_louvain)

    if interpolated_conductances_louvain:
        # Calculate mean and standard deviation
        mean_conductance_louvain = np.mean(interpolated_conductances_louvain, axis=0)
        std_conductance_louvain = np.std(interpolated_conductances_louvain, axis=0)

        # Plot average line and standard deviation shading
        plt.plot(
            common_pct_louvain * 100,
            mean_conductance_louvain,
            label="Average Conductance",
            color="blue",
            linewidth=2,
        )
        plt.fill_between(
            common_pct_louvain * 100,
            np.clip(mean_conductance_louvain - std_conductance_louvain, 0, 1),  # Conductance never < 0
            np.clip(mean_conductance_louvain + std_conductance_louvain, 0, 1),  # or above 1.0
            color="blue",
            alpha=0.2,
            label="+-1 Std Dev",
        )

    plt.xlabel("Percentage of Nodes in Cluster (%)")
    plt.ylabel("Average Conductance (Lower = Better defined)")
    plt.grid(True, which="both", ls="--", lw=0.5)
    plt.legend()
    plt.tight_layout()
    plt.savefig("Images/average_conductance_sweep_profile_louvain.png", dpi=300)

    plt.show()
    return


@app.cell
def _(
    dfs_edges_louvain: "list[pl.DataFrame]",
    dfs_pageRanks_louvain: "list[pl.DataFrame]",
    dfs_volumes_louvain: "list[pl.DataFrame]",
    find_local_minimum_cluster,
    louvain_communities_df: "pl.DataFrame",
    pl,
    sweep_conductance,
):
    optimal_clusters_data_louvain = []

    # Assuming the order of dfs_pageRanks matches the unique component IDs
    louvain_ids = louvain_communities_df["component_id"].unique().to_list()

    for ind_louvain, louvain_id in enumerate(louvain_ids[: len(dfs_pageRanks_louvain)]):
        # 1. Regenerate the sweep for this specific community
        df_sweep_1_louvain = sweep_conductance(
            dfs_pageRanks_louvain[ind_louvain],
            dfs_edges_louvain[ind_louvain],
            dfs_volumes_louvain[ind_louvain],
        )

        # 2. Use Fan Chung's method to find the local minimum cut
        cluster_nodes_louvain, min_cond_louvain = find_local_minimum_cluster(df_sweep_1_louvain)

        # 3. Store the metrics
        optimal_clusters_data_louvain.append(
            {
                "original_louvain_id": louvain_id,
                "neighborhood_size": len(
                    dfs_pageRanks_louvain[ind_louvain]
                ),  # Total nodes considered in the PPR
                "optimal_cluster_size": len(
                    cluster_nodes_louvain
                ),  # The size of the graph AT the local minimum
                "optimal_conductance": round(min_cond_louvain, 4),  # The actual conductance score
                "optimal_node_ids": cluster_nodes_louvain,  # The final list of wallets in the ring
            }
        )

    # Create a dataframe
    df_optimal_clusters_louvain = pl.DataFrame(optimal_clusters_data_louvain)

    # Sort by the best lowest conductance to see the tightest communities first
    df_optimal_clusters_louvain = df_optimal_clusters_louvain.sort("optimal_conductance")

    df_optimal_clusters_louvain
    return (df_optimal_clusters_louvain,)


@app.cell
def _(df_optimal_clusters_louvain, pl, threshold: float):
    # 1. Aggregate Statistics
    median_conductance_louvain = df_optimal_clusters_louvain["optimal_conductance"].median()
    print(f"Median Optimal Conductance: {median_conductance_louvain}")

    # 2. Compare Sizes (Calculate how many nodes the PageRank sweep pruned)
    df_optimal_clusters_mod_louvain = df_optimal_clusters_louvain.with_columns(
        (pl.col("neighborhood_size") - pl.col("optimal_cluster_size")).alias("nodes_pruned")
    )
    avg_pruned_louvain = df_optimal_clusters_mod_louvain["nodes_pruned"].mean()
    print(f"Average nodes pruned from 1-hop neighborhood: {avg_pruned_louvain:.2f}")

    # 3. Filter for High-Confidence Inflation Communities
    high_confidence_clusters_louvain = df_optimal_clusters_louvain.filter(
        pl.col("optimal_conductance") < threshold
    )
    print(
        f"Number of high-confidence clusters (conductance < {threshold}):"
        f"{len(high_confidence_clusters_louvain)}"
    )
    return (high_confidence_clusters_louvain,)


@app.cell
def _(df_optimal_clusters_louvain, plt, threshold: float):
    # 4. Scatter Plot: Size vs. Conductance
    plt.figure(figsize=(10, 6))
    plt.scatter(
        df_optimal_clusters_louvain["optimal_cluster_size"],
        df_optimal_clusters_louvain["optimal_conductance"],
        alpha=0.7,
        color="purple",
        edgecolors="k",
    )
    plt.xlim(0, 200)  # to limit the window, there are more small communities
    plt.axhline(
        threshold, color="red", linestyle="--", label=f"High-Confidence Threshold (< {threshold})"
    )
    plt.xlabel("Number of Nodes in Optimal Cluster")
    plt.ylabel("Optimal Conductance (Lower = Better)")
    plt.legend()
    plt.grid(True, ls="--", alpha=0.5)
    plt.savefig("Images/optimal_clusters_distribution_louvain.png", dpi=300)
    plt.show()
    return


@app.cell
def _(high_confidence_clusters_louvain):
    high_confidence_clusters_louvain
    return


if __name__ == "__main__":
    app.run()
