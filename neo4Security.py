import marimo

__generated_with = "0.23.6"
app = marimo.App()


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Security Analysis

    ## Ideas
    1. **Sybil Attacks (Fan-Out / Fan-In Patterns)**

        Search for high in-degree or out-degree nodes that are withing a short time window.

    2. **Wash Trading(Circular Paths)**

        Cyclic paths where the same user sends and receives funds through multiple hops.

        Cypher Concept: MATCH path = (u:User)-[r:SENT*2..5]->(u).

    3. **Smurfing (Threshold Evasion)**

        Instead of sending $1,000,000 in one transaction, an actor breaks it down into 100 transactions of $10,000 sent over a few hours.

        Look for clusters of multiple SENT relationships between the same source and destination within a narrow time window where the individual amount_usd is relatively uniform.
        Cypher Concept: Group transactions by (u1)-[r]->(u2) and calculate the standard deviation of amounts, transaction counts, and time deltas between them.

    4. **Fast Drainage**

        When malicious actors compromise a wallet or smart contract, they usually drain it across chains as fast as block times allow.

        Accounts with dormant history that suddenly execute massive outbound bridge transfers, or extremely fast cascading hops where dst_timestamp of hop 1 and src_timestamp of hop 2 are only seconds apart.
        Cypher Concept: Expanding paths where the time delta between dst_timestamp of the incoming edge and src_timestamp of the outgoing edge is incredibly small, analyzing the volume retained.
    """)
    return


@app.cell
def _():
    import os
    from typing import LiteralString

    import dotenv
    import matplotlib.patches as mpatches
    import matplotlib.pyplot as plt
    import polars as pl
    import seaborn as sns
    from neo4j import GraphDatabase, Record, Result

    dotenv.load_dotenv()
    return (
        GraphDatabase,
        LiteralString,
        Record,
        Result,
        mpatches,
        os,
        pl,
        plt,
        sns,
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
    driver = GraphDatabase.driver(uri, auth=(user, password), max_connection_lifetime=1000)
    driver.verify_connectivity()
    return (driver,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Sybil Attacks Detection
    """)
    return


@app.cell
def _(LiteralString, Record, Result, driver):
    # query to search for high in-degree or out-degree nodes that are withing a short time window.
    querySybil_FanIn: LiteralString = """
    MATCH (u:User)-[r:SENT]->(v:User)
    WITH v,
        toString(date(datetime({epochSeconds: toInteger(r.src_timestamp)}))) AS burst_date,
        u.blockchain AS origin_blockchain,
        r.bridge AS bridge,
        r.amount_usd AS amount_usd,
        u AS sender

    WITH v, burst_date, count(DISTINCT sender) AS distinct_senders,
        collect(DISTINCT origin_blockchain) AS origin_blockchains,
        collect(DISTINCT bridge) AS used_bridges,
        sum(amount_usd) AS total_amount_usd
    WHERE distinct_senders > 10
    RETURN v.address AS userId, 
        v.blockchain AS blockchain, 
        burst_date,
        distinct_senders,
        origin_blockchains,
        used_bridges,
        total_amount_usd
    ORDER BY distinct_senders DESC
    """

    querySybil_FanOut: LiteralString = """
    MATCH (u:User)-[r:SENT]->(v:User)
    WITH u, 
        toString(date(datetime({epochSeconds: toInteger(r.src_timestamp)}))) AS burst_date,
        v.blockchain AS destiny_blockchain,
        r.bridge AS bridge,
        r.amount_usd AS amount_usd,
        v AS receiver

    WITH u, burst_date, count(DISTINCT receiver) AS distinct_receivers,
        collect(DISTINCT destiny_blockchain) AS destiny_blockchains,
        collect(DISTINCT bridge) AS used_bridges,
        sum(amount_usd) AS total_amount_usd
    WHERE distinct_receivers > 10
    RETURN u.address AS userId, 
        u.blockchain AS blockchain, 
        burst_date,
        distinct_receivers,
        destiny_blockchains,
        used_bridges,
        total_amount_usd
    ORDER BY distinct_receivers DESC
    """

    with driver.session() as session:
        result_FanIn: Result = session.run(
            querySybil_FanIn
        )  # looking for interactions in the last 1 day
        records_FanIn: list[Record] = list(result_FanIn)
        result_FanOut: Result = session.run(
            querySybil_FanOut
        )  # looking for interactions in the last 1 day
        records_FanOut: list[Record] = list(result_FanOut)
    return records_FanIn, records_FanOut


@app.cell
def _(pl, records_FanIn: "list[Record]"):
    sybil_FanIn_df: pl.DataFrame = pl.DataFrame(
        [
            {
                "userId": record["userId"],
                "blockchain": record["blockchain"],
                "burst_date": record["burst_date"],
                "distinct_senders": record["distinct_senders"],
                "origin_blockchains": record["origin_blockchains"],
                "used_bridges": record["used_bridges"],
                "total_amount_usd": record["total_amount_usd"],
            }
            for record in records_FanIn
        ]
    )
    sybil_FanIn_df
    return (sybil_FanIn_df,)


@app.cell
def _(pl, records_FanOut: "list[Record]"):
    sybil_FanOut_df: pl.DataFrame = pl.DataFrame(
        [
            {
                "userId": record["userId"],
                "blockchain": record["blockchain"],
                "burst_date": record["burst_date"],
                "distinct_receivers": record["distinct_receivers"],
                "destiny_blockchains": record["destiny_blockchains"],
                "used_bridges": record["used_bridges"],
                "total_amount_usd": record["total_amount_usd"],
            }
            for record in records_FanOut
        ]
    )
    sybil_FanOut_df
    return (sybil_FanOut_df,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Cluster Size vs Financial Volume
    """)
    return


@app.cell
def _(
    plt,
    sns,
    sybil_FanIn_df: "pl.DataFrame",
    sybil_FanOut_df: "pl.DataFrame",
):
    df_fanin_pandas = sybil_FanIn_df.to_pandas()
    df_fanout_pandas = sybil_FanOut_df.to_pandas()

    fig, axes = plt.subplots(1, 2, figsize=(14, 6))

    # Fan-in
    sns.scatterplot(
        data=df_fanin_pandas,
        x="distinct_senders",
        y="total_amount_usd",
        hue="blockchain",
        alpha=0.6,
        ax=axes[0],
        legend="full",
    )
    axes[0].set_xscale("log")
    axes[0].set_yscale("log")
    axes[0].set_title("Fan-In")
    axes[0].set_xlabel("Distinct Senders")
    axes[0].set_ylabel("Total Amount (USD)")

    # capture and remove per-axis legend so we can create a single shared legend
    handles, labels = axes[0].get_legend_handles_labels()
    axes[0].get_legend().remove()

    # Fan-out
    sns.scatterplot(
        data=df_fanout_pandas,
        x="distinct_receivers",
        y="total_amount_usd",
        hue="blockchain",
        alpha=0.6,
        ax=axes[1],
        legend=False,
    )
    axes[1].set_xscale("log")
    axes[1].set_yscale("log")
    axes[1].set_title("Fan-Out")
    axes[1].set_xlabel("Distinct Receivers")
    axes[1].set_ylabel("")
    fig.suptitle("Distinct Senders vs Total Volume (USD)")

    # shared legend to the right
    fig.legend(handles, labels, title="Blockchain", loc="upper right")
    plt.savefig("Images/fan_in_out_behavior.png", dpi=300, bbox_inches="tight")
    plt.show()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Average Transfer Size Distribution
    """)
    return


@app.cell
def _(
    pl,
    plt,
    sns,
    sybil_FanIn_df: "pl.DataFrame",
    sybil_FanOut_df: "pl.DataFrame",
):
    fanin_with_avg = sybil_FanIn_df.with_columns(
        (pl.col("total_amount_usd") / pl.col("distinct_senders")).alias("avg_amount_per_sender")
    )

    fanout_with_avg = sybil_FanOut_df.with_columns(
        (pl.col("total_amount_usd") / pl.col("distinct_receivers")).alias("avg_amount_per_receiver")
    )
    fig2, axes2 = plt.subplots(1, 2, figsize=(14, 6))
    # Fan-in average amount per sender
    sns.histplot(
        fanin_with_avg["avg_amount_per_sender"].to_list(), bins=50, log_scale=True, ax=axes2[0]
    )
    # axes2[0].set_title("Distribution of Average Amount Sent per Sender in Fan-Ins")
    axes2[0].set_title("Fan-In")

    sns.histplot(
        fanout_with_avg["avg_amount_per_receiver"].to_list(), bins=50, log_scale=True, ax=axes2[1]
    )
    # axes2[1].set_title("Distribution of Average Amount Sent per Receiver in Fan-Outs")
    axes2[1].set_title("Fan-Out")
    axes2[1].set_ylabel("")

    # common x-label for both subplots
    fig2.text(0.5, 0.04, "Average Amount (USD) - Log Scale", ha="center", va="center")

    plt.savefig("Images/fan_in_out_avg_amount_distribution.png", dpi=300, bbox_inches="tight")
    plt.show()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Timeline Analysis
    """)
    return


@app.cell
def _(
    pl,
    plt,
    sybil_FanIn_df: "pl.DataFrame",
    sybil_FanOut_df: "pl.DataFrame",
):
    temporal_fanin_df = (
        sybil_FanIn_df.group_by("burst_date").agg(pl.len().alias("fan_in_events")).sort("burst_date")
    )

    temporal_fanout_df = (
        sybil_FanOut_df.group_by("burst_date").agg(pl.len().alias("fan_out_events")).sort("burst_date")
    )

    dates = temporal_fanin_df["burst_date"].to_list()
    dates2 = temporal_fanout_df["burst_date"].to_list()

    x = list(range(len(dates)))
    x2 = list(range(len(dates2)))

    fig3, axes3 = plt.subplots(1, 2, figsize=(14, 6))

    # Plot with numeric x positions, NOT string dates
    axes3[0].plot(x, temporal_fanin_df["fan_in_events"].to_list(), marker="o")
    axes3[0].set_title("Fan-In")
    axes3[0].set_ylabel("Number of Node Clusters")

    axes3[1].plot(x2, temporal_fanout_df["fan_out_events"].to_list(), marker="o")
    axes3[1].set_title("Fan-Out")
    axes3[1].set_ylabel("")

    step = 10
    pos = x[::step]
    pos2 = x2[::step]

    axes3[0].set_xticks(pos)
    axes3[0].set_xticklabels([d[2:] for d in dates[::step]], rotation=45, ha="right")
    axes3[0].tick_params(axis="x", pad=2)
    axes3[0].set_xlim(x[0] - 0.5, x[-1] + 0.5)

    axes3[1].set_xticks(pos2)
    axes3[1].set_xticklabels([d[2:] for d in dates2[::step]], rotation=45, ha="right")
    axes3[1].tick_params(axis="x", pad=2)
    axes3[1].set_xlim(x2[0] - 0.5, x2[-1] + 0.5)

    fig3.text(0.5, 0.12, "Burst Date", ha="center", va="center")
    fig3.subplots_adjust(bottom=0.25)

    plt.savefig("Images/fan_in_out_temporal_distribution.png", dpi=300, bbox_inches="tight")
    plt.show()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Bridge and Blockchain Prefrences
    """)
    return


@app.cell
def _(
    plt,
    sns,
    sybil_FanIn_df: "pl.DataFrame",
    sybil_FanOut_df: "pl.DataFrame",
):
    fig4, axes4 = plt.subplots(1, 2, figsize=(14, 6))
    sns.countplot(
        data=sybil_FanIn_df.to_pandas(),
        y="blockchain",
        order=sybil_FanIn_df["blockchain"].value_counts()["blockchain"].to_list(),
        ax=axes4[0],
    )
    sns.countplot(
        data=sybil_FanOut_df.to_pandas(),
        y="blockchain",
        order=sybil_FanOut_df["blockchain"].value_counts()["blockchain"].to_list(),
        ax=axes4[1],
    )

    axes4[0].set_title("Fan-In")
    axes4[1].set_title("Fan-Out")

    axes4[0].set_xlabel("Distinct Senders")
    axes4[1].set_xlabel("Distinct Receivers")

    axes4[0].set_ylabel("Blockchain")
    axes4[1].set_ylabel("")

    # plt.title('Most Targeted Destination Blockchains in Fan-In Events')
    plt.savefig("Images/fan_in_out_blockchain.png", dpi=300, bbox_inches="tight")
    plt.show()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Wash Trading Detection
    """)
    return


@app.cell
def _(LiteralString, Record, Result, driver, os):
    queryCyclicPaths: LiteralString = """
    // 1. find a starting relationship with amount above threshold
    MATCH (u:User)-[first:SENT]->(n1:User)
    WHERE first.amount_usd > $min_amount_usd

    // 2. Find any ending relationship that points back to the original user
    MATCH (n_last:User)-[last:SENT]->(u)

    // 3. Filter by max time window and max loss percentage before graph traversal (reduces time)
    WHERE last.src_timestamp > first.src_timestamp
      AND toInteger(last.src_timestamp) - toInteger(first.src_timestamp) <= $max_time_window
      AND abs(first.amount_usd - last.amount_usd) / first.amount_usd <= $max_loss_prct

    // 4. using APOC, worked fine in `neo4Obfuscating.py`
    CALL apoc.path.expandConfig(n1, {
        relationshipFilter: "SENT>",
        labelFilter: "User",
        minLevel: 1,    // we need to change this here, min path length of 3
        maxLevel: 3,    // we need to change this here, max path length of 5
        terminatorNodes: [n_last],
        uniqueness: "NODE_PATH" // Prevents getting stuck in repetitive loops
    })
    YIELD path
    WITH u, first, last, relationships(path) AS mid_rels

    // 5. iterate through all middle relationships to make sure they are chronological
    WHERE head(mid_rels).src_timestamp > first.src_timestamp 
      AND last(mid_rels).src_timestamp < last.src_timestamp
      AND ALL(i IN range(0, size(mid_rels)-2) 
      WHERE mid_rels[i].src_timestamp < mid_rels[i+1].src_timestamp)

    WITH u, first, last, [first] + mid_rels + [last] AS rels
    RETURN u.address AS userId,
        u.blockchain AS blockchain,
        size(rels) AS path_length,
        [rel IN rels | rel.amount_usd] AS amounts_usd,
        [rel IN rels | rel.src_timestamp] AS timestamps,
        [rel IN rels | rel.bridge] AS bridges,
        (first.amount_usd - last.amount_usd) / first.amount_usd AS percentage_lost
    LIMIT $limit
    """
    # if parquet file with results already exists, load it instead of running the query again
    records_CyclicPaths = None
    if os.path.exists("Datasets/cyclic_paths.parquet"):
        records_CyclicPaths = None
    else:
        with driver.session() as session2:
            result_CyclicPaths: Result = session2.run(
                queryCyclicPaths,
                min_amount_usd=100.0,
                max_loss_prct=0.05,
                max_time_window=86400,  # 24 hours in seconds
                limit=50,  # this is too computationally expensive, so we limit to 50 results for now.
            )
            records_CyclicPaths: list[Record] = list(result_CyclicPaths)
    return (records_CyclicPaths,)


@app.cell
def _(os, pl, records_CyclicPaths):
    cyclic_paths_df: pl.DataFrame = (
        (
            pl.DataFrame(
                [
                    {
                        "userId": record["userId"],
                        "blockchain": record["blockchain"],
                        "path_length": record["path_length"],
                        "amounts_usd": record["amounts_usd"],
                        "timestamps": record["timestamps"],
                        "bridges": record["bridges"],
                        "percentage_lost": record["percentage_lost"],
                    }
                    for record in records_CyclicPaths
                ]
            )
            if not os.path.exists("Datasets/cyclic_paths.parquet")
            else pl.read_parquet("Datasets/cyclic_paths.parquet")
        )
        if records_CyclicPaths is not None
        else pl.read_parquet("Datasets/cyclic_paths.parquet")
    )
    cyclic_paths_df
    return (cyclic_paths_df,)


@app.cell
def _(cyclic_paths_df: "pl.DataFrame", records_CyclicPaths):
    cyclic_paths_df.write_parquet(
        "Datasets/cyclic_paths.parquet"
    ) if records_CyclicPaths is not None else None
    return


@app.cell
def _(cyclic_paths_df: "pl.DataFrame", pl):
    enriched_df = cyclic_paths_df.with_columns(
        [
            (pl.col("timestamps").list.last() - pl.col("timestamps").list.first()).alias(
                "duration_seconds"
            ),
            (pl.col("amounts_usd").list.max() / pl.col("amounts_usd").list.first()).alias(
                "max_volume_inflation"
            ),
            pl.col("amounts_usd").list.first().alias("initial_amount"),
            pl.col("amounts_usd").list.last().alias("final_amount"),
        ]
    )

    deduplicated_df = enriched_df.sort("path_length").unique(
        subset=["userId", "initial_amount", "final_amount"], keep="first"
    )
    return (deduplicated_df,)


@app.cell
def _(deduplicated_df):
    # Calculate statistics on the deduplicated rings
    duration_values = deduplicated_df["duration_seconds"].to_list()
    initial_amount_values = deduplicated_df["initial_amount"].to_list()
    total_unique_rings = len(deduplicated_df)

    # Calculate averages using Python built-ins
    avg_duration = sum(duration_values) / len(duration_values) if duration_values else None
    avg_initial_amount = (
        sum(initial_amount_values) / len(initial_amount_values) if initial_amount_values else None
    )

    # Print human-readable results
    print(f"Total Unique Rings Found: {total_unique_rings}")

    if avg_duration is not None:
        # Convert seconds to hours for easier reading
        avg_duration_hours = avg_duration / 3600
        print(f"Average Execution Speed: {avg_duration:,.2f} seconds ({avg_duration_hours:.2f} hours)")
    else:
        print("Average Execution Speed: N/A")

    if avg_initial_amount is not None:
        print(f"Average Initial Amount: ${avg_initial_amount:,.2f} USD")
    else:
        print("Average Initial Amount: N/A")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Smurfing Detection
    """)
    return


@app.cell
def _(LiteralString, Record, Result, driver, os):
    querySmurfing: LiteralString = """
    // Find multiple transactions between the same source and destination
    // within a narrow time window with relatively uniform amounts
    MATCH (u1:User)-[r:SENT]->(u2:User)
    WITH u1, u2, 
        r.amount_usd AS amount,
        r.src_timestamp AS timestamp,
        r.bridge AS bridge,
        r.src_transaction_hash AS src_hash,
        r.dst_transaction_hash AS dst_hash

    // Aggregate transactions and compute statistics in one phase
    WITH u1, u2,
        collect({
            amount: amount,
            timestamp: timestamp,
            bridge: bridge,
            src_hash: src_hash,
            dst_hash: dst_hash}) AS transactions,
        min(timestamp) AS min_timestamp,
        max(timestamp) AS max_timestamp,
        avg(amount) AS avg_amount,
        stdev(amount) AS std_dev,
        sum(amount) AS total_amount

    // Filter by transaction count, time window, and uniformity
    WHERE size(transactions) >= $min_transaction_count
      AND max_timestamp - min_timestamp <= $time_window_seconds
      AND std_dev / avg_amount <= $max_coefficient_of_variation
      AND total_amount >= $min_total_usd

    WITH u1, u2, transactions, avg_amount, std_dev, total_amount,
        max_timestamp - min_timestamp AS duration

    RETURN u1.address AS source_address,
        u1.blockchain AS source_blockchain,
        u2.address AS destination_address,
        u2.blockchain AS dest_blockchain,
        size(transactions) AS transaction_count,
        total_amount AS total_amount_usd,
        avg_amount AS avg_amount_per_tx,
        std_dev AS std_dev_amount,
        round(std_dev / avg_amount, 3) AS coefficient_of_variation,
        duration AS time_span_seconds,
        transactions
    ORDER BY coefficient_of_variation ASC, transaction_count DESC
    LIMIT $limit
    """

    if os.path.exists("Datasets/smurfing_transactions.csv"):
        records_Smurfing = None
    else:
        with driver.session() as session3:
            result_Smurfing: Result = session3.run(
                querySmurfing,
                min_transaction_count=5,  # At least 5 transactions
                time_window_seconds=3600,  # Within 1 hour
                max_coefficient_of_variation=0.15,  # Low variation in amounts
                min_total_usd=10000.0,  # Minimum total USD to investigate
                limit=100,
            )
            records_Smurfing: list[Record] = list(result_Smurfing)
    return (records_Smurfing,)


@app.cell
def _(pl, records_Smurfing):
    smurfing_df: pl.DataFrame = pl.DataFrame(
        [
            {
                "source_address": record["source_address"],
                "source_blockchain": record["source_blockchain"],
                "destination_address": record["destination_address"],
                "dest_blockchain": record["dest_blockchain"],
                "transaction_count": record["transaction_count"],
                "total_amount_usd": record["total_amount_usd"],
                "avg_amount_per_tx": record["avg_amount_per_tx"],
                "coefficient_of_variation": record["coefficient_of_variation"],
                "time_span_seconds": record["time_span_seconds"],
            }
            for record in records_Smurfing
        ]
        if records_Smurfing is not None
        else pl.read_csv("Datasets/smurfing_transactions.csv")
    )
    smurfing_df
    return (smurfing_df,)


@app.cell
def _(records_Smurfing, smurfing_df: "pl.DataFrame"):
    smurfing_df.write_csv(
        "Datasets/smurfing_transactions.csv"
    ) if records_Smurfing is not None else None
    return


@app.cell
def _(smurfing_df: "pl.DataFrame"):
    print("=== SMURFING DETECTION SUMMARY ===")
    print(f"Total suspicious patterns detected: {len(smurfing_df)}")
    print("\nTransaction Count Statistics:")
    print(f"  Min: {smurfing_df['transaction_count'].min()}")
    print(f"  Max: {smurfing_df['transaction_count'].max()}")
    print(f"  Mean: {smurfing_df['transaction_count'].mean():.2f}")
    print(f"  Median: {smurfing_df['transaction_count'].median():.2f}")

    print("\nTotal Amount USD Statistics:")
    print(f"  Min: ${smurfing_df['total_amount_usd'].min():,.2f}")
    print(f"  Max: ${smurfing_df['total_amount_usd'].max():,.2f}")
    print(f"  Mean: ${smurfing_df['total_amount_usd'].mean():,.2f}")
    print(f"  Median: ${smurfing_df['total_amount_usd'].median():,.2f}")

    print("\nTime Span Statistics:")
    print(f"  Min: {smurfing_df['time_span_seconds'].min()} seconds")
    print(f"  Max: {smurfing_df['time_span_seconds'].max()} seconds")
    print(f"  Mean: {smurfing_df['time_span_seconds'].mean():.2f} seconds")
    print(f"  Median: {smurfing_df['time_span_seconds'].median():.2f} seconds")
    return


@app.cell
def _(mpatches, plt, smurfing_df: "pl.DataFrame"):
    # Fixed: Transaction Count vs Total Amount
    fig9, ax9 = plt.subplots(figsize=(14, 8))

    # Use a pandas view for easier string ops and value_counts compatibility
    smurfing_pd = smurfing_df.to_pandas()

    # Color by blockchain pair
    blockchain_pairs = smurfing_pd["source_blockchain"] + " to " + smurfing_pd["dest_blockchain"]
    unique_pairs = blockchain_pairs.unique()

    # Use get_cmap to avoid static-analysis/member issues
    cmap = plt.get_cmap("tab20")
    colors = cmap(range(len(unique_pairs)))
    color_map = {pair: colors[i] for i, pair in enumerate(unique_pairs)}

    scatter0 = ax9.scatter(
        smurfing_pd["transaction_count"],
        smurfing_pd["total_amount_usd"],
        s=smurfing_pd["time_span_seconds"] / 10,
        c=[color_map[p] for p in blockchain_pairs],
        alpha=0.6,
        edgecolors="black",
        linewidth=0.5,
    )

    ax9.set_xlabel("Transaction Count", fontsize=12, fontweight="bold")
    ax9.set_ylabel("Total Amount (USD)", fontsize=12, fontweight="bold")
    # ax9.set_title(
    #     "Smurfing Patterns: Transaction Count vs Volume\n(Bubble size = Time Span)",
    #     fontsize=14,
    #     fontweight="bold",
    # )
    ax9.set_yscale("log")
    ax9.grid(True, alpha=0.3)

    # Legend for blockchain pairs (showing top 10)
    top_pairs = blockchain_pairs.value_counts().head(10).index.tolist()
    handles1 = [
        mpatches.Patch(color=color_map[pair], label=pair) for pair in top_pairs if pair in color_map
    ]
    ax9.legend(handles=handles1, loc="best", fontsize=9)

    plt.tight_layout()
    plt.savefig("Images/smurfing_volume_vs_txcount.png", dpi=300, bbox_inches="tight")
    plt.show()
    return


@app.cell
def _(plt, smurfing_df: "pl.DataFrame"):
    fig10, ax10 = plt.subplots(figsize=(12, 7))

    scatter = ax10.scatter(
        smurfing_df["transaction_count"],
        smurfing_df["time_span_seconds"] / 60,  # Convert to minutes
        s=smurfing_df["total_amount_usd"] / 1000,  # Size by amount
        alpha=0.6,
        c=smurfing_df["avg_amount_per_tx"],
        cmap="viridis",
        edgecolors="black",
        linewidth=0.5,
    )

    ax10.set_xlabel("Transaction Count", fontsize=12, fontweight="bold")
    ax10.set_ylabel("Time Span (Minutes)", fontsize=12, fontweight="bold")
    ax10.grid(True, alpha=0.3)

    cbar = plt.colorbar(scatter, ax=ax10)
    cbar.set_label("Avg Amount per Tx ($)", fontsize=10)

    plt.tight_layout()
    plt.savefig("Images/smurfing_transaction_speed.png", dpi=300, bbox_inches="tight")
    plt.show()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Fast Drainage Detection
    """)
    return


@app.cell
def _(LiteralString, Record, Result, driver):
    # Ethereum
    # Avalanche
    # BNB
    # Base
    # Linea
    # Scroll
    # Optimism
    # Arbitrum
    # Polygon
    # Ronin
    # Gnosis

    block_times: dict[str, float] = {
        "ethereum": 12.03,
        "avalanche": 0.9,
        "bsc": 0.45,
        "base": 0.2,
        "linea": 2.0,
        "scroll": 3.0,
        "optimism": 2.0,
        "arbitrum": 0.25,
        "polygon": 1.75,
        "ronin": 3.0,
        "gnosis": 5.0,
    }

    queryFastDrainage: LiteralString = """
    // 1. Fast match to calculate totals and filter users globally first
    MATCH (u:User)-[r:SENT]->()
    WHERE u.blockchain IN keys($block_times)
    WITH u, count(r) AS tx_count, sum(r.amount_usd) AS total_amount
    WHERE tx_count >= $min_tx_count
      AND total_amount >= $min_volume_usd

    // 2. Cypher Subquery executes ONCE PER USER keeping max RAM usage bounded
    CALL (u) {
        MATCH (u)-[r:SENT]->(dst:User)

        // Sort only this specific user's transactions
        WITH r, dst
        ORDER BY r.src_timestamp ASC

        // Collect them already chronologically sorted
        WITH collect({
             amount: r.amount_usd, 
             time: r.src_timestamp, 
             dest: dst.blockchain, 
             hash: r.src_transaction_hash
        }) AS txs

        // Grab the first and last timestamps from the sorted list
        RETURN txs, 
               txs[0].time AS first_tx, 
               txs[size(txs)-1].time AS last_tx
    }

    // 3. Calculate timing metrics
    WITH u, txs, first_tx, last_tx, total_amount, tx_count,
         (last_tx - first_tx) AS total_duration_seconds,
         $block_times[u.blockchain] AS avg_block_time

    // Calculate the average time gap between outgoing transactions
    WITH u, txs, first_tx, last_tx, total_amount, tx_count, total_duration_seconds, avg_block_time,
         (CASE WHEN tx_count > 1 THEN toFloat(total_duration_seconds) / (tx_count - 1) ELSE 0.0 END) 
         AS avg_time_between_txs

    // 4. Check if the speed is suspiciously close to the block limitations.
    WHERE avg_time_between_txs <= (avg_block_time * $block_multiplier)

    RETURN u.address AS source_address,
           u.blockchain AS source_blockchain,
           tx_count,
           total_amount AS total_drained_usd,
           total_duration_seconds,
           avg_block_time,
           round(avg_time_between_txs, 2) AS avg_time_between_txs,
           [tx IN txs | tx.hash] AS tx_hashes
    ORDER BY total_amount DESC, avg_time_between_txs ASC
    """

    with driver.session() as session4:
        result_FastDrainage: Result = session4.run(
            queryFastDrainage,
            block_times=block_times,
            min_tx_count=3,  # Must execute at least 3 bridge transactions
            min_volume_usd=50000.0,  # Must be a large sum of money
            block_multiplier=5.0,  # Avg gap between txs is <= 5x the network's block time
        )
        records_FastDrainage: list[Record] = list(result_FastDrainage)
    return (records_FastDrainage,)


@app.cell
def _(pl, records_FastDrainage: "list[Record]"):
    fast_drainage_df = pl.DataFrame(
        [
            {
                "source_address": record["source_address"],
                "source_blockchain": record["source_blockchain"],
                "tx_count": record["tx_count"],
                "total_drained_usd": record["total_drained_usd"],
                "total_duration_seconds": record["total_duration_seconds"],
                "avg_time_between_txs": record["avg_time_between_txs"],
            }
            for record in records_FastDrainage
        ]
    )
    fast_drainage_df
    return (fast_drainage_df,)


@app.cell
def _(fast_drainage_df, pl):
    print("=== FAST DRAINAGE AWARDS SUMMARY ===")
    print(f"Total Suspicious Accounts: {len(fast_drainage_df)}")
    print(f"Total Volume Drained Globally: ${fast_drainage_df['total_drained_usd'].sum():,.2f}")

    print("\nVolume Drained (USD):")
    print(f"  Max: ${fast_drainage_df['total_drained_usd'].max():,.2f}")
    print(f"  Mean: ${fast_drainage_df['total_drained_usd'].mean():,.2f}")
    print(f"  Median: ${fast_drainage_df['total_drained_usd'].median():,.2f}")

    print("\nExecution Speed (Avg Time Between Txs in Seconds):")
    print(f"  Min: {fast_drainage_df['avg_time_between_txs'].min():.2f}")
    print(f"  Max: {fast_drainage_df['avg_time_between_txs'].max():.2f}")
    print(f"  Mean: {fast_drainage_df['avg_time_between_txs'].mean():.2f}")

    # Finding attacks executed in the exact same second (atomic / flashbot executions)
    atomic_drainages = fast_drainage_df.filter(pl.col("avg_time_between_txs") == 0)
    print(f"\nHighly Automated/Atomic Drainages (0 seconds between txs): {len(atomic_drainages)}")
    return


@app.cell
def _(fast_drainage_df, pl, plt, sns):
    # Aggregate counts and total volume by blockchain
    chain_stats = (
        fast_drainage_df.group_by("source_blockchain")
        .agg(
            [pl.len().alias("incident_count"), pl.col("total_drained_usd").sum().alias("total_volume")]
        )
        .sort("total_volume", descending=True)
        .to_pandas()
    )

    fig_drain1, axes_drain1 = plt.subplots(1, 2, figsize=(14, 6))

    # Subplot 1: Count of Incidents
    sns.barplot(
        data=chain_stats,
        y="source_blockchain",
        x="incident_count",
        ax=axes_drain1[0],
        hue="source_blockchain",
        legend=False,
    )
    axes_drain1[0].set_title("Fast Drainage Incidents per Chain")
    axes_drain1[0].set_xlabel("Number of Accounts")
    axes_drain1[0].set_ylabel("Blockchain")

    # Subplot 2: Total Financial Impact
    sns.barplot(
        data=chain_stats,
        y="source_blockchain",
        x="total_volume",
        ax=axes_drain1[1],
        hue="source_blockchain",
        legend=False,
    )
    axes_drain1[1].set_title("Total Volume Drained per Chain (USD)")
    axes_drain1[1].set_xlabel("Total Drained (USD) - Log Scale")
    axes_drain1[1].set_ylabel("")
    axes_drain1[1].set_xscale("log")

    plt.tight_layout()
    plt.savefig("Images/fast_drainage_blockchain_stats.png", dpi=300, bbox_inches="tight")
    plt.show()
    return


if __name__ == "__main__":
    app.run()
