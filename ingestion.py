import marimo

__generated_with = "0.20.4"
app = marimo.App(width="medium")


@app.cell
def _():
    import datetime as dt
    import shlex
    import subprocess as sp

    import marimo as mo


    return dt, mo, shlex, sp


@app.cell
def _(mo):
    bridge_to_study = mo.ui.dropdown(
        options=[
            "Stargate",
            "CCTP",
            "CCIP",
            "Across",
            "Polygon",
            "Ronin",
            "OmniBridge",
            "Debridge",
            "Mayan",
        ],
        label="Select the bridge to study",
    )
    return (bridge_to_study,)


@app.cell
def _(bridge_to_study):
    bridge_to_study
    return


@app.cell
def _(bridge_to_study, mo):
    mo.stop(not bridge_to_study.value)
    mo.md(bridge_to_study.value)
    return


@app.cell
def _(mo):
    chain_choices: list[str] = [
        "Ethereum",
        "Arbitrum",
        "Polygon",
        "Avalanche",
        "Base",
        "Optimism",
        "BNB Chain",
        "Scroll",
        "Linea",
        "Gnosis",
        "Ronin",
        "Solana",
        "Unichain",
    ]

    chain_multiselect = mo.ui.multiselect(
        options=chain_choices, label="Select the chains to include in the study", value=["Ethereum"]
    )
    return (chain_multiselect,)


@app.cell
def _(chain_multiselect, mo):
    formatted = ",".join(str(x) for x in chain_multiselect.value)
    mo.vstack([chain_multiselect, mo.md(f"Selected chains: {formatted}")])
    return


@app.cell
def _(dt, mo):
    start_timestamp = mo.ui.datetime(
        label="Select the start date for the data extraction",
        stop=dt.datetime.now(),
        precision="second",
    )
    stop_timestamp = mo.ui.datetime(
        label="Select the end date for the data extraction",
        stop=dt.datetime.now(),
        precision="second",
    )
    return start_timestamp, stop_timestamp


@app.cell
def _(mo, start_timestamp):
    mo.hstack([start_timestamp, mo.md(f"Selected start date: {start_timestamp.value}")])
    return


@app.cell
def _(mo, stop_timestamp):
    mo.hstack([stop_timestamp, mo.md(f"Selected end date: {stop_timestamp.value}")])
    return


@app.cell
def _(chain_multiselect, mo, start_timestamp, stop_timestamp):
    if start_timestamp.value is None or stop_timestamp.value is None:
        mo.stop(True, mo.md("Please select both start and end dates to proceed with data extraction."))
    else:
        if start_timestamp.value >= stop_timestamp.value:
            mo.stop(True, mo.md("Start date must be before end date. Please select valid dates."))
        start_ts = int(start_timestamp.value.timestamp())
        stop_ts = int(stop_timestamp.value.timestamp())

    chains_str: str = " ".join(str(x).lower() for x in chain_multiselect.value)
    return chains_str, start_ts, stop_ts


@app.cell
def _(mo):
    extract_button = mo.ui.run_button(label="Extract Data")
    extract_button
    return (extract_button,)


@app.cell
def _(
    bridge_to_study,
    chains_str: str,
    extract_button,
    shlex,
    sp,
    start_ts,
    stop_ts,
):
    if extract_button.value:
        # execute a uv run command
        command: str = (
            "uv run python __init__.py extract --bridge "
            + str(bridge_to_study.value).lower()
            + " --start_ts "
            + str(start_ts)
            + " --end_ts "
            + str(stop_ts)
            + " --blockchains "
            + chains_str
        )
        print(f"Executing command: `{command}`")
        sp.run(shlex.split(command), cwd="XChainDataGen", check=True)
    return


@app.cell
def _(mo):
    generate_button = mo.ui.run_button(label="Generate Data")
    generate_button
    return (generate_button,)


@app.cell
def _(bridge_to_study, generate_button, shlex, sp):
    if generate_button.value:
        # execute a uv run command
        command2: str = (
            "uv run python __init__.py generate --bridge " + str(bridge_to_study.value).lower()
        )
        print(f"Executing command: `{command2}`")
        sp.run(shlex.split(command2), cwd="XChainDataGen", check=True)
    return


if __name__ == "__main__":
    app.run()
