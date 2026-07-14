import os
import shlex
import subprocess as sp

import dotenv

databases: list[str] = ["cctp", "across", "ccip", "stargate"]

# check if the file exists
for db in databases:
    file_path = f"jun2024-dec2024/{db}.dump"
    if not os.path.exists(file_path):
        print(f"File {file_path} does not exist.")

dotenv.load_dotenv()
DATABASE_URL: str | None = os.getenv("TEMP_DATABASE_URL")
if DATABASE_URL is None:
    raise ValueError("DATABASE_URL environment variable is not set.")


# This takes around 10 minutes on my machine
# Doing this concurrently does not speed up the process
for db in databases:
    file_path = f"jun2024-dec2024/{db}.dump"
    sp.run(
        shlex.split(f"psql -U {os.getenv('PGUSER')} {db}"),
        stdin=open(file_path, "r"),
        check=True,
    )
