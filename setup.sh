#!/bin/bash

# check if uv is installed, if not install it
if ! command -v uv &> /dev/null
then
    echo "uv could not be found, installing..."
    curl -LsSf https://astral.sh/uv/install.sh | sh
fi

# check if XChainDataGen directory exists, if not clone it
if [ ! -d "XChainDataGen" ]; then
    echo "XChainDataGen directory not found, cloning..."
    git clone https://github.com/XChainDataGen/XChainDataGen.git
fi

cd XChainDataGen

uv sync