# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

uv_run := "uv run --locked --extra dev"
etl_path := justfile_directory() / "etl"
examples_path := justfile_directory() / "examples"

[private]
default:
    @{{ just_executable() }} --list

# Install the locked dependencies with the dev extra and the pre-commit hooks.
install:
    uv sync --locked --extra dev
    {{ uv_run }} pre-commit install

# Run the pre-commit hooks on the files that changed since FROM_REF and check the license headers.
lint from_ref="origin/main":
    SKIP=gitleaks {{ uv_run }} pre-commit run --from-ref {{ from_ref }} --to-ref HEAD --show-diff-on-failure
    {{ uv_run }} python etl/scripts/license_headers.py --check

# Format the Python code with Black and apply the Ruff fixes.
format:
    {{ uv_run }} black .
    {{ uv_run }} ruff check --fix .

# Run the unit tests with coverage.
test *args:
    cd etl && {{ uv_run }} python -m pytest tests/unit/ --cov=. --cov-report=term-missing {{ args }}

# Run the integration tests against the devcontainer databases.
test-integration *args:
    cd etl && USE_REAL_DB_FOR_TESTS=true {{ uv_run }} python -m pytest tests/integration/ {{ args }}

# Run mypy --strict on etl/utils and mypy on the etl tree.
typecheck:
    {{ uv_run }} mypy --strict etl/utils
    -{{ uv_run }} mypy etl

# Load the Dagster code location.
validate:
    PYTHONPATH="{{ etl_path }}" {{ uv_run }} dagster definitions validate

# Start the Dagster web UI on http://localhost:3000.
dev:
    cd etl && PYTHONPATH="{{ etl_path }}" {{ uv_run }} dagster dev -m definitions

# Load the Demo Weather example source and run it from DSI to DSO (devcontainer only).
example:
    {{ uv_run }} python examples/demo_weather/source/load_source.py
    sed -i "s/^MSSQL_LINKED_SERVER_DB=.*/MSSQL_LINKED_SERVER_DB=staging/" .env
    PYTHONPATH="{{ etl_path }}:{{ examples_path }}" {{ uv_run }} dagster asset materialize -m demo_weather.definitions --select "*dso_sync_fct_DemoReading"
    {{ uv_run }} python examples/demo_weather/show_result.py

# Start the Dagster web UI with the Demo Weather example on http://localhost:3000.
example-ui:
    PYTHONPATH="{{ etl_path }}:{{ examples_path }}" {{ uv_run }} dagster dev -m demo_weather.definitions
