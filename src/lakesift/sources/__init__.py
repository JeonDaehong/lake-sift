# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 JeonDaehong
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from lakesift.sources.base import Source
from lakesift.sources.databricks import DatabricksSource
from lakesift.sources.delta import DeltaSource
from lakesift.sources.iceberg import IcebergSource
from lakesift.sources.parquet import ParquetSource
from lakesift.sources.postgres import PostgresSource
from lakesift.sources.redshift import RedshiftSource

# Note: importing the adapter classes does not import their optional backends
# (pyiceberg/deltalake/psycopg/redshift_connector/databricks) — those are imported lazily on first use.
__all__ = ["Source", "ParquetSource", "IcebergSource", "DeltaSource", "PostgresSource",
           "RedshiftSource", "DatabricksSource"]
