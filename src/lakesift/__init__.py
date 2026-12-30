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

"""lake-sift — value-level data diff (Parquet · Iceberg · Delta, single-node, no Spark)."""

from lakesift.audit import Audit, audit
from lakesift.core import diff, schema_diff
from lakesift.preview import PreviewResult, preview
from lakesift.result import CellChange, DiffResult, SchemaChange
from lakesift.sources.base import DataFileStats
from lakesift.sources.databricks import DatabricksSource
from lakesift.sources.delta import DeltaSource
from lakesift.sources.iceberg import IcebergSource
from lakesift.sources.parquet import ParquetSource
from lakesift.sources.postgres import PostgresSource
from lakesift.sources.redshift import RedshiftSource
from lakesift.sources.sql import SqlSchemaSource

__all__ = [
    "diff",
    "schema_diff",
    "preview",
    "audit",
    "Audit",
    "DiffResult",
    "PreviewResult",
    "CellChange",
    "SchemaChange",
    "DataFileStats",
    "ParquetSource",
    "IcebergSource",
    "DeltaSource",
    "PostgresSource",
    "RedshiftSource",
    "DatabricksSource",
    "SqlSchemaSource",
]
__version__ = "0.7.1"
